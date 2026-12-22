import assert from "node:assert/strict"
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { dirname, join, resolve } from "node:path"
import { pathToFileURL } from "node:url"
import * as chatStream from "./dist/index.js"

const {
  ChatProtocolError,
  IncompleteChatStreamError,
  createReplayBuffer,
  createStreamMultiplexer,
  encode,
  readFrames,
  readResumableFrames,
} = chatStream

const DEFAULT_SEED = 0x51eed100

function createRng(seedInput) {
  let state = (Number(seedInput) >>> 0) || 1
  return {
    seed: state,
    nextUint32() {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return state
    },
    int(maxExclusive) {
      return this.nextUint32() % maxExclusive
    },
  }
}

function parseSeed(raw) {
  if (raw === undefined) return DEFAULT_SEED
  const parsed = raw.startsWith("0x") || raw.startsWith("0X") ? Number.parseInt(raw, 16) : Number.parseInt(raw, 10)
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new Error(`Invalid --seed value: ${raw}`)
  }
  return parsed >>> 0
}

function sleep(ms, signal) {
  if (ms <= 0) {
    signal?.throwIfAborted()
    return Promise.resolve()
  }
  return new Promise((resolvePromise, rejectPromise) => {
    if (signal?.aborted) {
      rejectPromise(signal.reason)
      return
    }
    let onAbort
    const timer = setTimeout(() => {
      if (onAbort && signal) signal.removeEventListener("abort", onAbort)
      resolvePromise()
    }, ms)
    if (signal) {
      onAbort = () => {
        clearTimeout(timer)
        rejectPromise(signal.reason)
      }
      signal.addEventListener("abort", onAbort, { once: true })
    }
  })
}

function classifyError(error, signal) {
  if (typeof chatStream.classifyStreamError === "function") {
    return chatStream.classifyStreamError(error, signal)
  }
  if (signal?.aborted || (error && typeof error === "object" && error.name === "AbortError")) {
    return { kind: "aborted", recoverable: false, resyncRequired: false }
  }
  if (
    error &&
    typeof error === "object" &&
    (error.resyncRequired === true || error.name === "ReplayWindowExpiredError")
  ) {
    return {
      kind: "resync_required",
      recoverable: false,
      resyncRequired: true,
      code: "REPLAY_WINDOW_EXPIRED",
    }
  }
  if (error instanceof ChatProtocolError) {
    return { kind: "protocol", recoverable: false, resyncRequired: false, code: "PROTOCOL_ERROR" }
  }
  return { kind: "recoverable", recoverable: true, resyncRequired: false }
}

function makeReplayWindowExpiredError(stream, requestedAfterSequence, earliestSequence, latestSequence) {
  if (typeof chatStream.ReplayWindowExpiredError === "function") {
    return new chatStream.ReplayWindowExpiredError({
      stream,
      requestedAfterSequence,
      earliestSequence,
      latestSequence,
    })
  }
  const err = new IncompleteChatStreamError(
    `Replay window expired for "${stream}": requested after ${requestedAfterSequence}, retained ${earliestSequence}..${latestSequence}.`,
  )
  err.name = "ReplayWindowExpiredError"
  err.stream = stream
  err.requestedAfterSequence = requestedAfterSequence
  err.earliestSequence = earliestSequence
  err.latestSequence = latestSequence
  err.resyncRequired = true
  err.code = "REPLAY_WINDOW_EXPIRED"
  return err
}

/**
 * Write a compact, self-contained deterministic JSON failure reproducer.
 * Can be replayed offline with `replayMinimalRepro(path)`.
 */
export async function writeMinimalRepro(filePath, failureContext) {
  const resolvedPath = resolve(filePath)
  await mkdir(dirname(resolvedPath), { recursive: true })
  const artifact = {
    format: "open-resumable-chat-stream-repro-v1",
    createdAt: new Date().toISOString(),
    scenario: failureContext.scenario ?? "unknown",
    seed: failureContext.seed >>> 0,
    stream: failureContext.stream,
    initialCursor: failureContext.initialCursor ?? { stream: failureContext.stream, afterSequence: 0 },
    failingSequenceRange: failureContext.failingSequenceRange,
    faultSchedule: failureContext.faultSchedule ?? [],
    wireNdjsonLines: failureContext.wireNdjsonLines ?? [],
    chunkSizes: failureContext.chunkSizes ?? [19, 13, 29, 4096],
    expected: failureContext.expected,
    actual: failureContext.actual,
  }
  await writeFile(resolvedPath, `${JSON.stringify(artifact, null, 2)}\n`, "utf8")
  return { path: resolvedPath, artifact }
}

/**
 * Replay a minimal reproducer file (or in-memory artifact) through `readFrames`
 * and return the observed delivered sequences, final cursor, and error outcome.
 */
export async function replayMinimalRepro(reproOrPath, mod = chatStream) {
  const artifact =
    typeof reproOrPath === "string"
      ? JSON.parse(await readFile(resolve(reproOrPath), "utf8"))
      : reproOrPath

  const wireText = artifact.wireNdjsonLines.join("\n") + "\n"
  const wireBytes = Buffer.from(wireText, "utf8")
  const chunkSizes =
    Array.isArray(artifact.chunkSizes) && artifact.chunkSizes.length > 0
      ? artifact.chunkSizes
      : [wireBytes.byteLength]

  async function* wireChunks() {
    let offset = 0
    let idx = 0
    while (offset < wireBytes.byteLength) {
      const size = Math.max(1, chunkSizes[idx++ % chunkSizes.length])
      const end = Math.min(wireBytes.byteLength, offset + size)
      yield wireBytes.subarray(offset, end)
      offset = end
    }
  }

  const deliveredSequences = []
  let cursor = { ...artifact.initialCursor }
  let caughtError = null

  try {
    const stream = mod.readFrames(wireChunks(), {
      cursor,
      parse: (v) => v,
      maxQueuedFrames: 2,
    })
    for await (const { frame, ack } of stream) {
      deliveredSequences.push(frame.sequence)
      cursor = ack()
    }
  } catch (error) {
    caughtError = {
      name: error instanceof Error ? error.name : typeof error,
      message: error instanceof Error ? error.message : String(error),
      code: error && typeof error === "object" && "code" in error ? error.code : undefined,
      isProtocolError: error instanceof mod.ChatProtocolError,
      isIncompleteStreamError: error instanceof mod.IncompleteChatStreamError,
    }
  }

  return {
    stream: artifact.stream,
    deliveredSequences,
    finalCursor: cursor,
    error: caughtError,
  }
}

function makeScenarioAPayload(streamIdx, seq) {
  return `s${streamIdx}#${seq}: 雨🌍`
}

/**
 * Scenario A: 100,000 frames across 100 logical streams (1,000 frames/stream)
 * with 1,000 deterministic interruptions (10 per stream: mid-frame cuts,
 * multi-byte UTF-8 splits, overlap replays, blank lines, disconnects).
 */
export async function runScenarioA(seed, emitReproPath) {
  const rng = createRng(seed)
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"
  const streamCount = 100
  const framesPerStream = 1_000
  const interruptionsPerStream = 10
  const expectedTotalFrames = streamCount * framesPerStream
  const expectedInterruptions = streamCount * interruptionsPerStream

  const maxBytes = 4096
  const maxChunkBytes = 256
  const maxBufferedBound = maxBytes + maxChunkBytes * 2
  const maxQueuedFrames = 2
  const maxQueuedBytes = 2048

  let totalDelivered = 0
  let missingFrames = 0
  let duplicateDeliveries = 0
  let totalDuplicatesSuppressed = 0
  let totalReconnects = 0
  let totalInterruptionsInjected = 0
  let totalBlankLinesInserted = 0
  let peakBufferedBytes = 0
  let peakQueuedFrames = 0
  let peakQueuedBytes = 0
  let transportWaitMs = 0
  const diagnosticCounts = Object.create(null)

  const disconnectError = new Error("Synthetic transport interruption")
  const wallStart = performance.now()

  for (let s = 0; s < streamCount; s++) {
    const streamName = `stress-${String(s).padStart(3, "0")}`
    // Deterministic schedule: 10 unique cut points across the 1,000-frame stream.
    const cuts = new Array(interruptionsPerStream)
    for (let b = 0; b < interruptionsPerStream; b++) {
      cuts[b] = b * 100 + 1 + rng.int(98)
    }

    let cutIdx = 0
    let attempt = 0
    let expectedSeq = 1
    let durableCursor = { stream: streamName, afterSequence: 0 }
    const streamFaultLog = []

    const stream = readResumableFrames(
      async function* connect(cursor) {
        const genStart = performance.now()
        attempt++
        const after = cursor.afterSequence
        const nextCut = cutIdx < cuts.length ? cuts[cutIdx] : framesPerStream
        const endSeq = nextCut < framesPerStream ? nextCut : framesPerStream
        const willInterrupt = cutIdx < cuts.length && endSeq < framesPerStream

        // Overlap replay of 1-2 committed frames on reconnects.
        const overlapCount = attempt > 1 && after > 0 ? 1 + rng.int(2) : 0
        const startSeq = Math.max(1, after - overlapCount + 1)

        const parts = []
        if (attempt % 2 === 1) {
          parts.push(Buffer.from("\n  \n"))
          totalBlankLinesInserted += 2
        }
        for (let seq = startSeq; seq <= endSeq; seq++) {
          parts.push(
            encode({
              stream: streamName,
              sequence: seq,
              cursor: seq * 3,
              data: makeScenarioAPayload(s, seq),
            }),
          )
          if (seq % 137 === 0) {
            parts.push(Buffer.from("\r\n\n"))
            totalBlankLinesInserted += 2
          }
        }
        if (willInterrupt) {
          // Cut the following frame mid-bytes (often inside UTF-8 emoji/CJK sequence).
          const partialSource = encode({
            stream: streamName,
            sequence: endSeq + 1,
            cursor: (endSeq + 1) * 3,
            data: makeScenarioAPayload(s, endSeq + 1),
          })
          const cutBytes = 1 + rng.int(partialSource.byteLength - 1)
          parts.push(partialSource.subarray(0, cutBytes))
          streamFaultLog.push({
            type: "mid_frame_disconnect",
            attempt,
            afterSequence: endSeq,
            overlapCount,
            truncatedBytes: cutBytes,
          })
          cutIdx++
          totalInterruptionsInjected++
        }

        const wire = Buffer.concat(parts)
        // Slice into random 1..maxChunkBytes chunks (guaranteed to cross UTF-8 boundaries).
        const chunks = []
        for (let off = 0; off < wire.byteLength; ) {
          const step = 1 + rng.int(maxChunkBytes)
          const next = Math.min(wire.byteLength, off + step)
          chunks.push(wire.subarray(off, next))
          off = next
        }
        transportWaitMs += performance.now() - genStart

        for (let i = 0; i < chunks.length; i++) {
          yield chunks[i]
        }
        if (willInterrupt) {
          throw disconnectError
        }
      },
      {
        cursor: durableCursor,
        parse: String,
        maxBytes,
        maxQueuedFrames,
        maxQueuedBytes,
        maxReconnects: interruptionsPerStream + 2,
        backoffMs: 0,
        ...(hasEnhancedApi
          ? {
              backpressure: "wait",
              onDiagnostic: (event) => {
                diagnosticCounts[event.type] = (diagnosticCounts[event.type] ?? 0) + 1
              },
            }
          : {}),
      },
    )

    try {
      for await (const { frame, ack } of stream) {
        if (frame.sequence < expectedSeq) {
          duplicateDeliveries++
          throw new Error(`Duplicate delivery on ${streamName}: got ${frame.sequence}, expected ${expectedSeq}`)
        }
        if (frame.sequence > expectedSeq) {
          missingFrames += frame.sequence - expectedSeq
          throw new Error(`Missing frame(s) on ${streamName}: got ${frame.sequence}, expected ${expectedSeq}`)
        }
        const expectedData = makeScenarioAPayload(s, expectedSeq)
        if (frame.data !== expectedData) {
          throw new Error(`Payload mismatch on ${streamName}#${expectedSeq}`)
        }
        const preAckStats = stream.stats()
        if (preAckStats.bufferedBytes > peakBufferedBytes) peakBufferedBytes = preAckStats.bufferedBytes
        if (preAckStats.queuedFrames > peakQueuedFrames) peakQueuedFrames = preAckStats.queuedFrames
        if (preAckStats.queuedBytes > peakQueuedBytes) peakQueuedBytes = preAckStats.queuedBytes

        if (preAckStats.bufferedBytes > maxBufferedBound) {
          throw new Error(`bufferedBytes exceeded bound: ${preAckStats.bufferedBytes} > ${maxBufferedBound}`)
        }
        if (preAckStats.queuedFrames > maxQueuedFrames) {
          throw new Error(`queuedFrames exceeded bound: ${preAckStats.queuedFrames} > ${maxQueuedFrames}`)
        }
        if (preAckStats.queuedBytes > maxQueuedBytes) {
          throw new Error(`queuedBytes exceeded bound: ${preAckStats.queuedBytes} > ${maxQueuedBytes}`)
        }

        durableCursor = ack()
        assert.equal(durableCursor.afterSequence, expectedSeq)
        assert.equal(durableCursor.cursor, expectedSeq * 3)
        expectedSeq++
        totalDelivered++
      }

      if (expectedSeq - 1 !== framesPerStream) {
        missingFrames += framesPerStream - (expectedSeq - 1)
        throw new Error(`Stream ${streamName} ended early at ${expectedSeq - 1} of ${framesPerStream}`)
      }
      const st = stream.stats()
      assert.equal(st.bufferedBytes, 0, `${streamName} retained bufferedBytes after completion`)
      assert.equal(st.queuedFrames, 0)
      assert.equal(st.queuedBytes, 0)
      if (st.peakQueuedFrames > peakQueuedFrames) peakQueuedFrames = st.peakQueuedFrames
      if (st.peakQueuedBytes > peakQueuedBytes) peakQueuedBytes = st.peakQueuedBytes
      totalDuplicatesSuppressed += st.duplicatesSuppressed
      totalReconnects += st.reconnects
    } catch (error) {
      const failSeq = expectedSeq
      const windowStart = Math.max(1, failSeq - 2)
      const windowEnd = Math.min(framesPerStream, failSeq + 2)
      const wireNdjsonLines = []
      for (let seq = windowStart; seq <= windowEnd; seq++) {
        wireNdjsonLines.push(
          JSON.stringify({
            stream: streamName,
            sequence: seq,
            cursor: seq * 3,
            data: makeScenarioAPayload(s, seq),
          }),
        )
      }
      const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-${streamName}.json`)
      await writeMinimalRepro(reproOut, {
        scenario: "scenarioA_100k_100streams_1000interruptions",
        seed,
        stream: streamName,
        initialCursor: { stream: streamName, afterSequence: windowStart - 1 },
        failingSequenceRange: { start: windowStart, end: windowEnd },
        faultSchedule: streamFaultLog.slice(-3),
        wireNdjsonLines,
        expected: { sequence: expectedSeq, totalFrames: framesPerStream },
        actual: { error: error instanceof Error ? error.message : String(error), lastCursor: durableCursor },
      })
      throw error
    }
  }

  const totalWallMs = performance.now() - wallStart
  const protocolCpuMs = Math.max(0, totalWallMs - transportWaitMs)

  assert.equal(totalDelivered, expectedTotalFrames)
  assert.equal(missingFrames, 0)
  assert.equal(duplicateDeliveries, 0)
  assert.equal(totalInterruptionsInjected, expectedInterruptions)
  assert.equal(totalReconnects, expectedInterruptions)
  assert.ok(totalDuplicatesSuppressed >= expectedInterruptions, "expected overlap duplicates suppressed")
  assert.ok(peakBufferedBytes <= maxBufferedBound)
  assert.ok(peakQueuedFrames <= maxQueuedFrames)
  assert.ok(peakQueuedBytes <= maxQueuedBytes)

  return {
    passed: true,
    streams: streamCount,
    framesPerStream,
    totalFramesDelivered: totalDelivered,
    missingFrames,
    duplicateDeliveries,
    interruptionsInjected: totalInterruptionsInjected,
    reconnectsObserved: totalReconnects,
    duplicatesSuppressed: totalDuplicatesSuppressed,
    blankLinesInserted: totalBlankLinesInserted,
    bounds: {
      maxBufferedBound,
      peakBufferedBytes,
      maxQueuedFrames,
      peakQueuedFrames,
      maxQueuedBytes,
      peakQueuedBytes,
    },
    timing: {
      totalWallMs: +totalWallMs.toFixed(2),
      transportWaitMs: +transportWaitMs.toFixed(2),
      protocolCpuMs: +protocolCpuMs.toFixed(2),
      protocolFramesPerSec: Math.round(totalDelivered / (Math.max(protocolCpuMs, 0.01) / 1000)),
    },
    diagnosticCounts,
  }
}

/**
 * Scenario B:
 * - B1: Real 100 ms slow consumer persistence (setTimeout(100)), durable-ack-only cursor,
 *       backpressure cap enforcement (including `backpressure: "wait"` when supported),
 *       and strict separation of consumerWaitMs + networkWaitMs vs protocolCpuMs.
 * - B2: Mid-write user cancellation via AbortController without cursor corruption + clean resume.
 * - B3: Multi-stream independent cancellation (both multiplexer and concurrent resumable streams).
 */
export async function runScenarioB(seed) {
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"
  const slowWriteMs = 100
  const networkChunkDelayMs = 10

  // --- B1: Real 100 ms slow consumer persistence + backpressure ---
  let consumerWaitMs = 0
  let networkWaitMs = 0
  const b1WallStart = performance.now()

  const b1StreamName = "slow-consumer-100ms"
  const b1FrameCount = 5
  const b1Records = Array.from({ length: b1FrameCount }, (_, i) =>
    encode({
      stream: b1StreamName,
      sequence: i + 1,
      cursor: (i + 1) * 10,
      data: `Slow durable payload ${i + 1} 🐢`,
    }),
  )

  let b1Connects = 0
  let durableCursor = { stream: b1StreamName, afterSequence: 0 }
  const b1Diagnostics = []

  const b1Stream = readResumableFrames(
    async function* connect(cursor, signal) {
      b1Connects++
      const dropAfter = b1Connects === 1 ? 2 : b1FrameCount
      const overlapStart = b1Connects > 1 && cursor.afterSequence > 0 ? cursor.afterSequence - 1 : cursor.afterSequence
      for (let i = overlapStart; i < dropAfter; i++) {
        const netStart = performance.now()
        await sleep(networkChunkDelayMs, signal)
        networkWaitMs += performance.now() - netStart
        yield b1Records[i]
      }
      if (dropAfter < b1FrameCount) {
        yield b1Records[dropAfter].subarray(0, 14)
        throw new Error("Transient transport drop during slow consumer")
      }
    },
    {
      cursor: durableCursor,
      parse: String,
      maxReconnects: 3,
      maxQueuedFrames: 1,
      maxQueuedBytes: 1024,
      ...(hasEnhancedApi
        ? {
            backpressure: "wait",
            highWaterMarkFrames: 1,
            onDiagnostic: (e) => b1Diagnostics.push(e),
          }
        : {}),
    },
  )

  for await (const { frame, ack } of b1Stream) {
    // Cursor MUST NOT advance before durable async write completes.
    assert.equal(durableCursor.afterSequence, frame.sequence - 1)
    const cStart = performance.now()
    await sleep(slowWriteMs)
    consumerWaitMs += performance.now() - cStart
    assert.equal(durableCursor.afterSequence, frame.sequence - 1)
    durableCursor = ack()
    assert.equal(durableCursor.afterSequence, frame.sequence)
  }

  const b1Stats = b1Stream.stats()
  assert.equal(durableCursor.afterSequence, b1FrameCount)
  assert.equal(b1Stats.reconnects, 1)
  assert.ok(b1Stats.peakQueuedFrames <= 1)
  assert.ok(b1Stats.peakQueuedBytes <= 1024)
  assert.equal(b1Stats.bufferedBytes, 0)

  // Explicit `backpressure: "wait"` pull pause verification with real 100ms write when supported.
  let backpressureWaitResult = { supported: hasEnhancedApi, waits: 0, waitMs: 0, peakQueuedFrames: 0 }
  if (hasEnhancedApi) {
    const bpDiag = []
    const bpRecords = [1, 2, 3].map((seq) =>
      encode({ stream: "bp-wait-100ms", sequence: seq, data: `BP frame ${seq}` }),
    )
    const bpStream = readFrames(
      (async function* () {
        yield Buffer.concat(bpRecords)
      })(),
      {
        cursor: { stream: "bp-wait-100ms", afterSequence: 0 },
        parse: String,
        maxQueuedFrames: 1,
        maxQueuedBytes: 1024,
        backpressure: "wait",
        highWaterMarkFrames: 1,
        onDiagnostic: (e) => bpDiag.push(e),
      },
    )

    const first = await bpStream.next()
    assert.equal(first.done, false)
    const write1 = (async () => {
      const cStart = performance.now()
      await sleep(slowWriteMs)
      consumerWaitMs += performance.now() - cStart
      first.value.ack()
    })()
    // Pull frame 2 immediately while frame 1 is still unacked -> must wait on backpressure.
    const secondPromise = bpStream.next()
    await write1
    const second = await secondPromise
    assert.equal(second.done, false)
    assert.equal(second.value.frame.sequence, 2)
    second.value.ack()
    const third = await bpStream.next()
    assert.equal(third.done, false)
    assert.equal(third.value.frame.sequence, 3)
    third.value.ack()
    const doneStep = await bpStream.next()
    assert.equal(doneStep.done, true)

    const bpStats = bpStream.stats()
    assert.ok((bpStats.backpressureWaits ?? 0) >= 1, "expected backpressure wait to engage")
    assert.ok((bpStats.backpressureWaitMs ?? 0) >= 70, "expected ~100ms backpressure wait")
    assert.ok(bpStats.peakQueuedFrames <= 1)
    assert.ok(bpStats.peakQueuedBytes <= 1024)
    assert.ok(bpDiag.some((e) => e.type === "backpressure_enter"))
    assert.ok(bpDiag.some((e) => e.type === "backpressure_exit"))
    backpressureWaitResult = {
      supported: true,
      waits: bpStats.backpressureWaits ?? 0,
      waitMs: +(bpStats.backpressureWaitMs ?? 0).toFixed(2),
      peakQueuedFrames: bpStats.peakQueuedFrames,
      peakQueuedBytes: bpStats.peakQueuedBytes,
    }
  }

  const b1WallMs = performance.now() - b1WallStart
  const b1ProtocolCpuMs = Math.max(0, b1WallMs - consumerWaitMs - networkWaitMs)

  // --- B2: Mid-write user cancellation without cursor corruption ---
  const b2StreamName = "mid-write-cancel"
  const b2Records = Array.from({ length: 6 }, (_, i) =>
    encode({ stream: b2StreamName, sequence: i + 1, cursor: (i + 1) * 7, data: `Cancel-safe ${i + 1}` }),
  )
  let b2DurableCursor = { stream: b2StreamName, afterSequence: 0 }
  const cancelController = new AbortController()
  const cancelReason = new Error("User aborted during slow durable write")
  let danglingAck = null

  const b2Stream = readResumableFrames(
    async function* connect(cursor, signal) {
      for (let i = cursor.afterSequence; i < b2Records.length; i++) {
        signal?.throwIfAborted()
        yield b2Records[i]
      }
    },
    {
      cursor: b2DurableCursor,
      parse: String,
      maxReconnects: 3,
      signal: cancelController.signal,
    },
  )

  let b2Caught = null
  try {
    for await (const { frame, ack } of b2Stream) {
      if (frame.sequence === 3) {
        danglingAck = ack
        setTimeout(() => cancelController.abort(cancelReason), 25)
      }
      await sleep(frame.sequence === 3 ? slowWriteMs : 5, cancelController.signal)
      cancelController.signal.throwIfAborted()
      b2DurableCursor = ack()
    }
  } catch (error) {
    b2Caught = error
  }

  assert.equal(b2Caught, cancelReason)
  assert.equal(b2DurableCursor.afterSequence, 2, "cursor must stay at 2 after mid-write abort")
  assert.equal(b2Stream.stats().reconnects, 0, "abort must not trigger reconnect")
  assert.equal(b2Stream.stats().bufferedBytes, 0)
  // Calling ack() on the aborted frame must fail closed and never advance cursor.
  assert.throws(() => danglingAck())

  // Resume cleanly from durable cursor 2 and finish frames 3..6.
  const b2DeliveredAfterResume = []
  const b2Resume = readResumableFrames(
    async function* connect(cursor) {
      const start = Math.max(0, cursor.afterSequence - 1)
      for (let i = start; i < b2Records.length; i++) yield b2Records[i]
    },
    { cursor: b2DurableCursor, parse: String, maxReconnects: 1 },
  )
  for await (const { frame, ack } of b2Resume) {
    b2DeliveredAfterResume.push(frame.sequence)
    b2DurableCursor = ack()
  }
  assert.deepEqual(b2DeliveredAfterResume, [3, 4, 5, 6])
  assert.equal(b2DurableCursor.afterSequence, 6)

  // --- B3: Multi-stream independent cancellation (multiplexer + concurrent resumable streams) ---
  const muxStreams = 6
  const muxPerStream = 40
  const interleaved = []
  for (let seq = 1; seq <= muxPerStream; seq++) {
    for (let s = 0; s < muxStreams; s++) {
      interleaved.push(
        encode({
          stream: `mux-${s}`,
          sequence: seq,
          cursor: seq * 2,
          data: `mux-${s}#${seq} 🌧️`,
        }),
      )
    }
  }
  const muxWire = Buffer.concat(interleaved)
  const muxReceived = new Map(Array.from({ length: muxStreams }, (_, s) => [`mux-${s}`, []]))
  const muxIsolatedErrors = []

  const muxTest = createStreamMultiplexer({
    parse: String,
    maxStreams: muxStreams,
    maxQueuedFramesPerStream: 8,
    allowDynamicStreams: false,
    onStreamError: (stream, err) => {
      muxIsolatedErrors.push({ stream, message: err.message })
    },
  })
  const hasNativeMuxCancel = typeof muxTest.cancel === "function"
  const mux1Controller = new AbortController()
  for (let s = 0; s < muxStreams; s++) {
    const name = `mux-${s}`
    if (hasNativeMuxCancel && s === 1) {
      muxTest.register({ stream: name, afterSequence: 0 }, { signal: mux1Controller.signal })
    } else {
      muxTest.register({ stream: name, afterSequence: 0 })
    }
  }

  let cancelledUnackedDelivery = null
  const onMuxFrame = (delivery) => {
    const { stream, frame, ack } = delivery
    muxReceived.get(stream).push(frame.sequence)
    if (stream === "mux-1" && frame.sequence === 12) {
      cancelledUnackedDelivery = delivery
      if (hasNativeMuxCancel) {
        mux1Controller.abort(new Error("Cancel mux-1 via AbortSignal"))
      } else {
        muxTest.unregister("mux-1")
      }
      return
    }
    if (stream === "mux-3" && frame.sequence === 12) {
      ack()
      if (hasNativeMuxCancel) {
        muxTest.cancel("mux-3", new Error("Explicit cancel mux-3"))
      } else {
        muxTest.unregister("mux-3")
      }
      return
    }
    ack()
  }

  for (let off = 0; off < muxWire.byteLength; off += 29) {
    muxTest.push(muxWire.subarray(off, Math.min(muxWire.byteLength, off + 29)), onMuxFrame)
  }
  muxTest.finish(onMuxFrame)

  assert.ok(cancelledUnackedDelivery !== null)
  assert.throws(() => cancelledUnackedDelivery.ack(), "cancelled stream ack must fail closed")

  const muxStats = muxTest.stats()
  if (hasNativeMuxCancel) {
    assert.equal(muxTest.isCancelled("mux-1"), true)
    assert.equal(muxTest.isCancelled("mux-3"), true)
    assert.equal(muxTest.isCancelled("mux-0"), false)
    assert.equal(muxIsolatedErrors.length, 0, "native cancel drops in-flight frames silently without errors")
    assert.equal(muxStats.cancelledFramesDropped, (muxPerStream - 12) * 2)
  } else {
    assert.equal(muxIsolatedErrors.length, (muxPerStream - 12) * 2)
  }

  // Sibling streams finish 1..40 with 0 missing and 0 duplicates.
  for (const sibling of ["mux-0", "mux-2", "mux-4", "mux-5"]) {
    const seqs = muxReceived.get(sibling)
    assert.equal(seqs.length, muxPerStream, `${sibling} delivered all frames`)
    for (let i = 0; i < muxPerStream; i++) assert.equal(seqs[i], i + 1)
    assert.equal(muxTest.cursor(sibling)?.afterSequence, muxPerStream)
  }
  assert.equal(muxReceived.get("mux-1").length, 12)
  assert.equal(muxReceived.get("mux-3").length, 12)

  // Concurrent `readResumableFrames` independent stream cancellation.
  const concurrentControllers = [0, 1, 2, 3].map(() => new AbortController())
  const concurrentResults = await Promise.allSettled(
    concurrentControllers.map(async (ctrl, idx) => {
      const name = `concurrent-${idx}`
      const frames = Array.from({ length: 20 }, (_, i) =>
        encode({ stream: name, sequence: i + 1, data: `c-${idx}-${i + 1}` }),
      )
      let delivered = 0
      const rs = readResumableFrames(
        async function* (cursor, signal) {
          for (let i = cursor.afterSequence; i < frames.length; i++) {
            await sleep(2, signal)
            yield frames[i]
          }
        },
        { cursor: { stream: name, afterSequence: 0 }, parse: String, signal: ctrl.signal },
      )
      for await (const { frame, ack } of rs) {
        if ((idx === 1 || idx === 2) && frame.sequence === 5) {
          ctrl.abort(new Error(`Cancelled ${name}`))
        }
        ack()
        delivered++
      }
      return delivered
    }),
  )
  assert.equal(concurrentResults[0].status, "fulfilled")
  assert.equal(concurrentResults[0].value, 20)
  assert.equal(concurrentResults[1].status, "rejected")
  assert.equal(concurrentResults[2].status, "rejected")
  assert.equal(concurrentResults[3].status, "fulfilled")
  assert.equal(concurrentResults[3].value, 20)

  return {
    passed: true,
    seed,
    slowConsumer100ms: {
      framesCommitted: b1FrameCount,
      slowWriteMs,
      reconnects: b1Stats.reconnects,
      peakQueuedFrames: b1Stats.peakQueuedFrames,
      peakQueuedBytes: b1Stats.peakQueuedBytes,
      backpressureWait: backpressureWaitResult,
      timing: {
        totalWallMs: +b1WallMs.toFixed(2),
        consumerWaitMs: +consumerWaitMs.toFixed(2),
        networkWaitMs: +networkWaitMs.toFixed(2),
        protocolCpuMs: +b1ProtocolCpuMs.toFixed(2),
      },
    },
    midWriteCancellation: {
      abortedAtDurableSequence: 2,
      resumedSequences: b2DeliveredAfterResume,
      finalSequence: b2DurableCursor.afterSequence,
    },
    multiStreamIndependentCancellation: {
      nativeMuxCancelSupported: hasNativeMuxCancel,
      cancelledStreams: ["mux-1", "mux-3"],
      completedSiblingStreams: ["mux-0", "mux-2", "mux-4", "mux-5"],
      cancelledFramesDropped: hasNativeMuxCancel ? muxStats.cancelledFramesDropped : muxIsolatedErrors.length,
      concurrentResumableSiblingsCompleted: [0, 3].every((i) => concurrentResults[i].status === "fulfilled"),
    },
  }
}

/**
 * Scenario C: Out-of-replay-window resync required via both maxFrames and maxBytes eviction
 * (plus native `createMemoryTransport` check when available).
 */
export async function runScenarioC(seed) {
  const hasNativeReplayError = typeof chatStream.ReplayWindowExpiredError === "function"
  const hasMemoryTransport = typeof chatStream.createMemoryTransport === "function"

  // C1: Eviction by maxFrames
  const frameBuf = createReplayBuffer({ stream: "resync-frames", maxFrames: 16 })
  for (let i = 1; i <= 50; i++) {
    frameBuf.append(`Frame ${i}`, i * 5)
  }
  const frameReplay = frameBuf.replayAfter({ stream: "resync-frames", afterSequence: 10 })
  assert.equal(frameReplay.gap, true)
  assert.equal(frameReplay.earliestSequence, 35)
  assert.equal(frameReplay.latestSequence, 50)
  assert.equal(frameBuf.evictedBefore(), 35)

  const frameStream = readResumableFrames(
    async function* (cursor) {
      const r = frameBuf.replayAfter(cursor)
      if (r.gap) {
        throw makeReplayWindowExpiredError(
          cursor.stream,
          cursor.afterSequence,
          r.earliestSequence,
          r.latestSequence,
        )
      }
      for (const b of r.encoded) yield b
    },
    {
      cursor: { stream: "resync-frames", afterSequence: 10 },
      parse: String,
      maxReconnects: 3,
    },
  )

  let frameErr = null
  try {
    for await (const { ack } of frameStream) ack()
    assert.fail("Expected resync-required error for maxFrames eviction")
  } catch (err) {
    frameErr = err
  }
  const frameClass = classifyError(frameErr)
  assert.equal(frameClass.kind, "resync_required")
  assert.equal(frameClass.resyncRequired, true)
  assert.equal(frameClass.recoverable, false)
  assert.equal(frameStream.stats().reconnects, 0, "resync_required must not retry")
  if (hasNativeReplayError) {
    assert.ok(frameErr instanceof chatStream.ReplayWindowExpiredError)
  }
  if (typeof chatStream.isResyncRequiredError === "function") {
    assert.equal(chatStream.isResyncRequiredError(frameErr), true)
  }

  // C2: Eviction by maxBytes
  const byteBuf = createReplayBuffer({ stream: "resync-bytes", maxFrames: 1000, maxBytes: 512 })
  for (let i = 1; i <= 30; i++) {
    byteBuf.append(`Byte-capped payload #${i}: 0123456789abcdef`, i * 2)
  }
  const byteStats = byteBuf.stats()
  assert.ok(byteStats.bytes <= 512)
  assert.ok(byteStats.totalEvicted > 0)
  const byteReplay = byteBuf.replayAfter({ stream: "resync-bytes", afterSequence: 0 })
  assert.equal(byteReplay.gap, true)
  assert.ok(byteReplay.earliestSequence > 1)

  const byteStream = readResumableFrames(
    async function* (cursor) {
      const r = byteBuf.replayAfter(cursor)
      if (r.gap) {
        throw makeReplayWindowExpiredError(
          cursor.stream,
          cursor.afterSequence,
          r.earliestSequence,
          r.latestSequence,
        )
      }
      for (const b of r.encoded) yield b
    },
    {
      cursor: { stream: "resync-bytes", afterSequence: 0 },
      parse: String,
      maxReconnects: 2,
    },
  )

  let byteErr = null
  try {
    for await (const { ack } of byteStream) ack()
    assert.fail("Expected resync-required error for maxBytes eviction")
  } catch (err) {
    byteErr = err
  }
  const byteClass = classifyError(byteErr)
  assert.equal(byteClass.kind, "resync_required")
  assert.equal(byteStream.stats().reconnects, 0)

  // C3: Direct `createMemoryTransport` replay-window expiry verification when merged.
  let memoryTransportVerified = false
  if (hasMemoryTransport) {
    const mtFrames = Array.from({ length: 24 }, (_, i) => ({
      stream: "mt-expired",
      sequence: i + 1,
      cursor: (i + 1) * 3,
      data: `mt-${i + 1}`,
    }))
    const transport = chatStream.createMemoryTransport({
      frames: mtFrames,
      seed,
      split: "random",
      replayWindowFrames: 8,
    })
    const mtStream = readResumableFrames(transport.connect, {
      cursor: { stream: "mt-expired", afterSequence: 2 },
      parse: String,
      maxReconnects: 2,
    })
    let mtErr = null
    try {
      for await (const { ack } of mtStream) ack()
      assert.fail("Expected createMemoryTransport ReplayWindowExpiredError")
    } catch (err) {
      mtErr = err
    }
    assert.equal(classifyError(mtErr).kind, "resync_required")
    assert.equal(mtStream.stats().reconnects, 0)
    memoryTransportVerified = true
  }

  return {
    passed: true,
    nativeReplayWindowExpiredError: hasNativeReplayError,
    memoryTransportVerified,
    maxFramesEviction: {
      earliestSequence: frameReplay.earliestSequence,
      latestSequence: frameReplay.latestSequence,
      requestedAfterSequence: 10,
      classification: frameClass,
      reconnectsAttempted: frameStream.stats().reconnects,
    },
    maxBytesEviction: {
      maxBytes: 512,
      retainedBytes: byteStats.bytes,
      totalEvicted: byteStats.totalEvicted,
      earliestSequence: byteReplay.earliestSequence,
      latestSequence: byteReplay.latestSequence,
      classification: byteClass,
      reconnectsAttempted: byteStream.stats().reconnects,
    },
  }
}

/**
 * Self-test for `writeMinimalRepro` + `replayMinimalRepro`: writes a deterministic
 * synthetic failure fixture (sequence gap 1 -> 2 -> 4 across split chunks), reloads
 * it from disk, replays it, and asserts the exact protocol failure reproduces.
 */
export async function runReproSelfTest(seed, emitReproPath) {
  const tempDir = emitReproPath ? null : await mkdtemp(join(tmpdir(), "orcs-repro-selftest-"))
  const reproPath = emitReproPath ? resolve(emitReproPath) : join(tempDir, "minimal-repro.json")

  try {
    const context = {
      scenario: "minimal_repro_selftest_sequence_gap",
      seed,
      stream: "repro-gap",
      initialCursor: { stream: "repro-gap", afterSequence: 0 },
      failingSequenceRange: { start: 1, end: 4 },
      faultSchedule: [{ type: "sequence_gap", afterSequence: 2, emittedSequence: 4 }],
      wireNdjsonLines: [
        JSON.stringify({ stream: "repro-gap", sequence: 1, cursor: 3, data: "msg-1 🌍" }),
        JSON.stringify({ stream: "repro-gap", sequence: 2, cursor: 6, data: "msg-2 雨" }),
        JSON.stringify({ stream: "repro-gap", sequence: 4, cursor: 12, data: "msg-4 gap" }),
      ],
      chunkSizes: [17, 11, 23, 7, 1024],
      expected: {
        deliveredSequences: [1, 2],
        errorName: "IncompleteChatStreamError",
      },
      actual: {
        deliveredSequences: [1, 2],
        errorName: "IncompleteChatStreamError",
        message: "The chat stream skipped an event.",
      },
    }

    await writeMinimalRepro(reproPath, context)
    const replayed = await replayMinimalRepro(reproPath)
    assert.deepEqual(replayed.deliveredSequences, [1, 2])
    assert.equal(replayed.finalCursor.afterSequence, 2)
    assert.ok(replayed.error !== null, "minimal repro must reproduce error")
    assert.equal(replayed.error.name, "IncompleteChatStreamError")
    assert.equal(replayed.error.isIncompleteStreamError, true)
    assert.equal(replayed.error.isProtocolError, true)

    return {
      passed: true,
      emittedPath: emitReproPath ? reproPath : null,
      reproducedError: replayed.error.name,
      deliveredBeforeError: replayed.deliveredSequences,
    }
  } finally {
    if (tempDir) {
      await rm(tempDir, { recursive: true, force: true })
    }
  }
}

export async function runStressSuite(options = {}) {
  const seed = options.seed !== undefined ? Number(options.seed) >>> 0 : DEFAULT_SEED
  const emitReproPath = options.emitReproPath ?? null

  const scenarioA = await runScenarioA(seed, emitReproPath)
  const scenarioB = await runScenarioB(seed)
  const scenarioC = await runScenarioC(seed)
  const reproSelfTest = await runReproSelfTest(seed, emitReproPath)

  return {
    suite: "open-resumable-chat-stream-stress",
    nodeVersion: process.version,
    platform: `${process.platform}-${process.arch}`,
    seed,
    seedHex: `0x${seed.toString(16)}`,
    scenarioA_100k_100streams_1000interruptions: scenarioA,
    scenarioB_100ms_slow_consumer_cancel_backpressure: scenarioB,
    scenarioC_out_of_replay_window_resync: scenarioC,
    minimalReproSelfTest: reproSelfTest,
  }
}

function parseCliArgs(argv) {
  let seed = DEFAULT_SEED
  let emitReproPath = null
  let jsonOnly = false
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === "--seed") {
      if (!argv[i + 1]) throw new Error("Missing value for --seed")
      seed = parseSeed(argv[++i])
    } else if (arg === "--emit-repro") {
      if (!argv[i + 1]) throw new Error("Missing value for --emit-repro")
      emitReproPath = argv[++i]
    } else if (arg === "--json") {
      jsonOnly = true
    } else if (arg === "--help" || arg === "-h") {
      console.log("Usage: node stress.mjs [--seed <hex|int>] [--emit-repro <path>] [--json]")
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }
  return { seed, emitReproPath, jsonOnly }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { seed, emitReproPath, jsonOnly } = parseCliArgs(process.argv.slice(2))
  const report = await runStressSuite({ seed, emitReproPath })
  if (jsonOnly) {
    console.log(JSON.stringify(report, null, 2))
  } else {
    const a = report.scenarioA_100k_100streams_1000interruptions
    const b = report.scenarioB_100ms_slow_consumer_cancel_backpressure
    const c = report.scenarioC_out_of_replay_window_resync
    console.log(`Stress Suite PASSED (seed=${report.seedHex}, node=${report.nodeVersion})`)
    console.log(
      `  Scenario A: ${a.totalFramesDelivered.toLocaleString()} frames / ${a.streams} streams / ${a.reconnectsObserved} reconnects | missing=${a.missingFrames} dup=${a.duplicateDeliveries} | peakBuf=${a.bounds.peakBufferedBytes}B peakQ=${a.bounds.peakQueuedFrames} (${a.bounds.peakQueuedBytes}B) | protocolCpu=${a.timing.protocolCpuMs}ms transportWait=${a.timing.transportWaitMs}ms (${a.timing.protocolFramesPerSec.toLocaleString()} f/s)`,
    )
    console.log(
      `  Scenario B: 100ms slow consumer (${b.slowConsumer100ms.framesCommitted} frames) | consumerWait=${b.slowConsumer100ms.timing.consumerWaitMs}ms networkWait=${b.slowConsumer100ms.timing.networkWaitMs}ms protocolCpu=${b.slowConsumer100ms.timing.protocolCpuMs}ms | cancel+resume ok | multi-stream cancel ok (native=${b.multiStreamIndependentCancellation.nativeMuxCancelSupported})`,
    )
    console.log(
      `  Scenario C: maxFrames & maxBytes replay eviction -> resync_required (reconnects=0, nativeError=${c.nativeReplayWindowExpiredError}, memoryTransport=${c.memoryTransportVerified})`,
    )
    console.log(
      `  Repro Self-Test: reproduced ${report.minimalReproSelfTest.reproducedError} cleanly${report.minimalReproSelfTest.emittedPath ? ` (${report.minimalReproSelfTest.emittedPath})` : ""}`,
    )
  }
}
