import assert from "node:assert/strict"
import { once } from "node:events"
import { createServer } from "node:http"
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { dirname, join, resolve } from "node:path"
import { pipeline } from "node:stream/promises"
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
      return Math.floor((this.nextUint32() / 0x100000000) * maxExclusive)
    },
  }
}

function parseSeed(raw) {
  if (raw === undefined || raw.startsWith("--")) {
    throw new Error("Missing value for --seed")
  }
  let parsed
  if (/^0[xX][0-9a-fA-F]+$/.test(raw)) {
    parsed = Number.parseInt(raw.slice(2), 16)
  } else if (/^\d+$/.test(raw)) {
    parsed = Number.parseInt(raw, 10)
  } else {
    throw new Error(`Invalid --seed value: ${raw} (expected non-negative decimal or 0x hex)`)
  }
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

function copyCursor(cursor) {
  return cursor.cursor === undefined
    ? { stream: cursor.stream, afterSequence: cursor.afterSequence }
    : { stream: cursor.stream, afterSequence: cursor.afterSequence, cursor: cursor.cursor }
}

/**
 * Rolling ring recorder of actual raw wire chunks per connection attempt.
 * Keeps O(1) memory during stress runs and serializes raw bytes to base64 only on failure.
 */
function createWireRecorder(maxAttempts = 3) {
  const ring = []
  return {
    beginAttempt(attemptNumber, startCursor) {
      const entry = {
        attempt: attemptNumber,
        startCursor: copyCursor(startCursor),
        chunks: [],
        disconnected: false,
        disconnectMessage: undefined,
      }
      ring.push(entry)
      if (ring.length > maxAttempts) ring.shift()
      return entry
    },
    recordChunk(entry, chunk) {
      entry.chunks.push(chunk)
    },
    markDisconnect(entry, message) {
      entry.disconnected = true
      entry.disconnectMessage = message
    },
    snapshot() {
      const initialCursor = ring.length > 0 ? copyCursor(ring[0].startCursor) : undefined
      const attempts = ring.map((e) => ({
        attempt: e.attempt,
        startCursor: copyCursor(e.startCursor),
        chunksBase64: e.chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength).toString("base64")),
        chunkLengths: e.chunks.map((c) => c.byteLength),
        disconnected: e.disconnected,
        ...(e.disconnectMessage !== undefined ? { disconnectMessage: e.disconnectMessage } : {}),
      }))
      return { initialCursor, attempts }
    },
  }
}

function normalizeAttemptsForWrite(attempts) {
  if (!Array.isArray(attempts)) return []
  return attempts.map((a, idx) => {
    const chunksBase64 = Array.isArray(a.chunksBase64)
      ? a.chunksBase64
      : Array.isArray(a.chunks)
        ? a.chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength).toString("base64"))
        : []
    const chunkLengths = Array.isArray(a.chunkLengths)
      ? a.chunkLengths
      : Array.isArray(a.chunks)
        ? a.chunks.map((c) => c.byteLength)
        : chunksBase64.map((b64) => Buffer.from(b64, "base64").byteLength)
    return {
      attempt: a.attempt ?? idx + 1,
      ...(a.startCursor ? { startCursor: copyCursor(a.startCursor) } : {}),
      chunksBase64,
      chunkLengths,
      disconnected: Boolean(a.disconnected),
      ...(a.disconnectMessage !== undefined ? { disconnectMessage: a.disconnectMessage } : {}),
    }
  })
}

/**
 * Write a compact, self-contained deterministic JSON failure reproducer capturing
 * actual raw wire byte chunks per connection attempt, stream options, and full cursor.
 * Can be replayed offline with `replayMinimalRepro(path)`.
 */
export async function writeMinimalRepro(filePath, failureContext) {
  const resolvedPath = resolve(filePath)
  await mkdir(dirname(resolvedPath), { recursive: true })
  const attempts = normalizeAttemptsForWrite(failureContext.attempts)
  const initialCursor = failureContext.initialCursor
    ? copyCursor(failureContext.initialCursor)
    : attempts[0]?.startCursor
      ? copyCursor(attempts[0].startCursor)
      : { stream: failureContext.stream, afterSequence: 0 }

  const streamOptions = failureContext.streamOptions
    ? {
        ...(failureContext.streamOptions.maxBytes !== undefined ? { maxBytes: failureContext.streamOptions.maxBytes } : {}),
        ...(failureContext.streamOptions.maxQueuedFrames !== undefined ? { maxQueuedFrames: failureContext.streamOptions.maxQueuedFrames } : {}),
        ...(failureContext.streamOptions.maxQueuedBytes !== undefined ? { maxQueuedBytes: failureContext.streamOptions.maxQueuedBytes } : {}),
        ...(failureContext.streamOptions.maxPendingBytes !== undefined ? { maxPendingBytes: failureContext.streamOptions.maxPendingBytes } : {}),
        ...(failureContext.streamOptions.backpressure !== undefined ? { backpressure: failureContext.streamOptions.backpressure } : {}),
        ...(failureContext.streamOptions.maxReconnects !== undefined ? { maxReconnects: failureContext.streamOptions.maxReconnects } : {}),
      }
    : {}

  const artifact = {
    format: "open-resumable-chat-stream-repro-v2",
    createdAt: new Date().toISOString(),
    scenario: failureContext.scenario ?? "unknown",
    seed: failureContext.seed >>> 0,
    stream: failureContext.stream,
    initialCursor,
    streamOptions,
    failingSequenceRange: failureContext.failingSequenceRange,
    faultSchedule: failureContext.faultSchedule ?? [],
    attempts,
    ...(Array.isArray(failureContext.wireNdjsonLines) ? { wireNdjsonLines: failureContext.wireNdjsonLines } : {}),
    ...(Array.isArray(failureContext.chunkSizes) ? { chunkSizes: failureContext.chunkSizes } : {}),
    expected: failureContext.expected,
    actual: failureContext.actual,
  }
  await writeFile(resolvedPath, `${JSON.stringify(artifact, null, 2)}\n`, "utf8")
  return { path: resolvedPath, artifact }
}

/**
 * Replay a minimal reproducer file (or in-memory artifact) through `readResumableFrames`
 * (for multi-attempt / disconnecting raw-wire fixtures) or `readFrames` (for single-connection
 * fixtures), reproducing invalid UTF-8, mid-frame cuts, reconnects, and protocol errors faithfully.
 */
export async function replayMinimalRepro(reproOrPath, mod = chatStream) {
  const artifact =
    typeof reproOrPath === "string"
      ? JSON.parse(await readFile(resolve(reproOrPath), "utf8"))
      : reproOrPath

  const opts = artifact.streamOptions ?? {}
  const initialCursor = copyCursor(artifact.initialCursor)
  const hasRawAttempts = Array.isArray(artifact.attempts) && artifact.attempts.length > 0
  const decodedAttempts = hasRawAttempts
    ? artifact.attempts.map((a) => ({
        chunks: a.chunksBase64.map((b64) => Buffer.from(b64, "base64")),
        disconnected: Boolean(a.disconnected),
        disconnectMessage: a.disconnectMessage ?? "Replayed synthetic disconnect",
      }))
    : null

  const useResumable =
    hasRawAttempts &&
    (decodedAttempts.length > 1 ||
      decodedAttempts.some((a) => a.disconnected) ||
      (opts.maxReconnects !== undefined && opts.maxReconnects > 0))

  const baseReaderOpts = {
    cursor: initialCursor,
    parse: (v) => v,
    ...(opts.maxBytes !== undefined ? { maxBytes: opts.maxBytes } : {}),
    ...(opts.maxQueuedFrames !== undefined ? { maxQueuedFrames: opts.maxQueuedFrames } : { maxQueuedFrames: 2 }),
    ...(opts.maxQueuedBytes !== undefined ? { maxQueuedBytes: opts.maxQueuedBytes } : {}),
    ...(opts.maxPendingBytes !== undefined ? { maxPendingBytes: opts.maxPendingBytes } : {}),
    ...(opts.backpressure !== undefined && typeof mod.classifyStreamError === "function"
      ? { backpressure: opts.backpressure }
      : {}),
  }

  let stream
  if (useResumable) {
    let attemptIdx = 0
    stream = mod.readResumableFrames(
      async function* connect() {
        const entry = decodedAttempts[attemptIdx++]
        if (!entry) return
        for (const chunk of entry.chunks) {
          yield chunk
        }
        if (entry.disconnected) {
          throw new Error(entry.disconnectMessage)
        }
      },
      {
        ...baseReaderOpts,
        maxReconnects: opts.maxReconnects ?? Math.max(decodedAttempts.length, 2),
        backoffMs: 0,
      },
    )
  } else {
    async function* singleAttemptChunks() {
      if (hasRawAttempts) {
        for (const chunk of decodedAttempts[0].chunks) yield chunk
        return
      }
      const wireBytes = Buffer.from(`${(artifact.wireNdjsonLines ?? []).join("\n")}\n`, "utf8")
      const chunkSizes =
        Array.isArray(artifact.chunkSizes) && artifact.chunkSizes.length > 0
          ? artifact.chunkSizes
          : [wireBytes.byteLength]
      let offset = 0
      let idx = 0
      while (offset < wireBytes.byteLength) {
        const size = Math.max(1, chunkSizes[idx++ % chunkSizes.length])
        const end = Math.min(wireBytes.byteLength, offset + size)
        yield wireBytes.subarray(offset, end)
        offset = end
      }
    }
    stream = mod.readFrames(singleAttemptChunks(), baseReaderOpts)
  }

  const deliveredSequences = []
  let cursor = copyCursor(initialCursor)
  let caughtError = null

  try {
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

  const st = stream.stats()
  return {
    driver: useResumable ? "readResumableFrames" : "readFrames",
    stream: artifact.stream,
    deliveredSequences,
    finalCursor: cursor,
    reconnects: st.reconnects,
    duplicatesSuppressed: st.duplicatesSuppressed,
    bufferedBytes: st.bufferedBytes,
    error: caughtError,
  }
}

function makeScenarioAPayload(streamIdx, seq) {
  return `s${streamIdx}#${seq}: 雨🌍`
}

/**
 * Scenario A: 100,000 frames across 100 CONCURRENT logical streams (1,000 frames/stream)
 * with 1,000 deterministic interruptions (10 per stream: mid-frame cuts,
 * multi-byte UTF-8 splits, overlap replays, blank lines, disconnects).
 * Pre-generates wire segments per stream outside protocol timing (`fixtureGenMs`),
 * enforces `maxPendingBytes` / `maxQueuedFrames` / `maxQueuedBytes`, and exercises
 * real `backpressure: "wait"` under delayed acks on a subset of post-reconnect frames.
 */
export async function runScenarioA(seed, emitReproPath) {
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"
  const streamCount = 100
  const framesPerStream = 1_000
  const interruptionsPerStream = 10
  const expectedTotalFrames = streamCount * framesPerStream
  const expectedInterruptions = streamCount * interruptionsPerStream

  const maxBytes = 4096
  const maxPendingBytes = 4096
  const maxChunkBytes = 256
  const maxBufferedBound = maxBytes + maxPendingBytes
  const maxQueuedFrames = 2
  const maxQueuedBytes = 2048

  let totalInterruptionsInjected = 0
  let totalBlankLinesInserted = 0
  const diagnosticCounts = Object.create(null)

  const disconnectError = new Error("Synthetic transport interruption")
  const wallStart = performance.now()

  // Pre-generate all 100 streams' deterministic wire segments OUTSIDE protocol timing
  // so every stream can run truly concurrently via Promise.all without fixture bias.
  const genStart = performance.now()
  const preparedStreams = new Array(streamCount)
  for (let s = 0; s < streamCount; s++) {
    const rng = createRng((seed ^ Math.imul(s + 1, 2654435761)) >>> 0)
    const streamName = `stress-${String(s).padStart(3, "0")}`
    const cuts = new Array(interruptionsPerStream)
    for (let b = 0; b < interruptionsPerStream; b++) {
      cuts[b] = b * 100 + 1 + rng.int(98)
    }

    const segments = []
    const streamFaultLog = []
    let prevCut = 0
    for (let segIdx = 0; segIdx <= interruptionsPerStream; segIdx++) {
      const willInterrupt = segIdx < interruptionsPerStream
      const endSeq = willInterrupt ? cuts[segIdx] : framesPerStream
      const overlapCount = segIdx > 0 && prevCut > 0 ? 1 + rng.int(2) : 0
      const startSeq = Math.max(1, prevCut - overlapCount + 1)

      const parts = []
      if ((segIdx + 1) % 2 === 1) {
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
          attempt: segIdx + 1,
          afterSequence: endSeq,
          overlapCount,
          truncatedBytes: cutBytes,
        })
        totalInterruptionsInjected++
      }

      const wire = Buffer.concat(parts)
      const chunks = []
      for (let off = 0; off < wire.byteLength; ) {
        const step = 1 + rng.int(maxChunkBytes)
        const next = Math.min(wire.byteLength, off + step)
        chunks.push(wire.subarray(off, next))
        off = next
      }
      segments.push({ chunks, willInterrupt })
      prevCut = endSeq
    }
    preparedStreams[s] = { s, streamName, cuts, segments, streamFaultLog }
  }
  const fixtureGenMs = performance.now() - genStart

  const protoStart = performance.now()
  const streamResults = await Promise.all(
    preparedStreams.map(async ({ s, streamName, cuts, segments, streamFaultLog }) => {
      const recorder = createWireRecorder(3)
      const streamOpts = {
        maxBytes,
        maxPendingBytes,
        maxQueuedFrames,
        maxQueuedBytes,
        maxReconnects: interruptionsPerStream + 2,
        ...(hasEnhancedApi ? { backpressure: "wait" } : {}),
      }

      let attempt = 0
      let expectedSeq = 1
      let durableCursor = { stream: streamName, afterSequence: 0 }
      let streamTransportWaitMs = 0
      let streamDelayedAckMs = 0
      let streamPeakBufferedBytes = 0
      let delivered = 0
      let missing = 0
      let duplicate = 0
      const lastCutSeq = cuts[cuts.length - 1]
      const exerciseBackpressureTail = hasEnhancedApi && s < 5

      const stream = readResumableFrames(
        async function* connect(cursor) {
          const tConn = performance.now()
          const seg = segments[attempt]
          attempt++
          const rec = recorder.beginAttempt(attempt, cursor)
          streamTransportWaitMs += performance.now() - tConn

          const chunks = seg.chunks
          for (let i = 0; i < chunks.length; i++) {
            recorder.recordChunk(rec, chunks[i])
            yield chunks[i]
          }
          if (seg.willInterrupt) {
            recorder.markDisconnect(rec, disconnectError.message)
            throw disconnectError
          }
        },
        {
          cursor: durableCursor,
          parse: String,
          ...streamOpts,
          backoffMs: 0,
          ...(hasEnhancedApi
            ? {
                onDiagnostic: (event) => {
                  diagnosticCounts[event.type] = (diagnosticCounts[event.type] ?? 0) + 1
                },
              }
            : {}),
        },
      )

      let pendingAckChain = Promise.resolve()
      let hasPendingDelayedAcks = false

      try {
        for await (const { frame, ack } of stream) {
          if (frame.sequence < expectedSeq) {
            duplicate++
            throw new Error(`Duplicate delivery on ${streamName}: got ${frame.sequence}, expected ${expectedSeq}`)
          }
          if (frame.sequence > expectedSeq) {
            missing += frame.sequence - expectedSeq
            throw new Error(`Missing frame(s) on ${streamName}: got ${frame.sequence}, expected ${expectedSeq}`)
          }
          const expectedData = makeScenarioAPayload(s, expectedSeq)
          if (frame.data !== expectedData) {
            throw new Error(`Payload mismatch on ${streamName}#${expectedSeq}`)
          }

          const seq = expectedSeq
          const inDelayedTail =
            exerciseBackpressureTail && seq > lastCutSeq && seq >= framesPerStream - 6 && seq < framesPerStream

          if (inDelayedTail) {
            hasPendingDelayedAcks = true
            pendingAckChain = pendingAckChain.then(async () => {
              const tWait = performance.now()
              await sleep(2)
              streamDelayedAckMs += performance.now() - tWait
              const nextCur = ack()
              if (nextCur.afterSequence !== seq || nextCur.cursor !== seq * 3) {
                throw new Error(`Delayed ack cursor mismatch on ${streamName}#${seq}`)
              }
              durableCursor = nextCur
            })
          } else {
            if (hasPendingDelayedAcks) {
              await pendingAckChain
              hasPendingDelayedAcks = false
            }
            durableCursor = ack()
            if (durableCursor.afterSequence !== seq || durableCursor.cursor !== seq * 3) {
              throw new Error(`Ack cursor mismatch on ${streamName}#${seq}`)
            }
          }

          if ((seq & 31) === 0 || seq === framesPerStream) {
            const st = stream.stats()
            if (st.bufferedBytes > streamPeakBufferedBytes) streamPeakBufferedBytes = st.bufferedBytes
            if (st.bufferedBytes > maxBufferedBound) {
              throw new Error(`bufferedBytes exceeded bound: ${st.bufferedBytes} > ${maxBufferedBound}`)
            }
          }

          expectedSeq++
          delivered++
        }

        if (hasPendingDelayedAcks) {
          await pendingAckChain
        }

        if (expectedSeq - 1 !== framesPerStream) {
          missing += framesPerStream - (expectedSeq - 1)
          throw new Error(`Stream ${streamName} ended early at ${expectedSeq - 1} of ${framesPerStream}`)
        }
        const st = stream.stats()
        if (st.bufferedBytes !== 0 || st.queuedFrames !== 0 || st.queuedBytes !== 0) {
          throw new Error(`Non-zero teardown state on ${streamName}: ${JSON.stringify(st)}`)
        }
        if (st.peakQueuedFrames > maxQueuedFrames) {
          throw new Error(`peakQueuedFrames exceeded bound: ${st.peakQueuedFrames} > ${maxQueuedFrames}`)
        }
        if (st.peakQueuedBytes > maxQueuedBytes) {
          throw new Error(`peakQueuedBytes exceeded bound: ${st.peakQueuedBytes} > ${maxQueuedBytes}`)
        }
        return {
          delivered,
          missing,
          duplicate,
          duplicatesSuppressed: st.duplicatesSuppressed,
          reconnects: st.reconnects,
          backpressureWaits: st.backpressureWaits ?? 0,
          peakBufferedBytes: streamPeakBufferedBytes,
          peakQueuedFrames: st.peakQueuedFrames,
          peakQueuedBytes: st.peakQueuedBytes,
          transportWaitMs: streamTransportWaitMs,
          delayedAckMs: streamDelayedAckMs,
        }
      } catch (error) {
        const snap = recorder.snapshot()
        const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-${streamName}.json`)
        await writeMinimalRepro(reproOut, {
          scenario: "scenarioA_100k_100streams_1000interruptions",
          seed,
          stream: streamName,
          initialCursor: snap.initialCursor ?? durableCursor,
          streamOptions: streamOpts,
          failingSequenceRange: { start: Math.max(1, expectedSeq - 2), end: Math.min(framesPerStream, expectedSeq + 2) },
          faultSchedule: streamFaultLog.slice(-3),
          attempts: snap.attempts,
          expected: { sequence: expectedSeq, totalFrames: framesPerStream },
          actual: { error: error instanceof Error ? error.message : String(error), lastCursor: durableCursor },
        })
        throw error
      }
    }),
  )
  const protoElapsedMs = performance.now() - protoStart

  let totalDelivered = 0
  let missingFrames = 0
  let duplicateDeliveries = 0
  let totalDuplicatesSuppressed = 0
  let totalReconnects = 0
  let totalBackpressureWaits = 0
  let peakBufferedBytes = 0
  let peakQueuedFrames = 0
  let peakQueuedBytes = 0
  let transportWaitMs = 0
  let maxStreamDelayedAckMs = 0

  for (const r of streamResults) {
    totalDelivered += r.delivered
    missingFrames += r.missing
    duplicateDeliveries += r.duplicate
    totalDuplicatesSuppressed += r.duplicatesSuppressed
    totalReconnects += r.reconnects
    totalBackpressureWaits += r.backpressureWaits
    if (r.peakBufferedBytes > peakBufferedBytes) peakBufferedBytes = r.peakBufferedBytes
    if (r.peakQueuedFrames > peakQueuedFrames) peakQueuedFrames = r.peakQueuedFrames
    if (r.peakQueuedBytes > peakQueuedBytes) peakQueuedBytes = r.peakQueuedBytes
    transportWaitMs += r.transportWaitMs
    if (r.delayedAckMs > maxStreamDelayedAckMs) maxStreamDelayedAckMs = r.delayedAckMs
  }

  const totalWallMs = performance.now() - wallStart
  const isolatedProtocolCpuMs = Math.max(0.01, protoElapsedMs - maxStreamDelayedAckMs)

  assert.equal(totalDelivered, expectedTotalFrames)
  assert.equal(missingFrames, 0)
  assert.equal(duplicateDeliveries, 0)
  assert.equal(totalInterruptionsInjected, expectedInterruptions)
  assert.equal(totalReconnects, expectedInterruptions)
  assert.ok(totalDuplicatesSuppressed >= expectedInterruptions, "expected overlap duplicates suppressed")
  assert.ok(peakBufferedBytes <= maxBufferedBound)
  assert.ok(peakQueuedFrames <= maxQueuedFrames)
  assert.ok(peakQueuedBytes <= maxQueuedBytes)
  if (hasEnhancedApi) {
    assert.ok(totalBackpressureWaits > 0, "expected live backpressure:wait engagements in Scenario A")
  }

  return {
    passed: true,
    concurrent: true,
    streams: streamCount,
    framesPerStream,
    totalFramesDelivered: totalDelivered,
    missingFrames,
    duplicateDeliveries,
    interruptionsInjected: totalInterruptionsInjected,
    reconnectsObserved: totalReconnects,
    duplicatesSuppressed: totalDuplicatesSuppressed,
    blankLinesInserted: totalBlankLinesInserted,
    backpressureWaits: totalBackpressureWaits,
    bounds: {
      maxPendingBytes,
      maxBufferedBound,
      peakBufferedBytes,
      maxQueuedFrames,
      peakQueuedFrames,
      maxQueuedBytes,
      peakQueuedBytes,
    },
    timing: {
      totalWallMs: +totalWallMs.toFixed(2),
      fixtureGenMs: +fixtureGenMs.toFixed(2),
      transportWaitMs: +transportWaitMs.toFixed(2),
      delayedAckWaitMs: +maxStreamDelayedAckMs.toFixed(2),
      protocolCpuMs: +isolatedProtocolCpuMs.toFixed(2),
      protocolFramesPerSec: Math.round(totalDelivered / (isolatedProtocolCpuMs / 1000)),
    },
    diagnosticCounts,
  }
}

/**
 * Scenario B:
 * - B1: Real 100 ms slow consumer persistence (setTimeout(100)), durable-ack-only cursor,
 *       networkWaitMs isolated via `createMemoryTransport({ networkDelayMs })`, maxPendingBytes,
 *       overlap duplicate suppression, and clean protocolCpuMs isolation.
 * - B1b (`bpStream`): Dedicated multi-chunk `backpressure: "wait"` pull-gating + bound-pressure test
 *       with its own isolated timing (never double-counted with B1's consumerWaitMs).
 * - B2: Mid-write user cancellation via AbortController without cursor corruption + clean resume.
 * - B3: Multi-stream independent cancellation (multiplexer with maxPendingBytes + maxQueuedBytesPerStream
 *       + duplicate suppression + concurrent resumable streams).
 */
export async function runScenarioB(seed, emitReproPath) {
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"
  const hasMemoryTransport = typeof chatStream.createMemoryTransport === "function"
  const slowWriteMs = 100
  const networkChunkDelayMs = 10

  // --- B1: Real 100 ms slow consumer persistence (5 frames, isolated networkWaitMs & consumerWaitMs) ---
  const b1StreamName = "slow-consumer-100ms"
  const b1FrameCount = 5
  const b1MaxBytes = 4096
  const b1MaxPendingBytes = 4096
  const b1MaxBufferedBound = b1MaxBytes + b1MaxPendingBytes
  const b1MaxQueuedFrames = 1
  const b1MaxQueuedBytes = 1024

  // Build fixtures & transport OUTSIDE B1 timing.
  const b1FrameObjects = Array.from({ length: b1FrameCount }, (_, i) => ({
    stream: b1StreamName,
    sequence: i + 1,
    cursor: (i + 1) * 10,
    data: `Slow durable payload ${i + 1} 🐢`,
  }))
  const b1Records = b1FrameObjects.map((f) => encode(f))
  const b1Recorder = createWireRecorder(4)
  const b1MemoryTransport = hasMemoryTransport
    ? chatStream.createMemoryTransport({
        frames: b1FrameObjects,
        seed,
        split: "fixed",
        chunkBytes: 128,
        blankLines: true,
        replayOverlap: 1,
        networkDelayMs: networkChunkDelayMs,
        faults: [{ stream: b1StreamName, sequence: 3, type: "disconnect", bytes: 14 }],
      })
    : null

  let b1FallbackNetworkWaitMs = 0
  let b1Connects = 0
  let durableCursor = { stream: b1StreamName, afterSequence: 0 }
  let b1PeakBufferedBytes = 0
  let b1ConsumerWaitMs = 0
  const b1Diagnostics = []

  const b1StreamOpts = {
    maxBytes: b1MaxBytes,
    maxPendingBytes: b1MaxPendingBytes,
    maxQueuedFrames: b1MaxQueuedFrames,
    maxQueuedBytes: b1MaxQueuedBytes,
    maxReconnects: 3,
    ...(hasEnhancedApi ? { backpressure: "wait" } : {}),
  }

  const b1Stream = readResumableFrames(
    async function* connect(cursor, signal) {
      b1Connects++
      const rec = b1Recorder.beginAttempt(b1Connects, cursor)
      if (b1MemoryTransport) {
        try {
          for await (const chunk of b1MemoryTransport.connect(cursor, signal)) {
            b1Recorder.recordChunk(rec, chunk)
            yield chunk
          }
        } catch (err) {
          b1Recorder.markDisconnect(rec, err instanceof Error ? err.message : String(err))
          throw err
        }
        return
      }
      const dropAfter = b1Connects === 1 ? 2 : b1FrameCount
      const overlapStart = b1Connects > 1 && cursor.afterSequence > 0 ? cursor.afterSequence - 1 : cursor.afterSequence
      for (let i = overlapStart; i < dropAfter; i++) {
        const netStart = performance.now()
        await sleep(networkChunkDelayMs, signal)
        b1FallbackNetworkWaitMs += performance.now() - netStart
        b1Recorder.recordChunk(rec, b1Records[i])
        yield b1Records[i]
      }
      if (dropAfter < b1FrameCount) {
        const partial = b1Records[dropAfter].subarray(0, 14)
        b1Recorder.recordChunk(rec, partial)
        const msg = "Transient transport drop during slow consumer"
        b1Recorder.markDisconnect(rec, msg)
        throw new Error(msg)
      }
    },
    {
      cursor: durableCursor,
      parse: String,
      ...b1StreamOpts,
      ...(hasEnhancedApi
        ? {
            highWaterMarkFrames: 1,
            onDiagnostic: (e) => b1Diagnostics.push(e),
          }
        : {}),
    },
  )

  const b1WallStart = performance.now()
  try {
    for await (const { frame, ack } of b1Stream) {
      const preStats = b1Stream.stats()
      if (preStats.bufferedBytes > b1PeakBufferedBytes) b1PeakBufferedBytes = preStats.bufferedBytes
      assert.ok(preStats.bufferedBytes <= b1MaxBufferedBound)
      // Cursor MUST NOT advance before durable async write completes.
      assert.equal(durableCursor.afterSequence, frame.sequence - 1)
      const cStart = performance.now()
      await sleep(slowWriteMs)
      b1ConsumerWaitMs += performance.now() - cStart
      assert.equal(durableCursor.afterSequence, frame.sequence - 1)
      durableCursor = ack()
      assert.equal(durableCursor.afterSequence, frame.sequence)
      assert.equal(durableCursor.cursor, frame.sequence * 10)
    }

    const b1Stats = b1Stream.stats()
    assert.equal(durableCursor.afterSequence, b1FrameCount)
    assert.equal(b1Stats.reconnects, 1)
    assert.ok(b1Stats.duplicatesSuppressed >= 1, "B1 must suppress overlap replay duplicate")
    assert.ok(b1Stats.peakQueuedFrames <= b1MaxQueuedFrames)
    assert.ok(b1Stats.peakQueuedBytes <= b1MaxQueuedBytes)
    assert.ok(b1PeakBufferedBytes <= b1MaxBufferedBound)
    assert.equal(b1Stats.bufferedBytes, 0)
    assert.equal(b1Stats.queuedFrames, 0)
    assert.equal(b1Stats.queuedBytes, 0)
  } catch (error) {
    const snap = b1Recorder.snapshot()
    const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-scenarioB1.json`)
    await writeMinimalRepro(reproOut, {
      scenario: "scenarioB1_100ms_slow_consumer",
      seed,
      stream: b1StreamName,
      initialCursor: snap.initialCursor ?? durableCursor,
      streamOptions: b1StreamOpts,
      failingSequenceRange: { start: 1, end: b1FrameCount },
      faultSchedule: [{ type: "disconnect", stream: b1StreamName, sequence: 3, bytes: 14 }],
      attempts: snap.attempts,
      expected: { framesCommitted: b1FrameCount, reconnects: 1 },
      actual: { error: error instanceof Error ? error.message : String(error), lastCursor: durableCursor },
    })
    throw error
  }
  const b1WallMs = performance.now() - b1WallStart
  const b1NetworkWaitMs = b1MemoryTransport ? b1MemoryTransport.stats().networkWaitMs : b1FallbackNetworkWaitMs
  const b1ProtocolCpuMs = Math.max(0, b1WallMs - b1ConsumerWaitMs - b1NetworkWaitMs)
  const b1Stats = b1Stream.stats()

  // --- B1b: Dedicated multi-chunk `backpressure: "wait"` pull-gating & bound-pressure verification ---
  let backpressureWaitResult = {
    supported: hasEnhancedApi,
    waits: 0,
    waitMs: 0,
    peakQueuedFrames: 0,
    peakQueuedBytes: 0,
    peakBufferedBytes: 0,
    duplicatesSuppressed: 0,
    upstreamPullGated: false,
  }
  if (hasEnhancedApi) {
    const bpStreamName = "bp-wait-multichunk"
    const bpFrameCount = 12
    const bpMaxBytes = 4096
    const bpMaxPendingBytes = 2048
    const bpMaxBufferedBound = bpMaxBytes + bpMaxPendingBytes
    const bpMaxQueuedFrames = 2
    const bpMaxQueuedBytes = 512
    const bpWriteDelayMs = 25

    // Build multi-chunk wire with 1 duplicate frame OUTSIDE timing.
    const bpParts = []
    for (let seq = 1; seq <= bpFrameCount; seq++) {
      const rec = encode({ stream: bpStreamName, sequence: seq, cursor: seq * 2, data: `BP multi-chunk frame ${seq} 🌊` })
      bpParts.push(rec)
      if (seq === 4) bpParts.push(rec) // intentional duplicate
    }
    const bpWire = Buffer.concat(bpParts)
    const bpChunks = []
    for (let off = 0; off < bpWire.byteLength; off += 37) {
      bpChunks.push(bpWire.subarray(off, Math.min(bpWire.byteLength, off + 37)))
    }

    const bpRecorder = createWireRecorder(2)
    const bpRec = bpRecorder.beginAttempt(1, { stream: bpStreamName, afterSequence: 0 })
    let chunksPulled = 0
    const bpDiag = []
    let bpPeakBufferedBytes = 0

    const bpStreamOpts = {
      maxBytes: bpMaxBytes,
      maxPendingBytes: bpMaxPendingBytes,
      maxQueuedFrames: bpMaxQueuedFrames,
      maxQueuedBytes: bpMaxQueuedBytes,
      backpressure: "wait",
    }

    const bpStream = readFrames(
      (async function* () {
        for (let i = 0; i < bpChunks.length; i++) {
          chunksPulled++
          bpRecorder.recordChunk(bpRec, bpChunks[i])
          yield bpChunks[i]
        }
      })(),
      {
        cursor: { stream: bpStreamName, afterSequence: 0 },
        parse: String,
        ...bpStreamOpts,
        highWaterMarkFrames: 1,
        highWaterMarkBytes: 128,
        onDiagnostic: (e) => bpDiag.push(e),
      },
    )

    const bpWallStart = performance.now()
    let bpAckWaitMs = 0
    let chunksPulledWhileBlocked = bpChunks.length
    let upstreamPullGated = false

    try {
      // Pull frames 1 and 2 without acking yet so queue reaches maxQueuedFrames=2.
      const step1 = await bpStream.next()
      const step2 = await bpStream.next()
      assert.equal(step1.done, false)
      assert.equal(step2.done, false)
      assert.equal(step1.value.frame.sequence, 1)
      assert.equal(step2.value.frame.sequence, 2)

      // Schedule delayed FIFO acks for frames 1 & 2, then immediately pull frame 3 -> triggers `backpressure: "wait"`.
      const ack1Promise = (async () => {
        const t = performance.now()
        await sleep(bpWriteDelayMs)
        bpAckWaitMs += performance.now() - t
        step1.value.ack()
      })()
      const ack2Promise = ack1Promise.then(async () => {
        const t = performance.now()
        await sleep(bpWriteDelayMs)
        bpAckWaitMs += performance.now() - t
        step2.value.ack()
      })

      let step3Resolved = false
      const step3Promise = bpStream.next().then((res) => {
        step3Resolved = true
        return res
      })
      // While blocked waiting for frame 1's ack, upstream chunk pulls MUST stay paused (< totalChunks).
      await sleep(8)
      assert.equal(step3Resolved, false, "pull 3 must wait while queue is full")
      chunksPulledWhileBlocked = chunksPulled
      upstreamPullGated = chunksPulledWhileBlocked < bpChunks.length
      assert.ok(
        upstreamPullGated,
        `expected upstream pull-gating while backpressured (${chunksPulledWhileBlocked} < ${bpChunks.length})`,
      )

      let current = await step3Promise
      let pendingQueue = ack2Promise
      let deliveredBp = 2

      while (!current.done) {
        const { frame, ack } = current.value
        deliveredBp++
        assert.equal(frame.sequence, deliveredBp)
        const st = bpStream.stats()
        if (st.bufferedBytes > bpPeakBufferedBytes) bpPeakBufferedBytes = st.bufferedBytes
        assert.ok(st.bufferedBytes <= bpMaxBufferedBound)
        assert.ok(st.queuedFrames <= bpMaxQueuedFrames)
        assert.ok(st.queuedBytes <= bpMaxQueuedBytes)

        if (deliveredBp < bpFrameCount) {
          // Keep pipelining delayed acks so `backpressure: "wait"` engages multiple times.
          pendingQueue = pendingQueue.then(async () => {
            const t = performance.now()
            await sleep(6)
            bpAckWaitMs += performance.now() - t
            ack()
          })
          current = await bpStream.next()
        } else {
          // Drain all prior acks before acking final frame and pulling EOF.
          await pendingQueue
          ack()
          current = await bpStream.next()
        }
      }

      const bpStats = bpStream.stats()
      assert.equal(deliveredBp, bpFrameCount)
      assert.equal(bpStats.framesDelivered, bpFrameCount)
      assert.equal(bpStats.duplicatesSuppressed, 1)
      assert.ok(bpStats.backpressureWaits >= 2, `expected >= 2 backpressure waits, got ${bpStats.backpressureWaits}`)
      assert.ok(bpStats.backpressureWaitMs > 0)
      assert.equal(bpStats.peakQueuedFrames, bpMaxQueuedFrames)
      assert.ok(bpStats.peakQueuedBytes <= bpMaxQueuedBytes)
      assert.ok(bpPeakBufferedBytes <= bpMaxBufferedBound)
      assert.equal(bpStats.bufferedBytes, 0)
      assert.equal(bpStats.queuedFrames, 0)
      assert.equal(bpStats.queuedBytes, 0)
      assert.ok(bpDiag.some((e) => e.type === "backpressure_enter"))
      assert.ok(bpDiag.some((e) => e.type === "backpressure_exit"))
      assert.ok(bpDiag.some((e) => e.type === "high_water_mark"))
      assert.ok(!JSON.stringify(bpDiag).includes("BP multi-chunk frame"), "diagnostics must be payload-free")

      const bpWallMs = performance.now() - bpWallStart
      backpressureWaitResult = {
        supported: true,
        chunksTotal: bpChunks.length,
        chunksPulledWhileBlocked,
        upstreamPullGated,
        waits: bpStats.backpressureWaits,
        waitMs: +bpStats.backpressureWaitMs.toFixed(2),
        peakQueuedFrames: bpStats.peakQueuedFrames,
        peakQueuedBytes: bpStats.peakQueuedBytes,
        peakBufferedBytes: bpPeakBufferedBytes,
        duplicatesSuppressed: bpStats.duplicatesSuppressed,
        wallMs: +bpWallMs.toFixed(2),
        ackWaitMs: +bpAckWaitMs.toFixed(2),
      }
    } catch (error) {
      const snap = bpRecorder.snapshot()
      const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-scenarioB-bp.json`)
      await writeMinimalRepro(reproOut, {
        scenario: "scenarioB_backpressure_wait_multichunk",
        seed,
        stream: bpStreamName,
        initialCursor: snap.initialCursor ?? { stream: bpStreamName, afterSequence: 0 },
        streamOptions: bpStreamOpts,
        failingSequenceRange: { start: 1, end: bpFrameCount },
        faultSchedule: [{ type: "duplicate", stream: bpStreamName, sequence: 4 }],
        attempts: snap.attempts,
        expected: { framesDelivered: bpFrameCount, duplicatesSuppressed: 1, upstreamPullGated: true },
        actual: { error: error instanceof Error ? error.message : String(error) },
      })
      throw error
    }
  }

  // --- B2: Mid-write user cancellation without cursor corruption ---
  const b2StreamName = "mid-write-cancel"
  const b2Records = Array.from({ length: 6 }, (_, i) =>
    encode({ stream: b2StreamName, sequence: i + 1, cursor: (i + 1) * 7, data: `Cancel-safe ${i + 1}` }),
  )
  let b2DurableCursor = { stream: b2StreamName, afterSequence: 0 }
  const cancelController = new AbortController()
  const cancelReason = new Error("User aborted during slow durable write")
  let danglingAck = null
  const b2Recorder = createWireRecorder(2)

  const b2Stream = readResumableFrames(
    async function* connect(cursor, signal) {
      const rec = b2Recorder.beginAttempt(1, cursor)
      for (let i = cursor.afterSequence; i < b2Records.length; i++) {
        signal?.throwIfAborted()
        b2Recorder.recordChunk(rec, b2Records[i])
        yield b2Records[i]
      }
    },
    {
      cursor: b2DurableCursor,
      parse: String,
      maxBytes: 4096,
      maxPendingBytes: 4096,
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

  try {
    assert.equal(b2Caught, cancelReason)
    assert.equal(b2DurableCursor.afterSequence, 2, "cursor must stay at 2 after mid-write abort")
    assert.equal(b2DurableCursor.cursor, 14)
    assert.equal(b2Stream.stats().reconnects, 0, "abort must not trigger reconnect")
    assert.equal(b2Stream.stats().bufferedBytes, 0)
    assert.equal(b2Stream.stats().queuedFrames, 0)
    assert.equal(b2Stream.stats().queuedBytes, 0)
    // Calling ack() on the aborted frame must fail closed and never advance cursor.
    assert.throws(() => danglingAck())
  } catch (error) {
    const snap = b2Recorder.snapshot()
    const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-scenarioB2.json`)
    await writeMinimalRepro(reproOut, {
      scenario: "scenarioB2_mid_write_cancel",
      seed,
      stream: b2StreamName,
      initialCursor: snap.initialCursor ?? { stream: b2StreamName, afterSequence: 0 },
      streamOptions: { maxBytes: 4096, maxPendingBytes: 4096, maxReconnects: 3 },
      failingSequenceRange: { start: 1, end: 6 },
      faultSchedule: [{ type: "abort_mid_write", afterSequence: 2 }],
      attempts: snap.attempts,
      expected: { abortedAtDurableSequence: 2 },
      actual: { error: error instanceof Error ? error.message : String(error), cursor: b2DurableCursor },
    })
    throw error
  }

  // Resume cleanly from durable cursor 2 (with overlap replay of seq 2) and finish frames 3..6.
  const b2DeliveredAfterResume = []
  const b2Resume = readResumableFrames(
    async function* connect(cursor) {
      const start = Math.max(0, cursor.afterSequence - 1)
      for (let i = start; i < b2Records.length; i++) yield b2Records[i]
    },
    { cursor: b2DurableCursor, parse: String, maxPendingBytes: 4096, maxReconnects: 1 },
  )
  for await (const { frame, ack } of b2Resume) {
    b2DeliveredAfterResume.push(frame.sequence)
    b2DurableCursor = ack()
  }
  const b2ResumeStats = b2Resume.stats()
  assert.deepEqual(b2DeliveredAfterResume, [3, 4, 5, 6])
  assert.equal(b2DurableCursor.afterSequence, 6)
  assert.equal(b2ResumeStats.duplicatesSuppressed, 1)
  assert.equal(b2ResumeStats.bufferedBytes, 0)
  assert.equal(b2ResumeStats.queuedFrames, 0)
  assert.equal(b2ResumeStats.queuedBytes, 0)

  // --- B3: Multi-stream independent cancellation (multiplexer + concurrent resumable streams) ---
  const muxStreams = 6
  const muxPerStream = 40
  const muxMaxBytes = 4096
  const muxMaxPendingBytes = 4096
  const muxMaxBufferedBound = muxMaxBytes + muxMaxPendingBytes
  const muxMaxQueuedBytesPerStream = 1024
  const interleaved = []
  for (let seq = 1; seq <= muxPerStream; seq++) {
    for (let s = 0; s < muxStreams; s++) {
      const rec = encode({
        stream: `mux-${s}`,
        sequence: seq,
        cursor: seq * 2,
        data: `mux-${s}#${seq} 🌧️`,
      })
      interleaved.push(rec)
      // Inject 1 duplicate per surviving sibling stream at seq 20 to verify duplicate suppression.
      if (seq === 20 && s !== 1 && s !== 3) {
        interleaved.push(rec)
      }
    }
  }
  const muxWire = Buffer.concat(interleaved)
  const muxReceived = new Map(Array.from({ length: muxStreams }, (_, s) => [`mux-${s}`, []]))
  const muxIsolatedErrors = []
  const muxDiagnostics = []
  let muxPeakBufferedBytes = 0

  const muxTest = createStreamMultiplexer({
    parse: String,
    maxStreams: muxStreams,
    maxBytes: muxMaxBytes,
    maxPendingBytes: muxMaxPendingBytes,
    maxQueuedFramesPerStream: 8,
    maxQueuedBytesPerStream: muxMaxQueuedBytesPerStream,
    allowDynamicStreams: false,
    onStreamError: (stream, err) => {
      muxIsolatedErrors.push({ stream, message: err.message })
    },
    ...(hasEnhancedApi ? { onDiagnostic: (e) => muxDiagnostics.push(e) } : {}),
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
    const curBuf = muxTest.stats().bufferedBytes
    if (curBuf > muxPeakBufferedBytes) muxPeakBufferedBytes = curBuf
    assert.ok(curBuf <= muxMaxBufferedBound)
  }
  muxTest.finish(onMuxFrame)

  assert.ok(cancelledUnackedDelivery !== null)
  assert.throws(() => cancelledUnackedDelivery.ack(), "cancelled stream ack must fail closed")

  const muxStats = muxTest.stats()
  assert.ok(muxPeakBufferedBytes <= muxMaxBufferedBound)
  assert.equal(muxStats.bufferedBytes, 0)
  assert.equal(muxStats.duplicatesSuppressed, 4, "expected 4 duplicate sibling frames suppressed")
  if (muxStats.queuedBytes !== undefined) {
    assert.equal(muxStats.queuedBytes, 0)
    assert.ok(muxStats.peakQueuedBytes <= muxMaxQueuedBytesPerStream * muxStreams)
  }
  if (hasNativeMuxCancel) {
    assert.equal(muxTest.isCancelled("mux-1"), true)
    assert.equal(muxTest.isCancelled("mux-3"), true)
    assert.equal(muxTest.isCancelled("mux-0"), false)
    assert.equal(muxIsolatedErrors.length, 0, "native cancel drops in-flight frames silently without errors")
    assert.equal(muxStats.cancelledFramesDropped, (muxPerStream - 12) * 2)
  } else {
    assert.equal(muxIsolatedErrors.length, (muxPerStream - 12) * 2)
  }

  for (const sibling of ["mux-0", "mux-2", "mux-4", "mux-5"]) {
    const seqs = muxReceived.get(sibling)
    assert.equal(seqs.length, muxPerStream, `${sibling} delivered all frames`)
    for (let i = 0; i < muxPerStream; i++) assert.equal(seqs[i], i + 1)
    assert.equal(muxTest.cursor(sibling)?.afterSequence, muxPerStream)
    const slotStats = muxTest.stats(sibling)
    assert.equal(slotStats?.queuedFrames, 0)
    assert.equal(slotStats?.queuedBytes, 0)
    assert.ok((slotStats?.peakQueuedBytes ?? 0) <= muxMaxQueuedBytesPerStream)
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
        {
          cursor: { stream: name, afterSequence: 0 },
          parse: String,
          maxPendingBytes: 4096,
          signal: ctrl.signal,
        },
      )
      for await (const { frame, ack } of rs) {
        if ((idx === 1 || idx === 2) && frame.sequence === 5) {
          ctrl.abort(new Error(`Cancelled ${name}`))
        }
        ack()
        delivered++
      }
      assert.equal(rs.stats().bufferedBytes, 0)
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
      memoryTransportUsed: hasMemoryTransport,
      reconnects: b1Stats.reconnects,
      duplicatesSuppressed: b1Stats.duplicatesSuppressed,
      peakQueuedFrames: b1Stats.peakQueuedFrames,
      peakQueuedBytes: b1Stats.peakQueuedBytes,
      peakBufferedBytes: b1PeakBufferedBytes,
      timing: {
        totalWallMs: +b1WallMs.toFixed(2),
        consumerWaitMs: +b1ConsumerWaitMs.toFixed(2),
        networkWaitMs: +b1NetworkWaitMs.toFixed(2),
        protocolCpuMs: +b1ProtocolCpuMs.toFixed(2),
      },
    },
    backpressureWaitMultiChunk: backpressureWaitResult,
    midWriteCancellation: {
      abortedAtDurableSequence: 2,
      resumedSequences: b2DeliveredAfterResume,
      resumeDuplicatesSuppressed: b2ResumeStats.duplicatesSuppressed,
      finalSequence: b2DurableCursor.afterSequence,
    },
    multiStreamIndependentCancellation: {
      nativeMuxCancelSupported: hasNativeMuxCancel,
      cancelledStreams: ["mux-1", "mux-3"],
      completedSiblingStreams: ["mux-0", "mux-2", "mux-4", "mux-5"],
      cancelledFramesDropped: hasNativeMuxCancel ? muxStats.cancelledFramesDropped : muxIsolatedErrors.length,
      duplicatesSuppressed: muxStats.duplicatesSuppressed,
      peakBufferedBytes: muxPeakBufferedBytes,
      peakQueuedBytes: muxStats.peakQueuedBytes ?? null,
      concurrentResumableSiblingsCompleted: [0, 3].every((i) => concurrentResults[i].status === "fulfilled"),
    },
  }
}

/**
 * Scenario C: Out-of-replay-window resync required via maxFrames, maxBytes, and createMemoryTransport:
 * - Verifies exact lower retention boundary (`earliest - 1` succeeds; `earliest - 2` throws ReplayWindowExpiredError)
 * - Exercises `replayOrThrow()`
 * - Verifies `stats().resyncRequired === 1`, `stats().bufferedBytes === 0`, and `onDiagnostic` `'resync_required'`
 * - Verifies post-resync continuation from fresh snapshot cursor with newly appended frames
 * - Verifies `byteStats.peakBytes <= maxBytes`
 */
export async function runScenarioC(seed, emitReproPath) {
  const hasNativeReplayError = typeof chatStream.ReplayWindowExpiredError === "function"
  const hasMemoryTransport = typeof chatStream.createMemoryTransport === "function"
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"

  try {
    // --- C1: Eviction by maxFrames + exact retention boundaries + replayOrThrow + post-resync continuation ---
    const frameBuf = createReplayBuffer({ stream: "resync-frames", maxFrames: 16 })
    for (let i = 1; i <= 50; i++) {
      frameBuf.append(`Frame ${i}`, i * 5)
    }
    const earliest = frameBuf.evictedBefore()
    assert.equal(earliest, 35)

    // Exact boundary PASS: afterSequence === earliest - 1 (34)
    const boundaryPassReplay = frameBuf.replayAfter({ stream: "resync-frames", afterSequence: earliest - 1 })
    assert.equal(boundaryPassReplay.gap, false)
    assert.equal(boundaryPassReplay.frames.length, 16)
    assert.equal(boundaryPassReplay.frames[0].sequence, earliest)
    assert.equal(boundaryPassReplay.frames[15].sequence, 50)

    if (typeof frameBuf.replayOrThrow === "function") {
      const orThrowOk = frameBuf.replayOrThrow({ stream: "resync-frames", afterSequence: earliest - 1 })
      assert.equal(orThrowOk.gap, false)
      assert.equal(orThrowOk.frames.length, 16)
    }

    const boundaryPassStream = readResumableFrames(
      async function* (cursor) {
        const r =
          typeof frameBuf.replayOrThrow === "function"
            ? frameBuf.replayOrThrow(cursor)
            : frameBuf.replayAfter(cursor)
        for (const b of r.encoded) yield b
      },
      {
        cursor: { stream: "resync-frames", afterSequence: earliest - 1, cursor: (earliest - 1) * 5 },
        parse: String,
        maxPendingBytes: 4096,
        maxReconnects: 2,
      },
    )
    const boundaryPassDelivered = []
    for await (const { frame, ack } of boundaryPassStream) {
      boundaryPassDelivered.push(frame.sequence)
      ack()
    }
    assert.equal(boundaryPassDelivered.length, 16)
    assert.equal(boundaryPassDelivered[0], 35)
    assert.equal(boundaryPassDelivered[15], 50)
    assert.equal(boundaryPassStream.stats().bufferedBytes, 0)
    assert.equal(boundaryPassStream.stats().duplicatesSuppressed, 0)

    // Exact boundary FAIL: afterSequence === earliest - 2 (33)
    const boundaryFailAfter = earliest - 2
    const frameReplay = frameBuf.replayAfter({ stream: "resync-frames", afterSequence: boundaryFailAfter })
    assert.equal(frameReplay.gap, true)
    assert.equal(frameReplay.earliestSequence, 35)
    assert.equal(frameReplay.latestSequence, 50)

    if (typeof frameBuf.replayOrThrow === "function") {
      assert.throws(
        () => frameBuf.replayOrThrow({ stream: "resync-frames", afterSequence: boundaryFailAfter }),
        (err) =>
          err instanceof chatStream.ReplayWindowExpiredError &&
          err.code === "REPLAY_WINDOW_EXPIRED" &&
          err.requestedAfterSequence === boundaryFailAfter &&
          err.earliestSequence === 35 &&
          err.latestSequence === 50,
      )
    }

    const frameDiag = []
    const frameStream = readResumableFrames(
      async function* (cursor) {
        if (typeof frameBuf.replayOrThrow === "function") {
          const r = frameBuf.replayOrThrow(cursor)
          for (const b of r.encoded) yield b
          return
        }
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
        cursor: { stream: "resync-frames", afterSequence: boundaryFailAfter },
        parse: String,
        maxPendingBytes: 4096,
        maxReconnects: 3,
        ...(hasEnhancedApi ? { onDiagnostic: (e) => frameDiag.push(e) } : {}),
      },
    )

    let frameErr = null
    try {
      for await (const { ack } of frameStream) ack()
      assert.fail("Expected resync-required error for earliest - 2")
    } catch (err) {
      frameErr = err
    }
    const frameClass = classifyError(frameErr)
    const frameStats = frameStream.stats()
    assert.equal(frameClass.kind, "resync_required")
    assert.equal(frameClass.resyncRequired, true)
    assert.equal(frameClass.recoverable, false)
    assert.equal(frameErr.code, "REPLAY_WINDOW_EXPIRED")
    assert.equal(frameStats.reconnects, 0, "resync_required must not retry")
    assert.equal(frameStats.bufferedBytes, 0)
    if (hasNativeReplayError) {
      assert.ok(frameErr instanceof chatStream.ReplayWindowExpiredError)
      assert.equal(frameStats.resyncRequired, 1)
      assert.ok(
        frameDiag.some((e) => e.type === "resync_required" && e.code === "REPLAY_WINDOW_EXPIRED"),
        "expected resync_required diagnostic event",
      )
    }
    if (typeof chatStream.isResyncRequiredError === "function") {
      assert.equal(chatStream.isResyncRequiredError(frameErr), true)
    }

    // Post-resync continuation from fresh authoritative snapshot + newly appended frames (51..55).
    const snapshotCursor = frameBuf.latestCursor()
    assert.equal(snapshotCursor.afterSequence, 50)
    for (let seq = 51; seq <= 55; seq++) {
      frameBuf.append(`Post-resync frame ${seq}`, seq * 5)
    }
    const postResyncStream = readResumableFrames(
      async function* (cursor) {
        const r =
          typeof frameBuf.replayOrThrow === "function"
            ? frameBuf.replayOrThrow(cursor)
            : frameBuf.replayAfter(cursor)
        for (const b of r.encoded) yield b
      },
      { cursor: snapshotCursor, parse: String, maxPendingBytes: 4096, maxReconnects: 1 },
    )
    const postResyncDelivered = []
    let postResyncCursor = snapshotCursor
    for await (const { frame, ack } of postResyncStream) {
      postResyncDelivered.push(frame.sequence)
      postResyncCursor = ack()
    }
    assert.deepEqual(postResyncDelivered, [51, 52, 53, 54, 55])
    assert.equal(postResyncCursor.afterSequence, 55)
    assert.equal(postResyncCursor.cursor, 275)
    assert.equal(postResyncStream.stats().bufferedBytes, 0)

    // --- C2: Eviction by maxBytes (peakBytes <= 512, exact boundaries, resyncRequired === 1) ---
    const byteBuf = createReplayBuffer({ stream: "resync-bytes", maxFrames: 1000, maxBytes: 512 })
    for (let i = 1; i <= 30; i++) {
      byteBuf.append(`Byte-capped payload #${i}: 0123456789abcdef`, i * 2)
    }
    const byteStats = byteBuf.stats()
    assert.ok(byteStats.bytes <= 512)
    assert.ok(byteStats.peakBytes <= 512, `byteBuf peakBytes exceeded cap: ${byteStats.peakBytes} > 512`)
    assert.ok(byteStats.totalEvicted > 0)
    const byteEarliest = byteBuf.evictedBefore()
    assert.ok(byteEarliest > 2)

    // Lower boundary PASS on byteBuf
    const byteOk =
      typeof byteBuf.replayOrThrow === "function"
        ? byteBuf.replayOrThrow(byteEarliest - 1)
        : byteBuf.replayAfter(byteEarliest - 1)
    assert.equal(byteOk.gap, false)
    assert.equal(byteOk.frames[0].sequence, byteEarliest)

    // Lower boundary FAIL on byteBuf
    const byteFailAfter = byteEarliest - 2
    const byteReplay = byteBuf.replayAfter({ stream: "resync-bytes", afterSequence: byteFailAfter })
    assert.equal(byteReplay.gap, true)

    const byteDiag = []
    const byteStream = readResumableFrames(
      async function* (cursor) {
        if (typeof byteBuf.replayOrThrow === "function") {
          const r = byteBuf.replayOrThrow(cursor)
          for (const b of r.encoded) yield b
          return
        }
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
        cursor: { stream: "resync-bytes", afterSequence: byteFailAfter },
        parse: String,
        maxPendingBytes: 4096,
        maxReconnects: 2,
        ...(hasEnhancedApi ? { onDiagnostic: (e) => byteDiag.push(e) } : {}),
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
    const byteStreamStats = byteStream.stats()
    assert.equal(byteClass.kind, "resync_required")
    assert.equal(byteErr.code, "REPLAY_WINDOW_EXPIRED")
    assert.equal(byteStreamStats.reconnects, 0)
    assert.equal(byteStreamStats.bufferedBytes, 0)
    if (hasEnhancedApi) {
      assert.equal(byteStreamStats.resyncRequired, 1)
      assert.ok(byteDiag.some((e) => e.type === "resync_required" && e.code === "REPLAY_WINDOW_EXPIRED"))
    }

    // --- C3: Direct `createMemoryTransport` exact retention boundaries ---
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
        replayWindowFrames: 8, // retains 17..24 (earliest = 17)
      })

      // Exact lower boundary PASS: afterSequence === 16 (earliest - 1)
      const mtOkStream = readResumableFrames(transport.connect, {
        cursor: { stream: "mt-expired", afterSequence: 16, cursor: 48 },
        parse: String,
        maxPendingBytes: 4096,
        maxReconnects: 2,
      })
      const mtOkSeqs = []
      for await (const { frame, ack } of mtOkStream) {
        mtOkSeqs.push(frame.sequence)
        ack()
      }
      assert.deepEqual(mtOkSeqs, [17, 18, 19, 20, 21, 22, 23, 24])
      assert.equal(mtOkStream.stats().bufferedBytes, 0)

      // Exact lower boundary FAIL: afterSequence === 15 (earliest - 2)
      const mtDiag = []
      const mtStream = readResumableFrames(transport.connect, {
        cursor: { stream: "mt-expired", afterSequence: 15 },
        parse: String,
        maxPendingBytes: 4096,
        maxReconnects: 2,
        ...(hasEnhancedApi ? { onDiagnostic: (e) => mtDiag.push(e) } : {}),
      })
      let mtErr = null
      try {
        for await (const { ack } of mtStream) ack()
        assert.fail("Expected createMemoryTransport ReplayWindowExpiredError")
      } catch (err) {
        mtErr = err
      }
      assert.equal(classifyError(mtErr).kind, "resync_required")
      assert.equal(mtErr.code, "REPLAY_WINDOW_EXPIRED")
      assert.equal(mtStream.stats().reconnects, 0)
      assert.equal(mtStream.stats().bufferedBytes, 0)
      if (hasEnhancedApi) {
        assert.equal(mtStream.stats().resyncRequired, 1)
        assert.ok(mtDiag.some((e) => e.type === "resync_required" && e.code === "REPLAY_WINDOW_EXPIRED"))
      }
      memoryTransportVerified = true
    }

    return {
      passed: true,
      nativeReplayWindowExpiredError: hasNativeReplayError,
      replayOrThrowVerified: typeof frameBuf.replayOrThrow === "function",
      memoryTransportVerified,
      maxFramesEviction: {
        earliestSequence: frameReplay.earliestSequence,
        latestSequence: frameReplay.latestSequence,
        boundaryPassAfterSequence: earliest - 1,
        boundaryFailAfterSequence: boundaryFailAfter,
        classification: frameClass,
        resyncRequiredCount: frameStats.resyncRequired ?? 1,
        reconnectsAttempted: frameStats.reconnects,
        postResyncDelivered,
      },
      maxBytesEviction: {
        maxBytes: 512,
        retainedBytes: byteStats.bytes,
        peakBytes: byteStats.peakBytes,
        totalEvicted: byteStats.totalEvicted,
        earliestSequence: byteReplay.earliestSequence,
        latestSequence: byteReplay.latestSequence,
        boundaryPassAfterSequence: byteEarliest - 1,
        boundaryFailAfterSequence: byteFailAfter,
        classification: byteClass,
        resyncRequiredCount: byteStreamStats.resyncRequired ?? 1,
        reconnectsAttempted: byteStreamStats.reconnects,
      },
    }
  } catch (error) {
    const reproOut = emitReproPath ?? join(tmpdir(), `orcs-failure-repro-${seed}-scenarioC.json`)
    await writeMinimalRepro(reproOut, {
      scenario: "scenarioC_out_of_replay_window_resync",
      seed,
      stream: "resync-frames",
      initialCursor: { stream: "resync-frames", afterSequence: 33 },
      streamOptions: { maxPendingBytes: 4096, maxReconnects: 3 },
      failingSequenceRange: { start: 33, end: 50 },
      faultSchedule: [{ type: "replay_window_expired", earliestSequence: 35, latestSequence: 50 }],
      attempts: [],
      expected: { classification: "resync_required", code: "REPLAY_WINDOW_EXPIRED" },
      actual: { error: error instanceof Error ? error.message : String(error) },
    })
    throw error
  }
}

/**
 * Self-test for `writeMinimalRepro` + `replayMinimalRepro`:
 * 1) Multi-attempt raw-byte fixture (blank lines + UTF-8 splits + mid-frame cut + disconnect +
 *    reconnect with overlap replay + raw invalid UTF-8 bytes) replayed via `readResumableFrames`.
 * 2) Single-attempt raw-byte sequence-gap fixture replayed via `readFrames`.
 */
export async function runReproSelfTest(seed, emitReproPath) {
  const tempDir = await mkdtemp(join(tmpdir(), "orcs-repro-selftest-"))
  const multiReproPath = emitReproPath ? resolve(emitReproPath) : join(tempDir, "minimal-repro-multi.json")
  const singleReproPath = join(tempDir, "minimal-repro-single.json")

  try {
    // 1. Multi-connection raw-wire repro (reconnect + overlap dedup + mid-frame UTF-8 cut + invalid UTF-8)
    const r1 = encode({ stream: "repro-multi", sequence: 1, cursor: 3, data: "msg-1 🌍" })
    const r2 = encode({ stream: "repro-multi", sequence: 2, cursor: 6, data: "msg-2 雨" })
    const r3 = encode({ stream: "repro-multi", sequence: 3, cursor: 9, data: "msg-3 🚀" })
    const attempt1Wire = Buffer.concat([
      Buffer.from("\n  \n"),
      r1,
      r2,
      r3.subarray(0, Math.floor(r3.byteLength * 0.6)), // mid-frame cut
    ])
    const attempt2Wire = Buffer.concat([
      r2, // overlap replay of committed seq 2
      Buffer.from([0xff, 0xfe, 0x0a]), // raw invalid UTF-8 bytes
    ])

    const recorder = createWireRecorder(3)
    const a1 = recorder.beginAttempt(1, { stream: "repro-multi", afterSequence: 0 })
    for (let off = 0; off < attempt1Wire.byteLength; off += 17) {
      recorder.recordChunk(a1, attempt1Wire.subarray(off, Math.min(attempt1Wire.byteLength, off + 17)))
    }
    recorder.markDisconnect(a1, "Synthetic mid-frame disconnect in repro fixture")

    const a2 = recorder.beginAttempt(2, { stream: "repro-multi", afterSequence: 2, cursor: 6 })
    recorder.recordChunk(a2, attempt2Wire.subarray(0, 19))
    recorder.recordChunk(a2, attempt2Wire.subarray(19))

    const snap = recorder.snapshot()
    await writeMinimalRepro(multiReproPath, {
      scenario: "minimal_repro_selftest_reconnect_invalid_utf8",
      seed,
      stream: "repro-multi",
      initialCursor: snap.initialCursor,
      streamOptions: {
        maxBytes: 4096,
        maxPendingBytes: 4096,
        maxQueuedFrames: 2,
        maxQueuedBytes: 2048,
        backpressure: "wait",
        maxReconnects: 3,
      },
      failingSequenceRange: { start: 1, end: 3 },
      faultSchedule: [
        { type: "mid_frame_disconnect", attempt: 1, afterSequence: 2 },
        { type: "overlap_replay_and_invalid_utf8", attempt: 2, afterSequence: 2 },
      ],
      attempts: snap.attempts,
      expected: {
        deliveredSequences: [1, 2],
        finalCursor: { stream: "repro-multi", afterSequence: 2, cursor: 6 },
        reconnects: 1,
        duplicatesSuppressed: 1,
        errorName: "ChatProtocolError",
      },
      actual: {
        errorName: "ChatProtocolError",
        message: "The chat stream returned invalid UTF-8.",
      },
    })

    const replayedMulti = await replayMinimalRepro(multiReproPath)
    assert.equal(replayedMulti.driver, "readResumableFrames")
    assert.deepEqual(replayedMulti.deliveredSequences, [1, 2])
    assert.deepEqual(replayedMulti.finalCursor, { stream: "repro-multi", afterSequence: 2, cursor: 6 })
    assert.equal(replayedMulti.reconnects, 1)
    assert.equal(replayedMulti.duplicatesSuppressed, 1)
    assert.equal(replayedMulti.bufferedBytes, 0)
    assert.ok(replayedMulti.error !== null)
    assert.equal(replayedMulti.error.name, "ChatProtocolError")
    assert.equal(replayedMulti.error.isProtocolError, true)
    if (typeof chatStream.classifyStreamError === "function") {
      assert.equal(replayedMulti.error.code, "INVALID_UTF8")
    }

    // 2. Single-connection fallback via `readFrames` (sequence gap 1 -> 2 -> 4)
    const gapWire = Buffer.concat([
      encode({ stream: "repro-gap", sequence: 1, cursor: 3, data: "g1" }),
      encode({ stream: "repro-gap", sequence: 2, cursor: 6, data: "g2" }),
      encode({ stream: "repro-gap", sequence: 4, cursor: 12, data: "g4" }),
    ])
    await writeMinimalRepro(singleReproPath, {
      scenario: "minimal_repro_selftest_single_connection_gap",
      seed,
      stream: "repro-gap",
      initialCursor: { stream: "repro-gap", afterSequence: 0 },
      streamOptions: { maxBytes: 4096, maxPendingBytes: 4096, maxQueuedFrames: 2 },
      failingSequenceRange: { start: 1, end: 4 },
      faultSchedule: [{ type: "sequence_gap", afterSequence: 2, emittedSequence: 4 }],
      attempts: [{ attempt: 1, chunks: [gapWire.subarray(0, 23), gapWire.subarray(23)], disconnected: false }],
      expected: { deliveredSequences: [1, 2], errorName: "IncompleteChatStreamError" },
      actual: { errorName: "IncompleteChatStreamError" },
    })

    const replayedSingle = await replayMinimalRepro(singleReproPath)
    assert.equal(replayedSingle.driver, "readFrames")
    assert.deepEqual(replayedSingle.deliveredSequences, [1, 2])
    assert.deepEqual(replayedSingle.finalCursor, { stream: "repro-gap", afterSequence: 2, cursor: 6 })
    assert.equal(replayedSingle.bufferedBytes, 0)
    assert.equal(replayedSingle.error?.name, "IncompleteChatStreamError")
    assert.equal(replayedSingle.error?.isIncompleteStreamError, true)

    return {
      passed: true,
      emittedPath: emitReproPath ? multiReproPath : null,
      multiAttemptReplay: {
        driver: replayedMulti.driver,
        reconnects: replayedMulti.reconnects,
        duplicatesSuppressed: replayedMulti.duplicatesSuppressed,
        deliveredBeforeError: replayedMulti.deliveredSequences,
        reproducedError: replayedMulti.error.name,
        reproducedCode: replayedMulti.error.code ?? null,
      },
      singleAttemptReplay: {
        driver: replayedSingle.driver,
        deliveredBeforeError: replayedSingle.deliveredSequences,
        reproducedError: replayedSingle.error.name,
        reproducedCode: replayedSingle.error.code ?? null,
      },
    }
  } finally {
    await rm(tempDir, { recursive: true, force: true })
  }
}

const MIB = 1024 * 1024

function percentile(sorted, p) {
  if (sorted.length === 0) return 0
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[idx]
}

function summarizeLatency(samples) {
  const sorted = [...samples].sort((a, b) => a - b)
  const n = sorted.length
  const mean = sorted.reduce((a, b) => a + b, 0) / n
  const out = {
    n,
    minMs: +sorted[0].toFixed(3),
    meanMs: +mean.toFixed(3),
    p50Ms: +percentile(sorted, 50).toFixed(3),
  }
  if (n >= 20) out.p95Ms = +percentile(sorted, 95).toFixed(3)
  if (n >= 100) out.p99Ms = +percentile(sorted, 99).toFixed(3)
  out.maxMs = +sorted[n - 1].toFixed(3)
  return out
}

function getMaxRssMiB() {
  // Node reports kilobytes on every platform, macOS included.
  return +(process.resourceUsage().maxRSS / 1024).toFixed(2)
}

function maybeGc() {
  if (typeof globalThis.gc === "function") {
    globalThis.gc()
    globalThis.gc()
  }
}

/**
 * Scenario D (`--challenge`): 1,000,000-frame full stress load with slow consumers,
 * oversized frame rejections, dual frame-count (1024) + byte-size replay caps,
 * expired cursor resync checks, and bounded heap/RSS.
 */
export async function runScenario1M(seed = DEFAULT_SEED, mod = chatStream) {
  maybeGc()
  const heapStartMiB = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
  const rssStartMiB = +(process.memoryUsage().rss / MIB).toFixed(2)
  let peakHeapMiB = heapStartMiB

  const totalFrames = 1_000_000
  const batchSize = 4000
  const replayMaxFrames = 1024
  const replayMaxBytes = 128 * 1024
  const byteCapBytes = 4096
  const maxFrameBytes = 4096
  const maxPendingBytes = 64 * 1024
  const streamName = "stress-1m"
  const rng = createRng(seed)

  const replayBuf = mod.createReplayBuffer({ stream: streamName, maxFrames: replayMaxFrames, maxBytes: replayMaxBytes })
  const byteCapReplay = mod.createReplayBuffer({ stream: "byte-cap-1m", maxFrames: 1024, maxBytes: byteCapBytes })

  let cursor = { stream: streamName, afterSequence: 0 }
  let delivered = 0
  let reconnects = 0
  let duplicatesSuppressed = 0
  let oversizedRejectedReplay = 0
  let oversizedRejectedDecoder = 0
  let expiredCursorChecks = 0

  const t0 = performance.now()

  for (let startSeq = 1; startSeq <= totalFrames; startSeq += batchSize) {
    const endSeq = Math.min(totalFrames, startSeq + batchSize - 1)
    const isReconnectBoundary = startSeq > 1 && (startSeq - 1) % 20_000 === 0
    const wireStart = isReconnectBoundary ? Math.max(1, startSeq - 2) : startSeq

    const batch = new Array(endSeq - wireStart + 1)
    for (let seq = wireStart; seq <= endSeq; seq++) {
      batch[seq - wireStart] = { stream: streamName, sequence: seq, cursor: seq * 2, data: `f${seq}-雨🌍` }
    }
    let wire = mod.encodeBatch(batch)
    const willReconnectAfter = endSeq < totalFrames && endSeq % 20_000 === 0
    if (willReconnectAfter) {
      const partial = mod.encode({
        stream: streamName,
        sequence: endSeq + 1,
        cursor: (endSeq + 1) * 2,
        data: `f${endSeq + 1}-雨🌍`,
      })
      wire = Buffer.concat([wire, partial.subarray(0, 1 + rng.int(partial.byteLength - 2))])
    }

    const r = mod.reader(cursor, String, maxFrameBytes)
    const accept = (f) => {
      assert.equal(f.sequence, ++delivered)
    }
    for (let off = 0; off < wire.byteLength; ) {
      const step = 1024 + rng.int(8192)
      const next = Math.min(wire.byteLength, off + step)
      r.push(wire.subarray(off, next), accept)
      off = next
    }
    if (endSeq === totalFrames) r.finish(accept)
    else if (willReconnectAfter) reconnects++
    duplicatesSuppressed += r.stats().duplicatesSuppressed
    cursor = r.cursor()

    if (startSeq === 1 || endSeq % 100_000 === 0) {
      for (let k = 0; k < 150; k++) {
        const nextIdx = replayBuf.latestCursor().afterSequence + 1
        replayBuf.append(`rb-${nextIdx}-雨`, nextIdx * 2)
        if (k === 75) {
          const sizeBefore = replayBuf.size
          const bytesBefore = replayBuf.stats().bytes
          const seqBefore = replayBuf.latestCursor().afterSequence
          assert.throws(
            () => replayBuf.append("X".repeat(replayMaxBytes + 128)),
            (e) => e instanceof mod.ChatProtocolError && e.code === "FRAME_BYTE_LIMIT",
          )
          assert.equal(replayBuf.size, sizeBefore)
          assert.equal(replayBuf.stats().bytes, bytesBefore)
          assert.equal(replayBuf.latestCursor().afterSequence, seqBefore)
          oversizedRejectedReplay++
        }
        assert.ok(replayBuf.size <= replayMaxFrames)
        assert.ok(replayBuf.stats().bytes <= replayMaxBytes)
      }
      for (let k = 0; k < 40; k++) {
        byteCapReplay.append(`bc-${byteCapReplay.latestCursor().afterSequence + 1}-${"z".repeat(180)}`)
        assert.ok(byteCapReplay.stats().bytes <= byteCapBytes)
        assert.ok(byteCapReplay.size < 1024)
      }
      const badDec = new mod.ChatNdjsonDecoder(maxFrameBytes, maxPendingBytes)
      assert.throws(
        () => badDec.pushEach(mod.encode({ stream: streamName, sequence: 1, data: "O".repeat(maxFrameBytes + 64) }), () => {}),
        (e) => e instanceof mod.ChatProtocolError && e.code === "FRAME_BYTE_LIMIT",
      )
      assert.equal(badDec.bufferedBytes, 0)
      oversizedRejectedDecoder++

      if (replayBuf.evictedBefore() > 1) {
        assert.throws(
          () => replayBuf.replayOrThrow(replayBuf.evictedBefore() - 2),
          (e) => e instanceof mod.ReplayWindowExpiredError && e.resyncRequired === true && e.code === "REPLAY_WINDOW_EXPIRED",
        )
        expiredCursorChecks++
      }
      const curHeap = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
      if (curHeap > peakHeapMiB) peakHeapMiB = curHeap
    }
  }

  // Slow consumer with backpressure:"wait" + dual frame/byte queue caps + immediate oversized failure check
  const slowStreamName = "slow-1m"
  const slowFrames = Array.from({ length: 20 }, (_, i) => ({
    stream: slowStreamName,
    sequence: i + 1,
    cursor: (i + 1) * 5,
    data: `slow-${i + 1}-雨🌍`,
  }))
  const slowWire = mod.encodeBatch(slowFrames)
  const sampleLineBytes = mod.encode(slowFrames[0]).byteLength - 1
  let slowDelivered = 0
  const slowStream = mod.readFrames(
    (async function* () {
      for (let off = 0; off < slowWire.byteLength; off += 64) {
        yield slowWire.subarray(off, Math.min(slowWire.byteLength, off + 64))
      }
    })(),
    {
      cursor: { stream: slowStreamName, afterSequence: 0 },
      parse: String,
      maxQueuedFrames: 2,
      maxQueuedBytes: sampleLineBytes * 2 + 16,
      maxPendingBytes: 4096,
      backpressure: "wait",
    },
  )
  let pendingAck = Promise.resolve()
  for await (const { frame, ack } of slowStream) {
    assert.equal(frame.sequence, ++slowDelivered)
    if (frame.sequence < 20) {
      pendingAck = pendingAck.then(async () => {
        await sleep(2)
        ack()
      })
    } else {
      await pendingAck
      ack()
    }
  }
  const slowStats = slowStream.stats()
  assert.equal(slowDelivered, 20)
  assert.ok(slowStats.peakQueuedFrames <= 2)
  assert.ok(slowStats.peakQueuedBytes <= sampleLineBytes * 2 + 16)
  assert.equal(slowStats.bufferedBytes, 0)

  const elapsedMs = performance.now() - t0
  maybeGc()
  const heapEndMiB = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
  const rssEndMiB = +(process.memoryUsage().rss / MIB).toFixed(2)

  assert.equal(delivered, totalFrames)
  assert.equal(cursor.afterSequence, totalFrames)
  assert.equal(cursor.cursor, totalFrames * 2)

  return {
    passed: true,
    totalFrames,
    elapsedMs: +elapsedMs.toFixed(2),
    framesPerSec: Math.round(totalFrames / (elapsedMs / 1000)),
    reconnects,
    duplicatesSuppressed,
    missingFrames: 0,
    duplicateDeliveries: 0,
    replayFrameCap: { maxFrames: replayMaxFrames, peakFrames: replayBuf.stats().peakFrames, size: replayBuf.size },
    replayByteCap: { maxBytes: byteCapBytes, peakBytes: byteCapReplay.stats().peakBytes, size: byteCapReplay.size },
    oversizedRejectedReplay,
    oversizedRejectedDecoder,
    expiredCursorChecks,
    slowConsumer: {
      delivered: slowDelivered,
      backpressureWaits: slowStats.backpressureWaits,
      peakQueuedFrames: slowStats.peakQueuedFrames,
      peakQueuedBytes: slowStats.peakQueuedBytes,
    },
    memory: {
      heapStartMiB,
      peakHeapMiB,
      heapEndMiB,
      heapGrowthAfterGcMiB: +(heapEndMiB - heapStartMiB).toFixed(2),
      rssStartMiB,
      rssEndMiB,
      maxRssMiB: getMaxRssMiB(),
    },
  }
}

/**
 * Scenario E (`--challenge`): 100 concurrent resumable streams x 10,000 frames = 1,000,000 frames
 * with 10,000 total reconnects (100 serial reconnects per stream across 100 concurrent streams,
 * mid-frame UTF-8 cuts, and overlap replays).
 */
export async function runScenarioConcurrent1M(seed = DEFAULT_SEED, mod = chatStream) {
  maybeGc()
  const heapStartMiB = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
  const streamCount = 100
  const framesPerStream = 10_000
  const reconnectsPerStream = 100
  const segmentLen = framesPerStream / reconnectsPerStream // 100 frames per connection segment
  const disconnectErr = new Error("concurrent 10k reconnect synthetic drop")

  const wallStart = performance.now()
  let peakHeapMiB = heapStartMiB

  const results = await Promise.all(
    Array.from({ length: streamCount }, async (_, s) => {
      const name = `c1m-${String(s).padStart(3, "0")}`
      const rng = createRng((seed ^ Math.imul(s + 17, 2654435761)) >>> 0)
      let expected = 1
      let cursor = { stream: name, afterSequence: 0 }
      let attempt = 0

      const stream = mod.readResumableFrames(
        async function* (cur) {
          attempt++
          const startSeq = cur.afterSequence > 0 ? cur.afterSequence : 1 // 1 overlap frame per reconnect
          const willDrop = attempt <= reconnectsPerStream
          const endSeq = willDrop ? Math.min(framesPerStream - 1, attempt * segmentLen) : framesPerStream
          const batch = new Array(endSeq - startSeq + 1)
          for (let seq = startSeq; seq <= endSeq; seq++) {
            batch[seq - startSeq] = { stream: name, sequence: seq, cursor: seq * 2, data: `m${s}#${seq}雨` }
          }
          let wire = mod.encodeBatch(batch)
          if (willDrop) {
            const partial = mod.encode({
              stream: name,
              sequence: endSeq + 1,
              cursor: (endSeq + 1) * 2,
              data: `m${s}#${endSeq + 1}雨`,
            })
            wire = Buffer.concat([wire, partial.subarray(0, 1 + rng.int(partial.byteLength - 2))])
          }
          for (let off = 0; off < wire.byteLength; ) {
            const step = 512 + rng.int(3584)
            const next = Math.min(wire.byteLength, off + step)
            yield wire.subarray(off, next)
            off = next
          }
          if (willDrop) throw disconnectErr
        },
        {
          cursor,
          parse: String,
          maxReconnects: reconnectsPerStream + 2,
          maxQueuedFrames: 4,
          maxQueuedBytes: 8192,
          maxPendingBytes: 16384,
          backpressure: "wait",
          backoffMs: 0,
        },
      )

      for await (const { frame, ack } of stream) {
        assert.equal(frame.sequence, expected++)
        cursor = ack()
      }
      assert.equal(expected - 1, framesPerStream)
      const st = stream.stats()
      assert.equal(st.bufferedBytes, 0)
      assert.equal(st.queuedFrames, 0)
      assert.equal(st.queuedBytes, 0)
      if ((s & 7) === 0) {
        const h = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
        if (h > peakHeapMiB) peakHeapMiB = h
      }
      return { delivered: st.framesDelivered, reconnects: st.reconnects, dupSup: st.duplicatesSuppressed }
    }),
  )

  const wallMs = performance.now() - wallStart
  maybeGc()
  const heapEndMiB = +(process.memoryUsage().heapUsed / MIB).toFixed(2)
  const totalFrames = results.reduce((a, r) => a + r.delivered, 0)
  const totalReconnects = results.reduce((a, r) => a + r.reconnects, 0)
  const duplicatesSuppressed = results.reduce((a, r) => a + r.dupSup, 0)
  assert.equal(totalFrames, streamCount * framesPerStream)
  assert.equal(totalReconnects, streamCount * reconnectsPerStream)

  return {
    passed: true,
    concurrentStreams: streamCount,
    framesPerStream,
    totalFrames,
    totalReconnects,
    duplicatesSuppressed,
    missingFrames: 0,
    duplicateDeliveries: 0,
    totalWallMs: +wallMs.toFixed(2),
    framesPerSec: Math.round(totalFrames / (wallMs / 1000)),
    memory: {
      heapStartMiB,
      peakHeapMiB,
      heapEndMiB,
      heapGrowthAfterGcMiB: +(heapEndMiB - heapStartMiB).toFixed(2),
      maxRssMiB: getMaxRssMiB(),
    },
  }
}

/**
 * Scenario F (`--challenge`): Local 100 ms RTT catch-up benchmark (100-frame backlog
 * over loopback HTTP, target p95 <= 1,000 ms):
 * - `singleWindowHttp`: single HTTP request with 100 ms injected server-side delay before streaming the backlog.
 * - `pacedThreeChunkHttp`: single HTTP request with three 100 ms server-injected chunk delays (300 ms paced transfer, not 3 independent round trips).
 */
export async function runScenarioRtt100ms(
  { singleRounds = 100, multiRounds = 20, warmup = 2 } = {},
  mod = chatStream,
) {
  const backlogFrames = 100
  const rttMs = 100
  const streamName = "rtt-catchup"
  const rb = mod.createReplayBuffer({ stream: streamName, maxFrames: 256 })
  for (let i = 1; i <= 150; i++) {
    rb.append(`Backlog token #${i}: 雨 🌍 payload for catch-up`, i * 10)
  }

  const server = createServer((req, res) => {
    const url = new URL(req.url, "http://127.0.0.1")
    const after = Number(url.searchParams.get("after") ?? "0")
    const mode = url.searchParams.get("mode") ?? "single-window"
    setTimeout(() => {
      const overlapStart = Math.max(0, after - 1)
      const replay = rb.replayOrThrow(overlapStart)
      const wire = Buffer.concat(replay.encoded.map((b) => Buffer.from(b)))
      res.writeHead(200, { "Content-Type": "application/x-ndjson" })
      if (mode === "multi-window") {
        const partSize = Math.ceil(wire.byteLength / 3)
        res.write(wire.subarray(0, partSize))
        setTimeout(() => {
          res.write(wire.subarray(partSize, partSize * 2))
          setTimeout(() => {
            res.end(wire.subarray(partSize * 2))
          }, rttMs)
        }, rttMs)
      } else {
        res.end(wire)
      }
    }, rttMs)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const baseUrl = `http://127.0.0.1:${server.address().port}/stream`

  async function measureOnce(mode) {
    const startCursor = { stream: streamName, afterSequence: 50, cursor: 500 }
    let firstConnect = true
    let catchupStart = 0
    let delivered = 0
    const stream = mod.readResumableFrames(
      async (cursor, signal) => {
        if (firstConnect) {
          firstConnect = false
          catchupStart = performance.now()
          throw new Error("Simulated link drop before catch-up")
        }
        const res = await fetch(`${baseUrl}?after=${cursor.afterSequence}&mode=${mode}`, { signal })
        assert.equal(res.status, 200)
        return res.body
      },
      {
        cursor: startCursor,
        parse: String,
        maxReconnects: 2,
        backoffMs: 0,
        backpressure: "wait",
        maxQueuedFrames: 8,
      },
    )
    for await (const { frame, ack } of stream) {
      delivered++
      assert.equal(frame.sequence, 50 + delivered)
      ack()
    }
    const catchupMs = performance.now() - catchupStart
    assert.equal(delivered, backlogFrames)
    const st = stream.stats()
    assert.equal(st.reconnects, 1)
    assert.equal(st.duplicatesSuppressed, 1)
    assert.equal(st.bufferedBytes, 0)
    return { catchupMs, firstFrameRecoveryMs: st.lastRecoveryMs }
  }

  try {
    for (let i = 0; i < warmup; i++) await measureOnce("single-window")
    const singleCatchup = []
    const singleFirst = []
    for (let i = 0; i < singleRounds; i++) {
      const r = await measureOnce("single-window")
      singleCatchup.push(r.catchupMs)
      singleFirst.push(r.firstFrameRecoveryMs)
    }
    for (let i = 0; i < warmup; i++) await measureOnce("multi-window")
    const multiCatchup = []
    for (let i = 0; i < multiRounds; i++) {
      const r = await measureOnce("multi-window")
      multiCatchup.push(r.catchupMs)
    }

    const singleSummary = summarizeLatency(singleCatchup)
    const multiSummary = summarizeLatency(multiCatchup)
    assert.ok(singleSummary.p95Ms <= 1000, `single-window p95 exceeded 1000ms: ${singleSummary.p95Ms}`)
    assert.ok(multiSummary.p95Ms <= 1000, `multi-window p95 exceeded 1000ms: ${multiSummary.p95Ms}`)

    return {
      passed: true,
      rttMs,
      backlogFrames,
      targetP95Ms: 1000,
      warmup,
      singleWindowHttp: {
        description: "Single loopback HTTP request with 100 ms injected server-side RTT delay before streaming the 100-frame backlog",
        catchupMs: singleSummary,
        firstFrameRecoveryMs: summarizeLatency(singleFirst),
        meetsTarget: singleSummary.p95Ms <= 1000,
      },
      pacedThreeChunkHttp: {
        description: "Single loopback HTTP request with three 100 ms server-injected chunk delays (300 ms paced delivery, not 3 measured round trips)",
        catchupMs: multiSummary,
        meetsTarget: multiSummary.p95Ms <= 1000,
      },
    }
  } finally {
    server.close()
    server.closeAllConnections()
  }
}

/**
 * Scenario G (`--challenge`): connections that never break, over loopback HTTP, through the public server and client
 * parts: a fair sender, `fetchFrames` with NDJSON and with SSE, and a session with 10 streams. 100,000 events for
 * each way. Whatever a part keeps for each chunk until its connection ends shows here and nowhere else.
 */
export async function runScenarioOneConnection({ events = 100_000 } = {}, mod = chatStream) {
  const memory = () => {
    maybeGc()
    maybeGc()
    const { heapUsed, arrayBuffers } = process.memoryUsage()
    return heapUsed + arrayBuffers
  }
  const logs = new Map()
  const senders = new Map()
  let connections = 0
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://127.0.0.1")
    const requests = JSON.parse(url.searchParams.get("requests"))
    if (url.pathname === "/requests") {
      for (const request of requests) senders.get(url.searchParams.get("link"))?.request(request)
      res.writeHead(204).end()
      return
    }
    connections++
    const sender = mod.createFairSender({ resolve: (name) => logs.get(name) })
    senders.set(url.searchParams.get("link"), sender)
    for (const request of requests) sender.request(request)
    const sse = url.pathname === "/sse"
    res.writeHead(200, { "content-type": sse ? "text/event-stream" : "application/x-ndjson" }).flushHeaders()
    res.on("close", () => sender.close())
    await pipeline(sse ? mod.toSse(sender) : sender, res).catch(() => {})
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const address = (path, requests, link = "") =>
    `http://127.0.0.1:${server.address().port}${path}?${new URLSearchParams({ link, requests: JSON.stringify(requests) })}`
  const text = "some words of an answer ".repeat(8)

  /** Each reader takes its events in order. The producer waits for it, so the log never drops one. */
  async function measure(names, open) {
    const each = events / names.length
    const position = new Map(names.map((name) => [name, 0]))
    let first
    let last
    for (const name of names) logs.set(name, mod.createReplayBuffer({ stream: name, epoch: "run-1" }))
    const produce = async (name) => {
      for (let i = 1; i < each; i++) {
        logs.get(name).append({ i, text })
        if (i % 100 === 0) while (i - position.get(name) > 500) await new Promise((resolve) => setImmediate(resolve))
      }
      while (position.get(name) < each - 1) await new Promise((resolve) => setImmediate(resolve))
    }
    const consume = async (name) => {
      for await (const { frame, ack } of open(name)) {
        const sequence = position.get(name) + 1
        assert.equal(frame.sequence, sequence)
        if (sequence < each) assert.equal(frame.data.i, sequence)
        position.set(name, sequence)
        ack()
        if (name === names[0] && sequence === each / 10) first = memory()
      }
      assert.equal(position.get(name), each)
    }
    const reading = Promise.all(names.map(consume))
    await Promise.all(names.map(produce))
    last = memory() // every connection is still open
    for (const name of names) logs.get(name).end({ last: true })
    await reading
    for (const name of names) logs.delete(name)
    return Math.round((last - first) / (events * 0.9))
  }

  const reader = (path) => (name) =>
    mod.readResumableFrames(
      mod.fetchFrames({ request: (cursor) => ({ url: address(path, [{ type: "open", ...cursor }]) }) }),
      { ...mod.longRunning(), cursor: { stream: name, afterSequence: 0 }, parse: (value) => value },
    )
  const session = mod.createStreamSession({
    parse: (value) => value,
    retry: mod.createRetry(),
    async connect(requests, signal) {
      const link = String(connections)
      const { body } = await fetch(address("/session", requests, link), { signal })
      return {
        source: mod.fromReadableStream(body),
        send: async (request) => {
          const { ok } = await fetch(address("/requests", [request], link), { signal })
          assert.ok(ok)
        },
      }
    },
  })
  try {
    const bytesPerEvent = {
      ndjson: await measure(["ndjson"], reader("/ndjson")),
      sse: await measure(["sse"], reader("/sse")),
      session: await measure(Array.from({ length: 10 }, (_, i) => `task-${i}`), (name) => session.open({ stream: name, afterSequence: 0 })),
    }
    assert.equal(connections, 3, "a connection broke, so this run says nothing about long ones")
    if (typeof globalThis.gc === "function") {
      for (const [way, bytes] of Object.entries(bytesPerEvent)) assert.ok(bytes < 60, `${way} keeps ${bytes} bytes of each event`)
    }
    return { passed: true, eventsPerWay: events, connections, measuredAfterGc: typeof globalThis.gc === "function", bytesKeptPerEvent: bytesPerEvent }
  } finally {
    session.close()
    server.close()
    server.closeAllConnections()
  }
}

export async function runStressSuite(options = {}) {
  const seed = options.seed !== undefined ? Number(options.seed) >>> 0 : DEFAULT_SEED
  const emitReproPath = options.emitReproPath ?? null
  const challenge = Boolean(options.challenge)

  const scenarioA = await runScenarioA(seed, emitReproPath)
  const scenarioB = await runScenarioB(seed, emitReproPath)
  const scenarioC = await runScenarioC(seed, emitReproPath)
  const reproSelfTest = await runReproSelfTest(seed, emitReproPath)
  const scenarioD = challenge ? await runScenario1M(seed) : undefined
  const scenarioE = challenge ? await runScenarioConcurrent1M(seed) : undefined
  const scenarioF = challenge ? await runScenarioRtt100ms() : undefined
  const scenarioG = challenge ? await runScenarioOneConnection() : undefined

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
    ...(challenge
      ? {
          scenarioD_1m_frames_slow_oversized_caps: scenarioD,
          scenarioE_100_concurrent_streams_1m_frames_10k_reconnects: scenarioE,
          scenarioF_100ms_rtt_100frame_catchup: scenarioF,
          scenarioG_connections_without_a_break: scenarioG,
        }
      : {}),
  }
}

function parseCliArgs(argv) {
  let seed = DEFAULT_SEED
  let emitReproPath = null
  let jsonOnly = false
  let challenge = false
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === "--seed") {
      seed = parseSeed(argv[++i])
    } else if (arg === "--emit-repro") {
      const next = argv[++i]
      if (!next || next.startsWith("--")) throw new Error("Missing value for --emit-repro")
      emitReproPath = next
    } else if (arg === "--json") {
      jsonOnly = true
    } else if (arg === "--challenge" || arg === "--full") {
      challenge = true
    } else if (arg === "--help" || arg === "-h") {
      console.log("Usage: node stress.mjs [--seed <hex|int>] [--emit-repro <path>] [--challenge] [--json]")
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }
  return { seed, emitReproPath, jsonOnly, challenge }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { seed, emitReproPath, jsonOnly, challenge } = parseCliArgs(process.argv.slice(2))
  const report = await runStressSuite({ seed, emitReproPath, challenge })
  if (jsonOnly) {
    console.log(JSON.stringify(report, null, 2))
  } else {
    const a = report.scenarioA_100k_100streams_1000interruptions
    const b = report.scenarioB_100ms_slow_consumer_cancel_backpressure
    const c = report.scenarioC_out_of_replay_window_resync
    const r = report.minimalReproSelfTest
    console.log(`Stress Suite PASSED (seed=${report.seedHex}, node=${report.nodeVersion})`)
    console.log(
      `  Scenario A (concurrent): ${a.totalFramesDelivered.toLocaleString()} frames / ${a.streams} streams / ${a.reconnectsObserved} reconnects | missing=${a.missingFrames} dup=${a.duplicateDeliveries} bpWaits=${a.backpressureWaits} | peakBuf=${a.bounds.peakBufferedBytes}B peakQ=${a.bounds.peakQueuedFrames} (${a.bounds.peakQueuedBytes}B) | protocolCpu=${a.timing.protocolCpuMs}ms fixtureGen=${a.timing.fixtureGenMs}ms (${a.timing.protocolFramesPerSec.toLocaleString()} f/s)`,
    )
    console.log(
      `  Scenario B: 100ms slow consumer (${b.slowConsumer100ms.framesCommitted} frames, memoryTransport=${b.slowConsumer100ms.memoryTransportUsed}) | consumerWait=${b.slowConsumer100ms.timing.consumerWaitMs}ms networkWait=${b.slowConsumer100ms.timing.networkWaitMs}ms protocolCpu=${b.slowConsumer100ms.timing.protocolCpuMs}ms | multi-chunk bpWaits=${b.backpressureWaitMultiChunk.waits} pullGated=${b.backpressureWaitMultiChunk.upstreamPullGated} | cancel+resume ok | multi-stream cancel ok (native=${b.multiStreamIndependentCancellation.nativeMuxCancelSupported})`,
    )
    console.log(
      `  Scenario C: exact retention boundaries (earliest-1 pass / earliest-2 fail) + replayOrThrow + post-resync continuation + maxBytes peak=${c.maxBytesEviction.peakBytes}B<=512B + memoryTransport=${c.memoryTransportVerified}`,
    )
    console.log(
      `  Repro Self-Test: multi-attempt (${r.multiAttemptReplay.driver}: reconnects=${r.multiAttemptReplay.reconnects}, dupSup=${r.multiAttemptReplay.duplicatesSuppressed}, err=${r.multiAttemptReplay.reproducedError}/${r.multiAttemptReplay.reproducedCode}) & single-attempt (${r.singleAttemptReplay.driver}: err=${r.singleAttemptReplay.reproducedError}/${r.singleAttemptReplay.reproducedCode})${r.emittedPath ? ` -> ${r.emittedPath}` : ""}`,
    )
    if (challenge) {
      const d = report.scenarioD_1m_frames_slow_oversized_caps
      const e = report.scenarioE_100_concurrent_streams_1m_frames_10k_reconnects
      const f = report.scenarioF_100ms_rtt_100frame_catchup
      console.log(
        `  Scenario D (1M): ${d.totalFrames.toLocaleString()} frames in ${d.elapsedMs}ms (${d.framesPerSec.toLocaleString()} f/s) | reconnects=${d.reconnects} dupSup=${d.duplicatesSuppressed} | replayCaps=${d.replayFrameCap.peakFrames}/${d.replayFrameCap.maxFrames} frames, ${d.replayByteCap.peakBytes}/${d.replayByteCap.maxBytes}B | heapGrowth=${d.memory.heapGrowthAfterGcMiB}MiB maxRSS=${d.memory.maxRssMiB}MiB`,
      )
      console.log(
        `  Scenario E (100 concurrent x 10k): ${e.totalFrames.toLocaleString()} frames / ${e.totalReconnects.toLocaleString()} total reconnects (100/stream) in ${e.totalWallMs}ms (${e.framesPerSec.toLocaleString()} f/s) | missing=0 dup=0 | heapGrowth=${e.memory.heapGrowthAfterGcMiB}MiB`,
      )
      console.log(
        `  Scenario F (100ms RTT catch-up): single-window n=${f.singleWindowHttp.catchupMs.n} p50=${f.singleWindowHttp.catchupMs.p50Ms}ms p95=${f.singleWindowHttp.catchupMs.p95Ms}ms p99=${f.singleWindowHttp.catchupMs.p99Ms}ms max=${f.singleWindowHttp.catchupMs.maxMs}ms | 3x100ms paced chunks n=${f.pacedThreeChunkHttp.catchupMs.n} p50=${f.pacedThreeChunkHttp.catchupMs.p50Ms}ms p95=${f.pacedThreeChunkHttp.catchupMs.p95Ms}ms max=${f.pacedThreeChunkHttp.catchupMs.maxMs}ms`,
      )
      const g = report.scenarioG_connections_without_a_break
      console.log(
        `  Scenario G (no break): ${g.eventsPerWay.toLocaleString()} events on one HTTP connection each | bytes kept for each event: ndjson=${g.bytesKeptPerEvent.ndjson} sse=${g.bytesKeptPerEvent.sse} session=${g.bytesKeptPerEvent.session}${g.measuredAfterGc ? "" : " (without --expose-gc, so not checked)"}`,
      )
    }
  }
}
