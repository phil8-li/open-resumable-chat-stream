// Platform-decoupled Node.js async consumer example:
// - Slow disk-like atomic checkpoint persistence (write temp -> rename -> ack())
// - Clean reconnect after transport drops with zero lost or double-applied messages
// - Explicit error handling: recoverable interruption vs replay-window resync vs fatal protocol error
// - Mid-stream user cancellation via AbortController without cursor corruption
// - Payload-free backlog & recovery diagnostics
import assert from "node:assert/strict"
import { mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import * as chatStream from "../dist/index.js"

const {
  ChatProtocolError,
  IncompleteChatStreamError,
  createReplayBuffer,
  encode,
  readResumableFrames,
} = chatStream

function delay(ms, signal) {
  if (ms <= 0) {
    signal?.throwIfAborted()
    return Promise.resolve()
  }
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason)
      return
    }
    let onAbort
    const timer = setTimeout(() => {
      if (onAbort && signal) signal.removeEventListener("abort", onAbort)
      resolve()
    }, ms)
    if (signal) {
      onAbort = () => {
        clearTimeout(timer)
        reject(signal.reason)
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

function createReplayWindowExpiredError(stream, requestedAfterSequence, earliestSequence, latestSequence) {
  if (typeof chatStream.ReplayWindowExpiredError === "function") {
    return new chatStream.ReplayWindowExpiredError({
      stream,
      requestedAfterSequence,
      earliestSequence,
      latestSequence,
    })
  }
  const error = new IncompleteChatStreamError(
    `Replay window expired for "${stream}": requested after ${requestedAfterSequence}, retained ${earliestSequence}..${latestSequence}.`,
  )
  error.name = "ReplayWindowExpiredError"
  error.stream = stream
  error.requestedAfterSequence = requestedAfterSequence
  error.earliestSequence = earliestSequence
  error.latestSequence = latestSequence
  error.resyncRequired = true
  error.code = "REPLAY_WINDOW_EXPIRED"
  return error
}

/**
 * Disk-backed durable checkpoint & message store using atomic temp-file + rename writes.
 * Simulates slow storage latency (`writeLatencyMs`) and enforces idempotent commits keyed
 * by `(stream, sequence)` while calling `ack()` ONLY AFTER the atomic rename finishes.
 */
async function createAtomicDiskStore(dir, stream, writeLatencyMs = 12) {
  const checkpointPath = join(dir, `${stream}.checkpoint.json`)
  const state = {
    cursor: { stream, afterSequence: 0 },
    messages: [],
    seenSequences: new Set(),
    writeCount: 0,
  }

  async function flushAtomic(nextCursor, signal) {
    const tmpPath = `${checkpointPath}.${process.pid}.${++state.writeCount}.tmp`
    const payload = JSON.stringify(
      {
        cursor: nextCursor,
        messages: state.messages,
      },
      null,
      2,
    )
    await delay(writeLatencyMs, signal)
    signal?.throwIfAborted()
    await writeFile(tmpPath, payload, "utf8")
    signal?.throwIfAborted()
    await rename(tmpPath, checkpointPath)
  }

  async function loadFromDisk() {
    try {
      const raw = await readFile(checkpointPath, "utf8")
      return JSON.parse(raw)
    } catch {
      return { cursor: { stream, afterSequence: 0 }, messages: [] }
    }
  }

  return {
    checkpointPath,
    cursor: () => ({ ...state.cursor }),
    messages: () => [...state.messages],
    loadFromDisk,
    /**
     * Persist message + prospective cursor atomically to disk FIRST,
     * then call `ack()` ONLY AFTER durable commit succeeds.
     */
    async persistAndAck(frame, ack, signal) {
      signal?.throwIfAborted()
      const alreadyCommitted = state.seenSequences.has(frame.sequence)
      const prospectiveCursor =
        frame.cursor !== undefined
          ? { stream: frame.stream, afterSequence: frame.sequence, cursor: frame.cursor }
          : { stream: frame.stream, afterSequence: frame.sequence }

      if (!alreadyCommitted) {
        state.messages.push({ sequence: frame.sequence, data: frame.data })
      }
      try {
        await flushAtomic(prospectiveCursor, signal)
      } catch (err) {
        if (!alreadyCommitted) state.messages.pop()
        throw err
      }
      state.seenSequences.add(frame.sequence)
      // Durable commit succeeded: now acknowledge in-memory stream position.
      state.cursor = ack()
      return state.cursor
    },
    /** Reset local checkpoint after a full snapshot resync when replay history expired. */
    async applyFullSnapshot(snapshotCursor, snapshotMessages) {
      state.messages.length = 0
      state.seenSequences.clear()
      for (const item of snapshotMessages) {
        state.messages.push(item)
        state.seenSequences.add(item.sequence)
      }
      await flushAtomic(snapshotCursor)
      state.cursor = { ...snapshotCursor }
    },
  }
}

/**
 * Helper to stream replay-buffer entries in small split chunks with optional
 * mid-frame disconnect and overlap replay of the last committed frame.
 */
function connectFromReplayBuffer({
  buffer,
  dropOnAttempt = new Map(),
  chunkSize = 19,
  overlapFrames = 1,
}) {
  let attempt = 0
  return async function* connect(cursor, signal) {
    attempt++
    signal?.throwIfAborted()
    const replay = buffer.replayAfter(cursor)
    if (replay.gap) {
      throw createReplayWindowExpiredError(
        cursor.stream,
        cursor.afterSequence,
        replay.earliestSequence,
        replay.latestSequence,
      )
    }

    // Re-send an overlap frame on reconnect to verify duplicate suppression.
    const wireParts = [Buffer.from("\n  \n")]
    if (attempt > 1 && overlapFrames > 0 && cursor.afterSequence > 0) {
      const overlapStart = Math.max(0, cursor.afterSequence - overlapFrames)
      const overlap = buffer.replayAfter(overlapStart)
      if (!overlap.gap) {
        const overlapCount = Math.min(overlapFrames, cursor.afterSequence - overlapStart, overlap.encoded.length)
        for (let j = 0; j < overlapCount; j++) {
          wireParts.push(Buffer.from(overlap.encoded[j]))
        }
      }
    }

    const dropAfter = dropOnAttempt.get(attempt)
    const limit = dropAfter !== undefined ? Math.min(dropAfter, replay.encoded.length) : replay.encoded.length
    for (let i = 0; i < limit; i++) {
      wireParts.push(Buffer.from(replay.encoded[i]))
      if (i % 2 === 1) wireParts.push(Buffer.from("\n"))
    }
    if (dropAfter !== undefined && dropAfter < replay.encoded.length) {
      const next = replay.encoded[dropAfter]
      wireParts.push(Buffer.from(next.subarray(0, Math.max(1, Math.floor(next.byteLength / 2)))))
    }

    const wire = Buffer.concat(wireParts)
    for (let offset = 0; offset < wire.byteLength; offset += chunkSize) {
      signal?.throwIfAborted()
      yield wire.subarray(offset, Math.min(wire.byteLength, offset + chunkSize))
    }

    if (dropAfter !== undefined && dropAfter < replay.encoded.length) {
      const err = new Error(`ECONNRESET simulated on attempt ${attempt}`)
      err.code = "ECONNRESET"
      throw err
    }
  }
}

export async function runNodeConsumerExample() {
  const workDir = await mkdtemp(join(tmpdir(), "orcs-node-consumer-"))
  const hasEnhancedApi = typeof chatStream.classifyStreamError === "function"

  try {
    // -------------------------------------------------------------------------
    // 1. Slow durable atomic checkpointing + recoverable transport drops
    // -------------------------------------------------------------------------
    const streamName = "node-assistant"
    const replayBuffer = createReplayBuffer({ stream: streamName, maxFrames: 64 })
    const syntheticMessages = [
      "Step 1: Analyzing request 🔍",
      "Step 2: Streaming CJK tokens こんにちは世界",
      "Step 3: Drafting code patch 🛠️",
      "Step 4: Running verification suite ✅",
      "Step 5: Summarizing results 📊",
      "Step 6: Done! 🚀",
    ]
    for (let i = 0; i < syntheticMessages.length; i++) {
      replayBuffer.append(syntheticMessages[i], (i + 1) * 100)
    }

    const diskStore = await createAtomicDiskStore(workDir, streamName, 12)
    const diagnostics = []
    const reconnectLog = []

    const stream = readResumableFrames(
      connectFromReplayBuffer({
        buffer: replayBuffer,
        // Drop mid-frame after 2 frames on attempt 1, and after 2 more frames on attempt 2.
        dropOnAttempt: new Map([
          [1, 2],
          [2, 2],
        ]),
        chunkSize: 17,
        overlapFrames: 1,
      }),
      {
        cursor: diskStore.cursor(),
        parse: String,
        maxReconnects: 5,
        maxQueuedFrames: 1,
        maxQueuedBytes: 8192,
        backoffMs: (attempt) => attempt * 5,
        onReconnect: (info) => {
          reconnectLog.push({
            attempt: info.attempt,
            afterSequence: info.cursor.afterSequence,
            delayMs: info.delayMs,
            classification: classifyError(info.error).kind,
          })
        },
        ...(hasEnhancedApi
          ? {
              backpressure: "wait",
              highWaterMarkFrames: 1,
              onDiagnostic: (event) => diagnostics.push(event),
            }
          : {}),
      },
    )

    for await (const { frame, ack } of stream) {
      await diskStore.persistAndAck(frame, ack)
    }

    const persisted = await diskStore.loadFromDisk()
    const streamStats = stream.stats()
    assert.equal(persisted.messages.length, syntheticMessages.length)
    assert.deepEqual(
      persisted.messages.map((m) => m.data),
      syntheticMessages,
    )
    assert.equal(persisted.cursor.afterSequence, syntheticMessages.length)
    assert.equal(persisted.cursor.cursor, syntheticMessages.length * 100)
    assert.equal(streamStats.reconnects, 2)
    assert.ok(streamStats.duplicatesSuppressed >= 1, "overlap replays suppressed")
    assert.equal(streamStats.bufferedBytes, 0)

    // Diagnostics & stats must stay strictly payload-free.
    const serializedTelemetry = JSON.stringify({ diagnostics, streamStats, reconnectLog })
    for (const msg of syntheticMessages) {
      assert.ok(!serializedTelemetry.includes(msg), "payload leaked into diagnostics")
    }

    // -------------------------------------------------------------------------
    // 2. Explicit handling of replay window expiry (resync_required)
    // -------------------------------------------------------------------------
    const expiringStreamName = "node-expiring"
    const smallBuffer = createReplayBuffer({ stream: expiringStreamName, maxFrames: 4 })
    for (let i = 1; i <= 10; i++) {
      smallBuffer.append(`Event #${i}`, i * 10)
    }
    const staleCursor = { stream: expiringStreamName, afterSequence: 2 }
    const resyncStore = await createAtomicDiskStore(workDir, expiringStreamName, 4)
    const expiringStream = readResumableFrames(
      connectFromReplayBuffer({ buffer: smallBuffer, chunkSize: 32 }),
      {
        cursor: staleCursor,
        parse: String,
        maxReconnects: 3,
      },
    )

    let resyncActionTaken = false
    let resyncClassification = null
    try {
      for await (const { ack } of expiringStream) {
        ack()
      }
      assert.fail("Expected replay window expiry error")
    } catch (error) {
      resyncClassification = classifyError(error)
      assert.equal(resyncClassification.kind, "resync_required")
      assert.equal(resyncClassification.recoverable, false)
      assert.equal(resyncClassification.resyncRequired, true)
      assert.equal(expiringStream.stats().reconnects, 0, "resync_required must not retry blindly")
      // Host recovers by fetching a fresh authoritative snapshot and replacing local checkpoint.
      await resyncStore.applyFullSnapshot(smallBuffer.latestCursor(), [
        { sequence: 10, data: "Snapshot state at seq 10" },
      ])
      assert.equal((await resyncStore.loadFromDisk()).cursor.afterSequence, 10)
      resyncActionTaken = true
    }

    // -------------------------------------------------------------------------
    // 3. Explicit handling of fatal protocol error (never retried)
    // -------------------------------------------------------------------------
    const protocolStream = readResumableFrames(
      async function* () {
        yield encode({ stream: "node-proto", sequence: 1, data: "ok" })
        yield Buffer.from('{"stream":"node-proto","sequence":2,"data":BROKEN_JSON}\n', "utf8")
      },
      {
        cursor: { stream: "node-proto", afterSequence: 0 },
        parse: String,
        maxReconnects: 3,
      },
    )

    let protocolClassification = null
    let protocolDelivered = 0
    try {
      for await (const { ack } of protocolStream) {
        protocolDelivered++
        ack()
      }
      assert.fail("Expected fatal protocol error")
    } catch (error) {
      protocolClassification = classifyError(error)
      assert.equal(protocolClassification.kind, "protocol")
      assert.equal(protocolClassification.recoverable, false)
      assert.equal(protocolStream.stats().reconnects, 0, "fatal protocol error must never retry")
      assert.equal(protocolDelivered, 1)
    }

    // -------------------------------------------------------------------------
    // 4. Mid-stream user cancellation via AbortController + clean resume from disk
    // -------------------------------------------------------------------------
    const cancelStreamName = "node-cancel"
    const cancelBuffer = createReplayBuffer({ stream: cancelStreamName, maxFrames: 32 })
    for (let i = 1; i <= 5; i++) {
      cancelBuffer.append(`Chunk ${i} 🌧️`, i * 5)
    }
    const cancelStore = await createAtomicDiskStore(workDir, cancelStreamName, 25)
    const abortController = new AbortController()
    const userStopReason = new Error("User pressed Ctrl+C")

    const cancelReader = readResumableFrames(
      connectFromReplayBuffer({ buffer: cancelBuffer, chunkSize: 16 }),
      {
        cursor: cancelStore.cursor(),
        parse: String,
        maxReconnects: 3,
        signal: abortController.signal,
      },
    )

    let caughtCancel = null
    try {
      for await (const { frame, ack } of cancelReader) {
        if (frame.sequence === 3) {
          setTimeout(() => abortController.abort(userStopReason), 8)
        }
        await cancelStore.persistAndAck(frame, ack, abortController.signal)
      }
    } catch (error) {
      caughtCancel = error
    }

    assert.equal(caughtCancel, userStopReason)
    assert.equal(classifyError(caughtCancel, abortController.signal).kind, "aborted")
    assert.equal(cancelReader.stats().reconnects, 0)
    assert.equal(cancelReader.stats().bufferedBytes, 0)

    const diskAfterCancel = await cancelStore.loadFromDisk()
    assert.equal(diskAfterCancel.cursor.afterSequence, 2, "unacked frame 3 was not persisted")
    assert.equal(diskAfterCancel.messages.length, 2)

    // Resume from persisted disk checkpoint with a fresh AbortController.
    const resumedReader = readResumableFrames(
      connectFromReplayBuffer({ buffer: cancelBuffer, chunkSize: 16, overlapFrames: 1 }),
      {
        cursor: diskAfterCancel.cursor,
        parse: String,
        maxReconnects: 2,
      },
    )
    for await (const { frame, ack } of resumedReader) {
      await cancelStore.persistAndAck(frame, ack)
    }
    const diskAfterResume = await cancelStore.loadFromDisk()
    assert.equal(diskAfterResume.cursor.afterSequence, 5)
    assert.equal(diskAfterResume.messages.length, 5)

    return {
      example: "node-async-consumer",
      enhancedApiDetected: hasEnhancedApi,
      durableReconnect: {
        committedCount: persisted.messages.length,
        finalCursor: persisted.cursor,
        reconnectLog,
        stats: streamStats,
        diagnosticEventTypes: diagnostics.map((e) => e.type),
      },
      errorHandling: {
        resyncRequired: {
          classification: resyncClassification,
          resyncActionTaken,
          reconnectsAttempted: expiringStream.stats().reconnects,
        },
        fatalProtocol: {
          classification: protocolClassification,
          deliveredBeforeError: protocolDelivered,
          reconnectsAttempted: protocolStream.stats().reconnects,
        },
      },
      cancellationAndResume: {
        durableCursorAtCancel: diskAfterCancel.cursor,
        durableCursorAfterResume: diskAfterResume.cursor,
        finalMessageCount: diskAfterResume.messages.length,
      },
    }
  } finally {
    await rm(workDir, { recursive: true, force: true })
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const summary = await runNodeConsumerExample()
  console.log(JSON.stringify(summary, null, 2))
}
