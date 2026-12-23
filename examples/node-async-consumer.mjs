// Node.js consumer that survives a crash at any point:
// - One file per stream holds the state and its cursor: write a temporary file, fsync, rename
// - Reconnect after transport drops with no lost and no repeated message in the saved state
// - A snapshot when the replay window expired, and a clear stop on a protocol error
// - User cancellation through AbortController, then a resume from the file
// - Payload-free diagnostics
import assert from "node:assert/strict"
import { mkdtemp, open, readFile, rename, rm } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { pathToFileURL } from "node:url"
import {
  classifyStreamError,
  consumeDurable,
  createReplayBuffer,
  encode,
  readResumableFrames,
} from "../dist/index.js"

/**
 * A CheckpointStore on plain files. `rename` replaces the old checkpoint in one step, so a crash leaves
 * either the old or the new one. The fsync of the file makes the new content durable before the rename,
 * and the fsync of the folder makes the rename durable. `beforeRename` exists for crash tests.
 */
export function createFileStore(dir, { beforeRename } = {}) {
  const path = stream => join(dir, `${encodeURIComponent(stream)}.checkpoint.json`)

  async function sync(target, flags, text) {
    const file = await open(target, flags)
    try {
      if (text !== undefined) await file.writeFile(text, "utf8")
      await file.sync()
    } finally {
      await file.close()
    }
  }

  return {
    async load(stream) {
      try {
        return JSON.parse(await readFile(path(stream), "utf8"))
      } catch (error) {
        // Only a missing file means "start at the beginning". A damaged file must not lose data in silence.
        if (error.code === "ENOENT") return undefined
        throw error
      }
    },
    async save(stream, checkpoint) {
      const target = path(stream)
      const temporary = `${target}.${process.pid}.tmp`
      await sync(temporary, "w", JSON.stringify(checkpoint))
      await beforeRename?.(checkpoint)
      await rename(temporary, target)
      // Windows cannot open a folder. NTFS keeps the rename in its own journal.
      if (process.platform !== "win32") await sync(dir, "r")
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
    const replay = buffer.replayOrThrow(cursor)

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

/** The state of this example: every message with its sequence. `apply` returns a new array. */
const initial = () => []
const apply = (messages, { sequence, data }) => [...messages, { sequence, data }]

export async function runNodeConsumerExample() {
  const workDir = await mkdtemp(join(tmpdir(), "orcs-node-consumer-"))

  try {
    const store = createFileStore(workDir)

    // -------------------------------------------------------------------------
    // 1. Durable checkpoints + recoverable transport drops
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

    const diagnostics = []
    const reconnectLog = []
    const committed = []
    const completed = await consumeDurable({
      stream: streamName,
      connect: connectFromReplayBuffer({
        buffer: replayBuffer,
        // Drop mid-frame after 2 frames on attempt 1, and after 2 more frames on attempt 2.
        dropOnAttempt: new Map([
          [1, 2],
          [2, 2],
        ]),
        chunkSize: 17,
        overlapFrames: 1,
      }),
      parse: String,
      store,
      initial,
      apply,
      saveEveryFrames: 1,
      maxReconnects: 5,
      backoffMs: (attempt) => attempt * 5,
      onReconnect: (info) => {
        reconnectLog.push({
          attempt: info.attempt,
          afterSequence: info.cursor.afterSequence,
          delayMs: info.delayMs,
          classification: classifyStreamError(info.error).kind,
        })
      },
      onDiagnostic: (event) => diagnostics.push(event),
      onState: ({ cursor }, stage) => {
        if (stage === "committed") committed.push(cursor.afterSequence)
      },
    })

    const persisted = await store.load(streamName)
    assert.deepEqual(persisted, completed)
    assert.deepEqual(
      persisted.state,
      syntheticMessages.map((data, i) => ({ sequence: i + 1, data })),
    )
    assert.equal(persisted.cursor.afterSequence, syntheticMessages.length)
    assert.equal(persisted.cursor.cursor, syntheticMessages.length * 100)
    assert.deepEqual(reconnectLog.map((entry) => entry.afterSequence), [2, 4])
    assert.equal(committed.at(-1), syntheticMessages.length)

    // Diagnostics must stay strictly payload-free.
    const serializedTelemetry = JSON.stringify({ diagnostics, reconnectLog })
    for (const msg of syntheticMessages) {
      assert.ok(!serializedTelemetry.includes(msg), "payload leaked into diagnostics")
    }

    // -------------------------------------------------------------------------
    // 2. The replay window expired: replace the state with a snapshot, then read the tail
    // -------------------------------------------------------------------------
    const expiringStreamName = "node-expiring"
    const smallBuffer = createReplayBuffer({ stream: expiringStreamName, maxFrames: 4 })
    for (let i = 1; i <= 10; i++) {
      smallBuffer.append(`Event #${i}`, i * 10)
    }
    await store.save(expiringStreamName, {
      state: [{ sequence: 1, data: "Event #1" }, { sequence: 2, data: "Event #2" }],
      cursor: { stream: expiringStreamName, afterSequence: 2 },
    })
    let resyncClassification = null
    const resynced = await consumeDurable({
      stream: expiringStreamName,
      connect: connectFromReplayBuffer({ buffer: smallBuffer, chunkSize: 32, overlapFrames: 0 }),
      parse: String,
      store,
      initial,
      apply,
      snapshot: async (error) => {
        resyncClassification = classifyStreamError(error)
        // A real host fetches this from its server. The snapshot covers sequences 1 to 8.
        return {
          state: [{ sequence: 8, data: "Snapshot state at seq 8" }],
          cursor: { stream: expiringStreamName, afterSequence: 8, cursor: 80 },
        }
      },
    })
    assert.equal(resyncClassification.kind, "resync_required")
    assert.deepEqual(resynced.state.map((m) => m.sequence), [8, 9, 10])
    assert.deepEqual(await store.load(expiringStreamName), resynced)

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
      protocolClassification = classifyStreamError(error)
      assert.equal(protocolClassification.kind, "protocol")
      assert.equal(protocolClassification.recoverable, false)
      assert.equal(protocolStream.stats().reconnects, 0, "fatal protocol error must never retry")
      assert.equal(protocolDelivered, 1)
    }

    // -------------------------------------------------------------------------
    // 4. User cancellation via AbortController + clean resume from disk
    // -------------------------------------------------------------------------
    const cancelStreamName = "node-cancel"
    const cancelBuffer = createReplayBuffer({ stream: cancelStreamName, maxFrames: 32 })
    for (let i = 1; i <= 5; i++) {
      cancelBuffer.append(`Chunk ${i} 🌧️`, i * 5)
    }
    const abortController = new AbortController()
    const userStopReason = new Error("User pressed Ctrl+C")
    const cancelOptions = {
      stream: cancelStreamName,
      connect: connectFromReplayBuffer({ buffer: cancelBuffer, chunkSize: 16 }),
      parse: String,
      store,
      initial,
      apply,
      saveEveryFrames: 1,
    }
    await assert.rejects(
      consumeDurable({
        ...cancelOptions,
        signal: abortController.signal,
        onState: ({ cursor }, stage) => {
          if (stage === "committed" && cursor.afterSequence >= 2) abortController.abort(userStopReason)
        },
      }),
      (error) => error === userStopReason,
    )
    const diskAfterCancel = await store.load(cancelStreamName)
    assert.ok(diskAfterCancel.cursor.afterSequence >= 2)
    assert.equal(diskAfterCancel.state.length, diskAfterCancel.cursor.afterSequence)

    // The same call resumes from the file.
    const diskAfterResume = await consumeDurable(cancelOptions)
    assert.equal(diskAfterResume.cursor.afterSequence, 5)
    assert.deepEqual(diskAfterResume.state.map((m) => m.sequence), [1, 2, 3, 4, 5])

    return {
      example: "node-async-consumer",
      durableReconnect: {
        committedCount: persisted.state.length,
        finalCursor: persisted.cursor,
        reconnectLog,
        diagnosticEventTypes: diagnostics.map((e) => e.type),
      },
      errorHandling: {
        resyncRequired: {
          classification: resyncClassification,
          sequencesAfterSnapshot: resynced.state.map((m) => m.sequence),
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
        finalMessageCount: diskAfterResume.state.length,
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
