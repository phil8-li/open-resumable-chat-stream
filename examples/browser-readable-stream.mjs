// Platform-decoupled Web Standards example (zero `node:*` imports, no `Buffer`).
// Runs identically in modern browsers (including Safari), Workers, Deno, Bun, and Node 22+.
import * as chatStream from "../dist/index.js"

const {
  encode,
  readFrames,
  readResumableFrames,
} = chatStream

const UTF8_ENCODER = new TextEncoder()

function assertCondition(condition, message) {
  if (!condition) {
    throw new Error(`Browser example assertion failed: ${message}`)
  }
}

function concatBytes(parts) {
  let total = 0
  for (const part of parts) total += part.byteLength
  const out = new Uint8Array(total)
  let offset = 0
  for (const part of parts) {
    out.set(part, offset)
    offset += part.byteLength
  }
  return out
}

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

/**
 * Platform-neutral bridge from a WHATWG `ReadableStream<Uint8Array>` to an
 * `AsyncIterable<Uint8Array>`. Works across all browsers including Safari
 * versions without `ReadableStream.prototype[Symbol.asyncIterator]`.
 */
export async function* readableStreamToAsyncIterable(readable) {
  const reader = readable.getReader()
  let finished = false
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) {
        finished = true
        return
      }
      if (value !== undefined) {
        yield value
      }
    }
  } finally {
    if (!finished) {
      try {
        await reader.cancel()
      } catch {
        // Stream may already be errored or closed.
      }
    }
    reader.releaseLock()
  }
}

/**
 * Build a synthetic Web `ReadableStream<Uint8Array>` that slices wire bytes
 * across arbitrary UTF-8 codepoint boundaries (1-5 bytes per chunk), inserts
 * blank lines, replays an overlap frame on reconnect, and optionally drops
 * mid-frame to simulate a mobile or browser network interruption.
 */
function createSyntheticBrowserReadableStream({
  records,
  afterSequence,
  dropAfterComplete,
  overlap = 1,
  chunkPattern = [1, 2, 3, 1, 5, 2, 4, 1, 3],
  signal,
}) {
  const startIdx = Math.max(0, afterSequence - overlap)
  const parts = [UTF8_ENCODER.encode("\n   \n")]

  if (dropAfterComplete !== undefined && afterSequence + dropAfterComplete < records.length) {
    const endIdx = afterSequence + dropAfterComplete
    for (let i = startIdx; i < endIdx; i++) {
      parts.push(records[i])
      if (i % 2 === 0) parts.push(UTF8_ENCODER.encode("\n"))
    }
    // Truncate the next frame mid-UTF-8-sequence so the decoder holds partial bytes.
    const nextRecord = records[endIdx]
    const cutAt = Math.max(1, Math.floor(nextRecord.byteLength * 0.65))
    parts.push(nextRecord.subarray(0, cutAt))
  } else {
    for (let i = startIdx; i < records.length; i++) {
      parts.push(records[i])
      if (i % 3 === 1) parts.push(UTF8_ENCODER.encode("\r\n\n"))
    }
  }

  const wire = concatBytes(parts)
  const shouldFail =
    dropAfterComplete !== undefined && afterSequence + dropAfterComplete < records.length

  let offset = 0
  let step = 0
  return new ReadableStream({
    async pull(controller) {
      if (signal?.aborted) {
        controller.error(signal.reason)
        return
      }
      if (offset >= wire.byteLength) {
        if (shouldFail) {
          controller.error(new Error("Simulated browser fetch network drop"))
        } else {
          controller.close()
        }
        return
      }
      const size = chunkPattern[step++ % chunkPattern.length]
      const end = Math.min(wire.byteLength, offset + size)
      controller.enqueue(wire.subarray(offset, end))
      offset = end
    },
  })
}

/**
 * Simulated browser durable store (e.g. IndexedDB transaction).
 * Commits messages idempotently by `(stream, sequence)` and advances the
 * durable checkpoint only after async persistence resolves.
 */
function createBrowserDurableStore(stream, writeDelayMs = 8) {
  const committedMessages = new Map()
  let checkpoint = { stream, afterSequence: 0 }

  return {
    checkpoint() {
      return { ...checkpoint }
    },
    messages() {
      return [...committedMessages.entries()]
        .sort((a, b) => a[0] - b[0])
        .map(([, text]) => text)
    },
    async persistAndCommit(frame, ack, signal) {
      // Simulate async IndexedDB write latency before calling ack().
      await delay(writeDelayMs, signal)
      signal?.throwIfAborted()
      committedMessages.set(frame.sequence, frame.data)
      // Call ack() ONLY AFTER durable persistence completes.
      checkpoint = ack()
      return checkpoint
    },
  }
}

export async function runBrowserExample() {
  const hasBackpressureWait = typeof chatStream.classifyStreamError === "function"
  const streamName = "browser-chat"
  const payloads = [
    "Hello from Web Streams! 🌍",
    "Multi-byte CJK: 雨中漫步 · 東京 🚀",
    "Accents & symbols: café naïve résumé 🧪",
    "Split across 4-byte emoji: 👨‍👩‍👧‍👦 ✨",
    "Resumed cleanly after drop: こんにちは 🌈",
    "Final committed reply: 完了 ✅",
  ]

  const records = payloads.map((data, i) =>
    encode({
      stream: streamName,
      sequence: i + 1,
      cursor: (i + 1) * 10,
      data,
    }),
  )

  // Part 1: Direct `readFrames` over a single Web `ReadableStream` with split UTF-8 + blank lines.
  const directDelivered = []
  const directReadable = createSyntheticBrowserReadableStream({
    records: records.slice(0, 2),
    afterSequence: 0,
    overlap: 0,
    chunkPattern: [1, 1, 2, 1, 3],
  })
  const directStream = readFrames(readableStreamToAsyncIterable(directReadable), {
    cursor: { stream: streamName, afterSequence: 0 },
    parse: String,
    maxQueuedFrames: 1,
    maxQueuedBytes: 4096,
  })
  for await (const { frame, ack } of directStream) {
    directDelivered.push(frame.data)
    ack()
  }
  assertCondition(directDelivered.length === 2, "direct readFrames delivered 2 frames")
  assertCondition(directDelivered[1] === payloads[1], "UTF-8 CJK + emoji preserved across 1-byte splits")

  // Part 2: `readResumableFrames` with reconnect, overlap replay, slow durable persistence,
  // optional `backpressure: "wait"`, and payload-free diagnostics.
  const store = createBrowserDurableStore(streamName, 10)
  const diagnostics = []
  let connectCount = 0

  const resumableOptions = {
    cursor: store.checkpoint(),
    parse: String,
    maxReconnects: 3,
    maxQueuedFrames: 1,
    maxQueuedBytes: 4096,
    backoffMs: 5,
    ...(hasBackpressureWait
      ? {
          backpressure: "wait",
          highWaterMarkFrames: 1,
          onDiagnostic: (event) => diagnostics.push(event),
        }
      : {}),
  }

  const resumable = readResumableFrames(
    async (cursor, signal) => {
      connectCount++
      const dropAfterComplete = connectCount === 1 ? 3 : undefined
      const readable = createSyntheticBrowserReadableStream({
        records,
        afterSequence: cursor.afterSequence,
        dropAfterComplete,
        overlap: connectCount > 1 ? 1 : 0,
        signal,
      })
      return readableStreamToAsyncIterable(readable)
    },
    resumableOptions,
  )

  for await (const { frame, ack } of resumable) {
    await store.persistAndCommit(frame, ack)
  }

  const resumableStats = resumable.stats()
  assertCondition(store.messages().length === payloads.length, "all 6 messages durably committed")
  assertCondition(
    store.messages().every((msg, idx) => msg === payloads[idx]),
    "all message payloads match byte-for-byte",
  )
  assertCondition(store.checkpoint().afterSequence === payloads.length, "durable cursor at final sequence")
  assertCondition(store.checkpoint().cursor === payloads.length * 10, "explicit cursor preserved")
  assertCondition(resumableStats.reconnects === 1, "reconnected exactly once")
  assertCondition(resumableStats.duplicatesSuppressed >= 1, "overlap replay duplicate suppressed")
  assertCondition(resumableStats.bufferedBytes === 0, "decoder buffer released at end")

  // Part 2b: Demonstrate pull-based `backpressure: "wait"` when supported by the library.
  // Pulling frame 2 while frame 1 is still persisting pauses the reader until frame 1 calls ack().
  let backpressureWaitObserved = 0
  if (hasBackpressureWait) {
    const bpDiagnostics = []
    const bpStore = createBrowserDurableStore("browser-bp", 15)
    const bpRecords = payloads.slice(0, 3).map((data, i) =>
      encode({ stream: "browser-bp", sequence: i + 1, data }),
    )
    const bpReadable = createSyntheticBrowserReadableStream({
      records: bpRecords,
      afterSequence: 0,
      overlap: 0,
      chunkPattern: [64],
    })
    const bpStream = readFrames(readableStreamToAsyncIterable(bpReadable), {
      cursor: bpStore.checkpoint(),
      parse: String,
      maxQueuedFrames: 1,
      maxQueuedBytes: 4096,
      backpressure: "wait",
      highWaterMarkFrames: 1,
      onDiagnostic: (event) => bpDiagnostics.push(event),
    })

    // Pull frame 1, kick off slow durable commit, and immediately pull frame 2 while unacked.
    const first = await bpStream.next()
    assertCondition(!first.done, "backpressure demo received frame 1")
    const commit1 = bpStore.persistAndCommit(first.value.frame, first.value.ack)
    // Calling next() while frame 1 is unacked triggers `backpressure: "wait"` until commit1 acks.
    const secondPromise = bpStream.next()
    await commit1
    const second = await secondPromise
    assertCondition(!second.done, "backpressure demo received frame 2 after ack 1")
    await bpStore.persistAndCommit(second.value.frame, second.value.ack)
    for await (const { frame, ack } of bpStream) {
      await bpStore.persistAndCommit(frame, ack)
    }
    const bpStats = bpStream.stats()
    backpressureWaitObserved = bpStats.backpressureWaits ?? 0
    assertCondition(bpStore.messages().length === 3, "backpressure demo committed all 3 frames")
    assertCondition(bpStats.peakQueuedFrames <= 1, "backpressure demo respected maxQueuedFrames=1")
    diagnostics.push(...bpDiagnostics)
  }

  // Verify diagnostics are strictly payload-free (never leak chat message content).
  const serializedDiag = JSON.stringify({ diagnostics, stats: resumableStats })
  for (const text of payloads) {
    assertCondition(!serializedDiag.includes(text), "diagnostics must never contain frame payload")
  }

  // Part 3: Mid-stream user cancellation via AbortController before ack(), then clean resume.
  const cancelStore = createBrowserDurableStore("browser-cancel", 25)
  const cancelRecords = payloads.map((data, i) =>
    encode({ stream: "browser-cancel", sequence: i + 1, cursor: (i + 1) * 5, data }),
  )
  const controller = new AbortController()
  const cancelReason = new Error("User clicked Stop generating")
  const cancelDiagnostics = []

  const cancellableStream = readResumableFrames(
    async (cursor, signal) =>
      readableStreamToAsyncIterable(
        createSyntheticBrowserReadableStream({
          records: cancelRecords,
          afterSequence: cursor.afterSequence,
          overlap: 0,
          signal,
        }),
      ),
    {
      cursor: cancelStore.checkpoint(),
      parse: String,
      maxReconnects: 3,
      signal: controller.signal,
      ...(hasBackpressureWait
        ? {
            backpressure: "wait",
            onDiagnostic: (event) => cancelDiagnostics.push(event),
          }
        : {}),
    },
  )

  let caughtAbort = null
  try {
    for await (const { frame, ack } of cancellableStream) {
      if (frame.sequence === 3) {
        // User cancels while frame 3 is mid-persistence (BEFORE ack()!).
        setTimeout(() => controller.abort(cancelReason), 8)
      }
      await cancelStore.persistAndCommit(frame, ack, controller.signal)
    }
  } catch (error) {
    caughtAbort = error
  }

  assertCondition(caughtAbort === cancelReason, "abort surfaced exact user cancellation reason")
  assertCondition(cancelStore.checkpoint().afterSequence === 2, "durable cursor stayed at seq 2 on mid-write abort")
  assertCondition(cancellableStream.stats().reconnects === 0, "abort never triggered reconnect")
  assertCondition(cancellableStream.stats().bufferedBytes === 0, "decoder buffer cleared on abort")

  // Resume from the durable cursor saved before cancellation and complete remaining frames.
  const resumedStream = readResumableFrames(
    async (cursor, signal) =>
      readableStreamToAsyncIterable(
        createSyntheticBrowserReadableStream({
          records: cancelRecords,
          afterSequence: cursor.afterSequence,
          overlap: 1,
          signal,
        }),
      ),
    {
      cursor: cancelStore.checkpoint(),
      parse: String,
      maxReconnects: 2,
    },
  )
  for await (const { frame, ack } of resumedStream) {
    await cancelStore.persistAndCommit(frame, ack)
  }

  assertCondition(cancelStore.messages().length === payloads.length, "resume delivered remaining frames")
  assertCondition(cancelStore.checkpoint().afterSequence === payloads.length, "resumed cursor reached end")

  return {
    example: "browser-readable-stream",
    webStandardsOnly: true,
    backpressureWaitEnabled: hasBackpressureWait,
    directReadFramesDelivered: directDelivered.length,
    resumable: {
      committedCount: store.messages().length,
      finalCursor: store.checkpoint(),
      stats: resumableStats,
      backpressureWaitObserved,
      diagnosticEventTypes: diagnostics.map((e) => e.type),
    },
    cancellationAndResume: {
      abortedAtDurableSequence: 2,
      finalCursorAfterResume: cancelStore.checkpoint(),
      committedCountAfterResume: cancelStore.messages().length,
      cancelDiagnosticEventTypes: cancelDiagnostics.map((e) => e.type),
    },
  }
}

const isDirectRun =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  typeof process.argv[1] === "string" &&
  process.argv[1].endsWith("browser-readable-stream.mjs")

if (isDirectRun) {
  const summary = await runBrowserExample()
  console.log(JSON.stringify(summary, null, 2))
}
