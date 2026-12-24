import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js"
import { ReplayWindowExpiredError } from "./sequence.js"
import { checkpointCursor, decodeFrameLine, encodeLineUtf8, isEpoch, isStreamEnd, serializeFrameLine, type Cursor, type Frame } from "./wire.js"

export type { Cursor, Frame } from "./wire.js"

export type MemoryTransportFault = {
  stream: string
  sequence: number
  /** "silence" sends nothing more and stays open. "close" ends the input cleanly before this frame. */
  type: "disconnect" | "duplicate" | "out-of-order" | "drop" | "stale-cursor" |
    "oversized" | "invalid-utf8" | "malformed-json" | "silence" | "close"
  /** Cut position for a disconnect, or minimum line size for an oversized frame. */
  bytes?: number
}

export type MemoryTransportOptions<T> = {
  /** Synthetic frames in sequence order within each stream. Snapshotted on creation. */
  frames: Iterable<Frame<T>>
  seed?: number
  split?: "1byte" | "mid-utf8" | "random" | "fixed"
  /** Maximum chunk size (default 16 KiB). */
  chunkBytes?: number
  blankLines?: boolean
  /** Number of already committed frames to replay, if retained. */
  replayOverlap?: number
  /** Retain the last N frames per stream. Older checkpoints require a snapshot. */
  replayWindowFrames?: number
  /** One-shot faults in occurrence order. Multiple disconnects at a sequence are allowed. */
  faults?: Iterable<MemoryTransportFault>
  /** Identity of this run. It goes on every frame, and a cursor from another run is refused. */
  epoch?: string
  /** Simulated delay per emitted chunk, measured independently in stats(). */
  networkDelayMs?: number
}

export type MemoryTransportStats = {
  connections: number
  chunksSent: number
  bytesSent: number
  faultsInjected: number
  disconnects: number
  networkWaitMs: number
}

export type MemoryTransport = {
  open: (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array>
  connect: (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array>
  openMultiplexed: (cursors: Iterable<Cursor>, signal?: AbortSignal) => AsyncIterable<Uint8Array>
  stats: () => MemoryTransportStats
}

const SILENCE = new Uint8Array(0)

type RecordLine = { sequence: number; bytes: Uint8Array; ended: boolean; faults?: MemoryTransportFault[] }

function invalid(message: string): never {
  throw new ChatProtocolError(message, "INVALID_OPTIONS")
}

function networkDelay(ms: number, signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    signal?.throwIfAborted()
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort)
      resolve()
    }, ms)
    function abort() {
      clearTimeout(timer)
      reject(signal!.reason)
    }
    signal?.addEventListener("abort", abort, { once: true })
  })
}

/** Never resolves. A real socket that lost its peer behaves like this until someone aborts it. */
function silence(signal?: AbortSignal) {
  return new Promise<never>((_, reject) => {
    signal?.throwIfAborted()
    signal?.addEventListener("abort", () => reject(signal.reason), { once: true })
  })
}

/** Deterministic test fixture, not a production transport or an authorization boundary. */
export function createMemoryTransport<T>(options: MemoryTransportOptions<T>): MemoryTransport {
  const {
    frames, seed = 1, split = "fixed", chunkBytes = 16 * 1024, blankLines = false,
    replayOverlap = 0, replayWindowFrames, networkDelayMs = 0, faults = [], epoch,
  } = options
  if (!Number.isSafeInteger(seed) || !["1byte", "mid-utf8", "random", "fixed"].includes(split) ||
      !Number.isSafeInteger(chunkBytes) || chunkBytes < 1 ||
      !Number.isSafeInteger(replayOverlap) || replayOverlap < 0 ||
      (replayWindowFrames !== undefined && (!Number.isSafeInteger(replayWindowFrames) || replayWindowFrames < 1)) ||
      !Number.isFinite(networkDelayMs) || networkDelayMs < 0 || (epoch !== undefined && !isEpoch(epoch))) {
    invalid("Invalid memory transport settings")
  }
  let state = seed >>> 0
  function random(limit: number) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0
    return 1 + Math.floor((state / 0x100000000) * limit)
  }

  const stats: MemoryTransportStats = {
    connections: 0, chunksSent: 0, bytesSent: 0, faultsInjected: 0, disconnects: 0, networkWaitMs: 0,
  }
  const logs = new Map<string, RecordLine[]>()
  // Capture the serialized envelope, not mutable fields from the caller's object.
  for (const frame of frames) {
    const line = serializeFrameLine(epoch === undefined ? frame : { ...frame, epoch })
    const { stream, sequence, end } = decodeFrameLine(line)
    let log = logs.get(stream)
    if (!log) {
      log = []
      logs.set(stream, log)
    }
    if (log.length && sequence !== log[log.length - 1].sequence + 1) {
      invalid("Expected a consecutive memory transport log; use faults for gaps and duplicates")
    }
    log.push({ sequence, bytes: encodeLineUtf8(line), ended: isStreamEnd(end) })
  }
  for (const fault of faults) {
    const log = logs.get(fault.stream)
    const index = log ? fault.sequence - log[0].sequence : -1
    const record = log?.[index]
    if (!record || !Number.isSafeInteger(fault.sequence) ||
        (fault.type === "out-of-order" && !log?.[index + 1]) ||
        (fault.bytes !== undefined && (!Number.isSafeInteger(fault.bytes) || fault.bytes < 1)) ||
        !["disconnect", "duplicate", "out-of-order", "drop", "stale-cursor", "oversized",
          "invalid-utf8", "malformed-json", "silence", "close"].includes(fault.type)) {
      invalid("Invalid memory transport fault")
    }
    record.faults ??= []
    record.faults.push({ ...fault })
  }
  if (replayWindowFrames !== undefined) {
    for (const [stream, log] of logs) logs.set(stream, log.slice(-replayWindowFrames))
  }

  function* records(cursors: Iterable<Cursor>) {
    const active = []
    const seen = new Set<string>()
    for (const initial of cursors) {
      const { stream, afterSequence, epoch: run } = checkpointCursor(initial)
      if (seen.has(stream)) invalid("Duplicate stream cursor")
      seen.add(stream)
      const log = logs.get(stream)
      if (!log) continue
      const earliestSequence = log[0].sequence
      const latestSequence = log[log.length - 1].sequence
      const reason = epoch !== undefined && run !== undefined && run !== epoch ? "epoch"
        : afterSequence < earliestSequence - 1 ? "evicted" : afterSequence > latestSequence ? "ahead" : undefined
      if (reason !== undefined) {
        throw new ReplayWindowExpiredError({
          stream, requestedAfterSequence: afterSequence, earliestSequence, latestSequence, reason, ...(epoch !== undefined && { epoch }),
        })
      }
      // A client that resumes exactly at the end gets the last frame again, so that it learns the end.
      const overlap = afterSequence === latestSequence && log[log.length - 1].ended ? Math.max(1, replayOverlap) : replayOverlap
      active.push({ log, index: Math.max(0, afterSequence - earliestSequence + 1 - overlap) })
    }
    // Round-robin interleaving preserves the order of each individual log.
    while (active.length) {
      for (let i = 0; i < active.length;) {
        const lane = active[i]
        if (lane.index >= lane.log.length) {
          active.splice(i, 1)
          continue
        }
        i++
        const record = lane.log[lane.index++]
        const fault = record.faults?.shift()
        if (fault) stats.faultsInjected++
        let bytes = record.bytes
        if (blankLines) yield Uint8Array.of(10, 32, 13, 10)
        switch (fault?.type) {
          case "drop": continue
          case "silence": yield SILENCE; break
          case "close": return
          case "duplicate": yield bytes; break
          case "out-of-order": yield lane.log[lane.index++].bytes; break
          case "disconnect": {
            const cut = Math.min(fault.bytes ?? random(bytes.length - 2), bytes.length - 2)
            yield bytes.subarray(0, cut)
            stats.disconnects++
            throw new Error("Simulated mid-frame disconnect")
          }
          case "stale-cursor": {
            const raw = decodeFrameLine(new TextDecoder().decode(bytes))
            bytes = encodeLineUtf8(JSON.stringify({ ...raw, cursor: record.sequence === 1 ? 0 : 1 }))
            break
          }
          case "oversized": {
            const length = Math.max(bytes.length, (fault.bytes ?? CHAT_STREAM_MAX_FRAME_BYTES + 1) + 1)
            const padded = new Uint8Array(length).fill(32)
            padded.set(bytes, length - bytes.length)
            bytes = padded
            break
          }
          case "invalid-utf8": bytes = Uint8Array.of(255, 10); break
          case "malformed-json": bytes = Uint8Array.of(123, 10); break
        }
        yield bytes
      }
    }
  }

  async function* openMultiplexed(cursors: Iterable<Cursor>, signal?: AbortSignal) {
    signal?.throwIfAborted()
    stats.connections++
    for (const bytes of records(cursors)) {
      if (bytes === SILENCE) await silence(signal)
      for (let start = 0; start < bytes.length;) {
        signal?.throwIfAborted()
        let end = Math.min(start + chunkBytes, bytes.length)
        if (split === "1byte") end = start + 1
        else if (split === "random") end = start + random(end - start)
        else if (split === "mid-utf8") {
          for (let i = start + 1; i < end; i++) {
            if ((bytes[i] & 0xc0) === 0x80) { end = i; break }
          }
        }
        if (networkDelayMs > 0) {
          const before = performance.now()
          try { await networkDelay(networkDelayMs, signal) }
          finally { stats.networkWaitMs += performance.now() - before }
          signal?.throwIfAborted()
        }
        stats.chunksSent++
        stats.bytesSent += end - start
        yield bytes.slice(start, end)
        start = end
      }
    }
  }

  function open(cursor: Cursor, signal?: AbortSignal) {
    return openMultiplexed([cursor], signal)
  }
  return { connect: open, open, openMultiplexed, stats: () => ({ ...stats }) }
}
