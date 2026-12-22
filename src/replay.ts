import { ChatProtocolError } from "./decoder.js"
import { checkNextSequence } from "./sequence.js"
import {
  checkpointCursor,
  decodeFrameLine,
  encodeLineUtf8,
  serializeFrameLine,
  type Cursor,
  type Frame,
} from "./wire.js"

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true })

export const DEFAULT_REPLAY_MAX_FRAMES = 1024

export type ReplayBufferOptions = {
  stream: string
  /** Maximum number of frames retained in the ring buffer (default 1024). */
  maxFrames?: number
  /** Optional maximum total encoded UTF-8 bytes retained in the ring buffer. */
  maxBytes?: number
}

export type ReplayEntry<T> = {
  frame: Frame<T>
  encoded: Uint8Array
  bytes: number
}

export type ReplayResult<T> = {
  /** Ordered detached frame snapshots with `sequence > afterSequence`, or empty when `gap` is true or caught up. */
  frames: Frame<T>[]
  /** Detached NDJSON byte copies matching `frames`. */
  encoded: Uint8Array[]
  /** True when requested history is unavailable (evicted or cursor ahead of buffer). */
  gap: boolean
  /** Lowest sequence number currently retained (0 when buffer is empty). */
  earliestSequence: number
  /** Highest sequence number appended so far (0 when buffer is empty). */
  latestSequence: number
}

export type ReplayBufferStats = {
  stream: string
  size: number
  maxFrames: number
  bytes: number
  maxBytes: number | undefined
  totalAppended: number
  totalEvicted: number
  evictedBefore: number
  latestSequence: number
  peakFrames: number
  peakBytes: number
}

export type ReplayBuffer<T> = {
  readonly size: number
  append: (data: T, cursor?: number) => ReplayEntry<T>
  replayAfter: (afterSequence: number | Cursor) => ReplayResult<T>
  latestCursor: () => Cursor
  /**
   * Returns 0 when no frames have been evicted. Once eviction occurs, returns
   * the first retained sequence number (all sequences strictly less than this
   * value have been evicted).
   */
  evictedBefore: () => number
  stats: () => ReplayBufferStats
}

type StoredSlot = {
  encoded: Uint8Array
  bytes: number
}

/**
 * Bounded O(1) circular ring-buffer replay log for a single stream.
 * Retains only private pre-encoded NDJSON bytes and returns detached decoded
 * snapshots and byte copies so host mutations never corrupt retained history.
 */
export function createReplayBuffer<T>(options: ReplayBufferOptions): ReplayBuffer<T> {
  if (!options || typeof options !== "object" || typeof options.stream !== "string" || !options.stream) {
    throw new ChatProtocolError("Invalid replay buffer stream")
  }
  const { stream, maxFrames = DEFAULT_REPLAY_MAX_FRAMES, maxBytes } = options
  if (!Number.isSafeInteger(maxFrames) || maxFrames < 1) {
    throw new ChatProtocolError("Invalid replay buffer frame limit")
  }
  if (maxBytes !== undefined && (!Number.isSafeInteger(maxBytes) || maxBytes < 1)) {
    throw new ChatProtocolError("Invalid replay buffer byte limit")
  }

  let slots: Array<StoredSlot | undefined> = new Array(Math.min(maxFrames, 64))
  let head = 0
  let count = 0
  let totalBytes = 0
  let latestSeq = 0
  let lastCursor: number | undefined = undefined
  let totalAppended = 0
  let totalEvicted = 0
  let peakFrames = 0
  let peakBytes = 0
  let appending = false

  function evictOldest(): void {
    const oldest = slots[head]
    slots[head] = undefined
    head = (head + 1) % slots.length
    count--
    totalEvicted++
    if (oldest !== undefined) totalBytes -= oldest.bytes
  }

  function growIfNeeded(): void {
    if (count < slots.length || slots.length >= maxFrames) return
    const nextCap = Math.min(maxFrames, slots.length * 2)
    const nextSlots = new Array<StoredSlot | undefined>(nextCap)
    const oldCap = slots.length
    for (let i = 0; i < count; i++) {
      nextSlots[i] = slots[(head + i) % oldCap]
    }
    slots = nextSlots
    head = 0
  }

  function append(data: T, cursor?: number): ReplayEntry<T> {
    if (appending) {
      throw new ChatProtocolError("Reentrant replay buffer append is not allowed")
    }
    appending = true
    try {
      const nextSeq = latestSeq + 1
      const effectiveCursor = checkNextSequence(nextSeq, cursor, latestSeq, lastCursor)
      const frame: Frame<T> =
        cursor === undefined
          ? { stream, sequence: nextSeq, data }
          : { stream, sequence: nextSeq, cursor, data }
      const json = serializeFrameLine(frame)
      const privateEncoded = encodeLineUtf8(json)
      const bytes = privateEncoded.byteLength
      if (maxBytes !== undefined && bytes > maxBytes) {
        throw new ChatProtocolError("Replay frame exceeds maxBytes")
      }

      if (count === maxFrames) evictOldest()
      while (maxBytes !== undefined && count > 0 && totalBytes + bytes > maxBytes) {
        evictOldest()
      }
      growIfNeeded()

      const tail = (head + count) % slots.length
      slots[tail] = { encoded: privateEncoded, bytes }
      count++
      totalBytes += bytes
      latestSeq = nextSeq
      if (cursor !== undefined || lastCursor !== undefined) {
        lastCursor = effectiveCursor
      }
      totalAppended++
      if (count > peakFrames) peakFrames = count
      if (totalBytes > peakBytes) peakBytes = totalBytes

      return {
        frame: decodeFrameLine(json) as Frame<T>,
        encoded: privateEncoded.slice(),
        bytes,
      }
    } finally {
      appending = false
    }
  }

  function replayAfter(after: number | Cursor): ReplayResult<T> {
    let afterSequence: number
    if (typeof after === "object" && after !== null) {
      const checked = checkpointCursor(after)
      if (checked.stream !== stream) throw new ChatProtocolError("Wrong stream")
      afterSequence = checked.afterSequence
    } else if (typeof after === "number" && Number.isSafeInteger(after) && after >= 0) {
      afterSequence = after
    } else {
      throw new ChatProtocolError("Invalid cursor")
    }

    const earliestSequence = count === 0 ? 0 : totalEvicted + 1
    if (latestSeq === 0) {
      return {
        frames: [],
        encoded: [],
        gap: afterSequence > 0,
        earliestSequence: 0,
        latestSequence: 0,
      }
    }
    if (afterSequence > latestSeq) {
      return {
        frames: [],
        encoded: [],
        gap: true,
        earliestSequence,
        latestSequence: latestSeq,
      }
    }
    if (afterSequence === latestSeq) {
      return {
        frames: [],
        encoded: [],
        gap: false,
        earliestSequence,
        latestSequence: latestSeq,
      }
    }
    if (totalEvicted > 0 && afterSequence < totalEvicted) {
      return {
        frames: [],
        encoded: [],
        gap: true,
        earliestSequence,
        latestSequence: latestSeq,
      }
    }

    const startOffset = afterSequence - totalEvicted
    const n = latestSeq - afterSequence
    const frames = new Array<Frame<T>>(n)
    const encoded = new Array<Uint8Array>(n)
    const cap = slots.length
    for (let i = 0; i < n; i++) {
      const entry = slots[(head + startOffset + i) % cap]!
      const line = UTF8_DECODER.decode(entry.encoded.subarray(0, entry.bytes - 1))
      frames[i] = decodeFrameLine(line) as Frame<T>
      encoded[i] = entry.encoded.slice()
    }
    return {
      frames,
      encoded,
      gap: false,
      earliestSequence,
      latestSequence: latestSeq,
    }
  }

  function latestCursor(): Cursor {
    return lastCursor === undefined
      ? { stream, afterSequence: latestSeq }
      : { stream, afterSequence: latestSeq, cursor: lastCursor }
  }

  function evictedBefore(): number {
    return totalEvicted === 0 ? 0 : totalEvicted + 1
  }

  function stats(): ReplayBufferStats {
    return {
      stream,
      size: count,
      maxFrames,
      bytes: totalBytes,
      maxBytes,
      totalAppended,
      totalEvicted,
      evictedBefore: evictedBefore(),
      latestSequence: latestSeq,
      peakFrames,
      peakBytes,
    }
  }

  return {
    get size() {
      return count
    },
    append,
    replayAfter,
    latestCursor,
    evictedBefore,
    stats,
  }
}
