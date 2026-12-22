import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js"
import { checkNextSequence } from "./sequence.js"
import {
  checkpointCursor,
  decodeFrameLine,
  isBlankLine,
  type Cursor,
  type Frame,
} from "./wire.js"

export const DEFAULT_MAX_STREAMS = 1024
export const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64

export type StreamMultiplexerOptions<T> = {
  parse: (value: unknown, stream: string) => T
  /** Maximum concurrent tracked streams (default 1024). */
  maxStreams?: number
  /** Maximum unacknowledged frames buffered per stream (default 64). */
  maxQueuedFramesPerStream?: number
  /** Optional maximum unacknowledged UTF-8 bytes buffered per stream. */
  maxQueuedBytesPerStream?: number
  /** Maximum bytes per NDJSON frame for the shared decoder. */
  maxBytes?: number
  /** Optional maximum unread bytes retained inside the shared decoder. */
  maxPendingBytes?: number
  /**
   * When true (default), frames for unseen streams auto-register at afterSequence: 0
   * up to `maxStreams`. Set false to restrict demultiplexing strictly to pre-registered streams.
   */
  allowDynamicStreams?: boolean
  /** Optional initial cursors to register upfront (e.g. when reconnecting). */
  cursors?: Iterable<Cursor>
  /**
   * Optional per-stream error hook. When omitted (default), stream sequence/parse/queue
   * errors fail the push call atomically. When provided, per-stream errors are isolated
   * to that callback while other streams continue unaffected. Wire framing/JSON errors
   * always fail closed.
   */
  onStreamError?: (stream: string, error: Error) => void
  signal?: AbortSignal
}

export type MultiplexedDelivery<T> = {
  stream: string
  frame: Frame<T>
  ack: () => Cursor
}

export type StreamSlotStats = {
  stream: string
  framesDelivered: number
  duplicatesSuppressed: number
  queuedFrames: number
  queuedBytes: number
  peakQueuedFrames: number
  peakQueuedBytes: number
  committedSequence: number
  deliveredSequence: number
}

export type MultiplexerStats = {
  activeStreams: number
  totalStreamsCreated: number
  framesDelivered: number
  duplicatesSuppressed: number
  bytesDecoded: number
  bufferedBytes: number
  peakActiveStreams: number
  peakQueuedFrames: number
}

type QueuedEntry<T> = {
  seq: number
  nextCursor: number | undefined
  bytes: number
  delivered: boolean
  delivery: MultiplexedDelivery<T>
}

type StreamSlot<T> = {
  stream: string
  active: boolean
  committedSeq: number
  committedCursor: number | undefined
  deliveredSeq: number
  deliveredCursor: number | undefined
  queue: Array<QueuedEntry<T> | undefined>
  qHead: number
  qCount: number
  unreadOffset: number
  queuedBytes: number
  framesDelivered: number
  duplicatesSuppressed: number
  peakQueuedFrames: number
  peakQueuedBytes: number
}

export type StreamMultiplexer<T> = {
  register: (cursor: Cursor) => void
  unregister: (stream: string) => boolean
  cursor: (stream: string) => Cursor | undefined
  cursors: () => Map<string, Cursor>
  push: (bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number
  finish: (onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number
  drain: (stream: string) => MultiplexedDelivery<T>[]
  ack: (stream: string, sequence?: number) => Cursor
  close: () => void
  stats: {
    (): MultiplexerStats
    (stream: string): StreamSlotStats | undefined
  }
}

/**
 * Demultiplex N concurrent independent resumable streams over a single NDJSON
 * byte transport with isolated cursors, bounded per-stream queues, and O(1)
 * stream routing.
 */
export function createStreamMultiplexer<T>(
  options: StreamMultiplexerOptions<T>,
): StreamMultiplexer<T> {
  if (!options || typeof options !== "object" || typeof options.parse !== "function") {
    throw new ChatProtocolError("Invalid multiplexer options")
  }
  const {
    parse,
    maxStreams = DEFAULT_MAX_STREAMS,
    maxQueuedFramesPerStream = DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM,
    maxQueuedBytesPerStream,
    maxBytes,
    maxPendingBytes,
    allowDynamicStreams = true,
    cursors: initialCursors,
    onStreamError,
    signal,
  } = options

  signal?.throwIfAborted()
  if (!Number.isSafeInteger(maxStreams) || maxStreams < 1) {
    throw new ChatProtocolError("Invalid maxStreams limit")
  }
  if (!Number.isSafeInteger(maxQueuedFramesPerStream) || maxQueuedFramesPerStream < 1) {
    throw new ChatProtocolError("Invalid per-stream frame queue limit")
  }
  if (
    maxQueuedBytesPerStream !== undefined &&
    (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)
  ) {
    throw new ChatProtocolError("Invalid per-stream byte queue limit")
  }

  let decoder: ChatNdjsonDecoder | undefined = new ChatNdjsonDecoder(maxBytes, maxPendingBytes)
  let closedBytesDecoded = 0
  const slots = new Map<string, StreamSlot<T>>()
  let finished = false
  let closed = false
  let processing = false
  let totalStreamsCreated = 0
  let totalFramesDelivered = 0
  let totalDuplicatesSuppressed = 0
  let peakActiveStreams = 0
  let peakQueuedFrames = 0

  function releaseDecoder(): void {
    if (decoder !== undefined) {
      closedBytesDecoded = decoder.decodedBytes
      decoder = undefined
    }
  }

  function makeSlot(cursor: Cursor): StreamSlot<T> {
    const checked = checkpointCursor(cursor)
    const initialCap = Math.min(maxQueuedFramesPerStream, 16)
    return {
      stream: checked.stream,
      active: true,
      committedSeq: checked.afterSequence,
      committedCursor: checked.cursor,
      deliveredSeq: checked.afterSequence,
      deliveredCursor: checked.cursor,
      queue: new Array(initialCap),
      qHead: 0,
      qCount: 0,
      unreadOffset: 0,
      queuedBytes: 0,
      framesDelivered: 0,
      duplicatesSuppressed: 0,
      peakQueuedFrames: 0,
      peakQueuedBytes: 0,
    }
  }

  function register(cursor: Cursor): void {
    signal?.throwIfAborted()
    if (closed) throw new ChatProtocolError("Multiplexer closed")
    const checked = checkpointCursor(cursor)
    if (slots.has(checked.stream)) {
      throw new ChatProtocolError("Stream already registered")
    }
    if (slots.size >= maxStreams) {
      throw new ChatProtocolError("Too many streams")
    }
    slots.set(checked.stream, makeSlot(checked))
    totalStreamsCreated++
    if (slots.size > peakActiveStreams) peakActiveStreams = slots.size
  }

  if (initialCursors !== undefined) {
    for (const c of initialCursors) register(c)
  }

  function unregister(stream: string): boolean {
    const slot = slots.get(stream)
    if (!slot) return false
    slot.active = false
    slot.queue.length = 0
    slot.qHead = 0
    slot.qCount = 0
    slot.unreadOffset = 0
    slot.queuedBytes = 0
    return slots.delete(stream)
  }

  function formatCursor(stream: string, seq: number, cur: number | undefined): Cursor {
    return cur === undefined ? { stream, afterSequence: seq } : { stream, afterSequence: seq, cursor: cur }
  }

  function cursor(stream: string): Cursor | undefined {
    const slot = slots.get(stream)
    if (!slot) return undefined
    return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor)
  }

  function cursors(): Map<string, Cursor> {
    const result = new Map<string, Cursor>()
    for (const [name, slot] of slots) {
      result.set(name, formatCursor(name, slot.committedSeq, slot.committedCursor))
    }
    return result
  }

  function ackEntry(slot: StreamSlot<T>, seq: number, nextCursor: number | undefined): Cursor {
    if (seq > slot.committedSeq) {
      signal?.throwIfAborted()
      if (closed || !slot.active || seq !== slot.committedSeq + 1 || slot.qCount === 0) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream")
      }
      const headEntry = slot.queue[slot.qHead]!
      slot.queue[slot.qHead] = undefined
      slot.qHead = (slot.qHead + 1) % slot.queue.length
      slot.qCount--
      if (slot.unreadOffset > 0) slot.unreadOffset--
      slot.queuedBytes -= headEntry.bytes
      slot.committedSeq = seq
      slot.committedCursor = nextCursor
    }
    return formatCursor(slot.stream, seq, nextCursor)
  }

  function enqueueSlot(slot: StreamSlot<T>, entry: QueuedEntry<T>): void {
    if (slot.qCount === slot.queue.length && slot.queue.length < maxQueuedFramesPerStream) {
      const nextCap = Math.min(maxQueuedFramesPerStream, slot.queue.length * 2)
      const nextQueue = new Array<QueuedEntry<T> | undefined>(nextCap)
      const oldCap = slot.queue.length
      for (let i = 0; i < slot.qCount; i++) {
        nextQueue[i] = slot.queue[(slot.qHead + i) % oldCap]
      }
      slot.queue = nextQueue
      slot.qHead = 0
    }
    const tail = (slot.qHead + slot.qCount) % slot.queue.length
    slot.queue[tail] = entry
    slot.qCount++
    slot.queuedBytes += entry.bytes
    if (slot.qCount > slot.peakQueuedFrames) {
      slot.peakQueuedFrames = slot.qCount
      if (slot.qCount > peakQueuedFrames) peakQueuedFrames = slot.qCount
    }
    if (slot.queuedBytes > slot.peakQueuedBytes) {
      slot.peakQueuedBytes = slot.queuedBytes
    }
  }

  function processLines(
    final: boolean,
    bytes: Uint8Array | undefined,
    onFrame?: (delivery: MultiplexedDelivery<T>) => void,
  ): number {
    signal?.throwIfAborted()
    if (processing) throw new ChatProtocolError("Reentrant multiplexer push is not allowed")
    if (closed || finished || decoder === undefined) throw new ChatProtocolError("Multiplexer closed")
    const activeDecoder = decoder
    processing = true
    finished = true
    let accepted = 0

    try {
      if (!final) activeDecoder.enqueue(bytes!)
      let line: string | undefined
      while (!closed && (line = activeDecoder.nextLine(final)) !== undefined) {
        if (isBlankLine(line)) continue
        signal?.throwIfAborted()
        if (closed) break
        const lineBytes = activeDecoder.lastLineBytes
        const raw = decodeFrameLine(line)
        const { stream, sequence, cursor: rawCursor, data } = raw

        let slot = slots.get(stream)
        let isNewSlot = false
        if (!slot) {
          if (!allowDynamicStreams) {
            const err = new ChatProtocolError("Unknown stream")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          if (slots.size >= maxStreams) {
            const err = new ChatProtocolError("Too many streams")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          isNewSlot = true
        }

        const prevSeq = slot ? slot.deliveredSeq : 0
        const prevCursor = slot ? slot.deliveredCursor : undefined

        let effectiveCursor: number
        let parsed: T
        try {
          effectiveCursor = checkNextSequence(sequence, rawCursor, prevSeq, prevCursor)
          if (effectiveCursor === -1) {
            if (slot) slot.duplicatesSuppressed++
            totalDuplicatesSuppressed++
            continue
          }
          if (slot) {
            if (slot.qCount >= maxQueuedFramesPerStream) {
              throw new ChatProtocolError("Too many unacknowledged frames")
            }
            if (
              maxQueuedBytesPerStream !== undefined &&
              slot.queuedBytes + lineBytes > maxQueuedBytesPerStream
            ) {
              throw new ChatProtocolError("Too many unacknowledged bytes")
            }
          } else if (maxQueuedBytesPerStream !== undefined && lineBytes > maxQueuedBytesPerStream) {
            throw new ChatProtocolError("Too many unacknowledged bytes")
          }
          parsed = parse(data, stream)
        } catch (err) {
          if (onStreamError) {
            onStreamError(stream, err instanceof Error ? err : new Error(String(err)))
            continue
          }
          throw err
        }

        // Re-verify open state, signal, slot identity, and capacity after user `parse` callback.
        signal?.throwIfAborted()
        if (closed) throw new ChatProtocolError("Multiplexer closed")

        const currentSlot = slots.get(stream)
        if (isNewSlot) {
          if (currentSlot !== undefined) {
            const err = new ChatProtocolError("Stream state changed during parse")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          if (slots.size >= maxStreams) {
            const err = new ChatProtocolError("Too many streams")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          slot = makeSlot({ stream, afterSequence: 0 })
          slots.set(stream, slot)
          totalStreamsCreated++
          if (slots.size > peakActiveStreams) peakActiveStreams = slots.size
        } else {
          if (currentSlot !== slot || !slot!.active) {
            const err = new ChatProtocolError("Stream state changed during parse")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          if (slot!.qCount >= maxQueuedFramesPerStream) {
            const err = new ChatProtocolError("Too many unacknowledged frames")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          if (
            maxQueuedBytesPerStream !== undefined &&
            slot!.queuedBytes + lineBytes > maxQueuedBytesPerStream
          ) {
            const err = new ChatProtocolError("Too many unacknowledged bytes")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
        }

        const target = slot!
        const nextCursor =
          rawCursor !== undefined || target.deliveredCursor !== undefined
            ? effectiveCursor
            : undefined
        const frame: Frame<T> =
          rawCursor !== undefined
            ? { stream, sequence, cursor: rawCursor, data: parsed }
            : { stream, sequence, data: parsed }
        const delivery: MultiplexedDelivery<T> = {
          stream,
          frame,
          ack: () => ackEntry(target, sequence, nextCursor),
        }
        const entry: QueuedEntry<T> = {
          seq: sequence,
          nextCursor,
          bytes: lineBytes,
          delivered: onFrame !== undefined,
          delivery,
        }

        target.deliveredSeq = sequence
        target.deliveredCursor = nextCursor
        enqueueSlot(target, entry)
        target.framesDelivered++
        totalFramesDelivered++
        accepted++

        if (onFrame !== undefined) {
          if (target.unreadOffset === target.qCount - 1) target.unreadOffset = target.qCount
          signal?.throwIfAborted()
          onFrame(delivery)
        }
      }

      if (!final && !closed) finished = false
      if (final) releaseDecoder()
      return accepted
    } finally {
      processing = false
      if (closed) releaseDecoder()
    }
  }

  function push(bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void): number {
    return processLines(false, bytes, onFrame)
  }

  function finish(onFrame?: (delivery: MultiplexedDelivery<T>) => void): number {
    return processLines(true, undefined, onFrame)
  }

  function drain(stream: string): MultiplexedDelivery<T>[] {
    signal?.throwIfAborted()
    if (closed) return []
    const slot = slots.get(stream)
    if (!slot || !slot.active || slot.unreadOffset >= slot.qCount) return []
    const out: MultiplexedDelivery<T>[] = []
    const cap = slot.queue.length
    for (let i = slot.unreadOffset; i < slot.qCount; i++) {
      const entry = slot.queue[(slot.qHead + i) % cap]!
      if (!entry.delivered) {
        entry.delivered = true
        out.push(entry.delivery)
      }
    }
    slot.unreadOffset = slot.qCount
    return out
  }

  function ack(stream: string, sequence?: number): Cursor {
    signal?.throwIfAborted()
    const slot = slots.get(stream)
    if (!slot) throw new ChatProtocolError("Unknown stream")
    if (sequence !== undefined) {
      if (!Number.isSafeInteger(sequence) || sequence < 1) {
        throw new ChatProtocolError("Invalid sequence")
      }
      if (sequence === slot.committedSeq) {
        return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor)
      }
      if (sequence < slot.committedSeq) {
        throw new ChatProtocolError("Sequence already acknowledged")
      }
      if (slot.qCount === 0 || slot.queue[slot.qHead]!.seq !== sequence) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream")
      }
    }
    if (slot.qCount === 0) {
      throw new ChatProtocolError("No unacknowledged frames for stream")
    }
    const head = slot.queue[slot.qHead]!
    return ackEntry(slot, head.seq, head.nextCursor)
  }

  function close(): void {
    closed = true
    finished = true
    releaseDecoder()
    for (const slot of slots.values()) {
      slot.active = false
      slot.queue.length = 0
      slot.qHead = 0
      slot.qCount = 0
      slot.unreadOffset = 0
      slot.queuedBytes = 0
    }
  }

  function stats(): MultiplexerStats
  function stats(stream: string): StreamSlotStats | undefined
  function stats(stream?: string): MultiplexerStats | StreamSlotStats | undefined {
    if (stream !== undefined) {
      const slot = slots.get(stream)
      if (!slot) return undefined
      return {
        stream: slot.stream,
        framesDelivered: slot.framesDelivered,
        duplicatesSuppressed: slot.duplicatesSuppressed,
        queuedFrames: slot.qCount,
        queuedBytes: slot.queuedBytes,
        peakQueuedFrames: slot.peakQueuedFrames,
        peakQueuedBytes: slot.peakQueuedBytes,
        committedSequence: slot.committedSeq,
        deliveredSequence: slot.deliveredSeq,
      }
    }
    let activeCount = 0
    for (const slot of slots.values()) {
      if (slot.active) activeCount++
    }
    return {
      activeStreams: activeCount,
      totalStreamsCreated,
      framesDelivered: totalFramesDelivered,
      duplicatesSuppressed: totalDuplicatesSuppressed,
      bytesDecoded: decoder ? decoder.decodedBytes : closedBytesDecoded,
      bufferedBytes: decoder ? decoder.bufferedBytes : 0,
      peakActiveStreams,
      peakQueuedFrames,
    }
  }

  return {
    register,
    unregister,
    cursor,
    cursors,
    push,
    finish,
    drain,
    ack,
    close,
    stats,
  }
}
