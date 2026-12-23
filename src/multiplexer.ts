import { ChatNdjsonDecoder, ChatProtocolError, type ChatErrorCode } from "./decoder.js"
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

function isTerminalMultiplexerError(err: unknown): boolean {
  if (!(err instanceof ChatProtocolError)) return false
  switch (err.code as ChatErrorCode) {
    case "DECODER_FAILED":
    case "FRAME_BYTE_LIMIT":
    case "INVALID_UTF8":
    case "INVALID_JSON":
    case "INVALID_FRAME":
    case "READER_CLOSED":
      return true
    default:
      return false
  }
}

export type MultiplexerDiagnosticEvent = {
  type: "cancelled" | "cancelled_frame_dropped"
  stream: string
}

export type StreamMultiplexerOptions<T> = {
  parse: (value: unknown, stream: string) => T
  /** Maximum concurrent tracked streams (default 1024). */
  maxStreams?: number
  /** FIFO tombstones for late frames. Defaults to max(4096, 4 * maxStreams). */
  maxCancelledStreams?: number
  onDiagnostic?: (event: MultiplexerDiagnosticEvent) => void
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
   * Optional per-stream error hook. When omitted (default):
   * - Transient queue backpressure (`QUEUE_FRAME_LIMIT`, or `QUEUE_BYTE_LIMIT` where
   *   `lineBytes <= maxQueuedBytesPerStream`) retains the blocked frame in a bounded
   *   1-line stash ahead of unread decoder bytes; drain/ack (or cancel) the full stream
   *   and call `push(new Uint8Array(0), onFrame)` (or push the next bytes / `finish()`)
   *   to resume in wire order.
   * - `PENDING_BYTE_LIMIT` / `PENDING_CHUNK_LIMIT` reject the chunk without modifying
   *   buffered decoder state.
   * - Non-backpressure per-stream errors (`STREAM_LIMIT`, `UNKNOWN_STREAM`, oversized
   *   `QUEUE_BYTE_LIMIT`, sequence/parse errors) consume the offending line without
   *   closing the multiplexer; reconnect/replay from committed `cursors()` if a multi-frame
   *   batch failed mid-chunk, or supply `onStreamError` to isolate per-stream errors while
   *   sibling streams continue unaffected.
   * - Wire framing/JSON errors (`INVALID_UTF8`, `FRAME_BYTE_LIMIT`, `DECODER_FAILED`,
   *   `INVALID_JSON`, `INVALID_FRAME`), `close()`, and mux-level `AbortSignal` aborts
   *   always fail closed and release buffered decoder bytes immediately.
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
  /** Aggregate bytes across all active streams, excluding line delimiters. */
  queuedBytes: number
  peakQueuedBytes: number
  cancelledStreams: number
  cancelledFramesDropped: number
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
  detach?: () => void
  cancellation?: { reason: unknown }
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
  register: (cursor: Cursor, options?: { signal?: AbortSignal }) => void
  cancel: (stream: string, reason?: unknown) => boolean
  isCancelled: (stream: string) => boolean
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
    throw new ChatProtocolError("Invalid multiplexer options", "INVALID_OPTIONS")
  }
  const {
    parse,
    maxStreams = DEFAULT_MAX_STREAMS,
    maxCancelledStreams = Math.max(maxStreams * 4, 4096),
    onDiagnostic,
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
    throw new ChatProtocolError("Invalid maxStreams limit", "INVALID_OPTIONS")
  }
  if (!Number.isSafeInteger(maxCancelledStreams) || maxCancelledStreams < 1) {
    throw new ChatProtocolError("Invalid maxCancelledStreams limit", "INVALID_OPTIONS")
  }
  if (!Number.isSafeInteger(maxQueuedFramesPerStream) || maxQueuedFramesPerStream < 1) {
    throw new ChatProtocolError("Invalid per-stream frame queue limit", "INVALID_OPTIONS")
  }
  if (
    maxQueuedBytesPerStream !== undefined &&
    (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)
  ) {
    throw new ChatProtocolError("Invalid per-stream byte queue limit", "INVALID_OPTIONS")
  }

  let decoder: ChatNdjsonDecoder | undefined = new ChatNdjsonDecoder(maxBytes, maxPendingBytes)
  let deferredLine: string | undefined
  let deferredLineBytes = 0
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
  let queuedBytes = 0
  let peakQueuedBytes = 0
  let cancelledStreams = 0
  let cancelledFramesDropped = 0
  let slotMutationEpoch = 0
  const cancelled = new Set<string>()
  let detachMuxSignal: (() => void) | undefined

  function emit(type: MultiplexerDiagnosticEvent["type"], stream: string) {
    try { onDiagnostic?.({ type, stream }) } catch { /* observer only */ }
  }

  function dropCancelledFrame(stream: string) {
    cancelledFramesDropped++
    emit("cancelled_frame_dropped", stream)
  }

  function releaseDecoder(): void {
    deferredLine = undefined
    deferredLineBytes = 0
    detachMuxSignal?.()
    if (decoder !== undefined) {
      closedBytesDecoded = decoder.decodedBytes
      decoder = undefined
    }
  }

  function onMuxAbort(): void {
    finished = true
    slotMutationEpoch++
    releaseDecoder()
    for (const slot of slots.values()) releaseSlot(slot)
  }

  function checkSignal(): void {
    if (signal?.aborted) {
      onMuxAbort()
      signal.throwIfAborted()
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

  function register(cursor: Cursor, options?: { signal?: AbortSignal }): void {
    checkSignal()
    if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    const checked = checkpointCursor(cursor)
    if (slots.has(checked.stream)) {
      throw new ChatProtocolError("Stream already registered", "INVALID_OPTIONS")
    }
    if (slots.size >= maxStreams) {
      throw new ChatProtocolError("Too many streams", "STREAM_LIMIT")
    }
    const slot = makeSlot(checked)
    const local = options?.signal
    cancelled.delete(slot.stream)
    slots.set(slot.stream, slot)
    slotMutationEpoch++
    totalStreamsCreated++
    if (slots.size > peakActiveStreams) peakActiveStreams = slots.size
    if (local) {
      const onAbort = () => cancel(slot.stream, local.reason)
      if (local.aborted) onAbort()
      else {
        local.addEventListener("abort", onAbort, { once: true })
        slot.detach = () => local.removeEventListener("abort", onAbort)
      }
    }
  }

  if (initialCursors !== undefined) {
    try {
      for (const c of initialCursors) register(c)
    } catch (err) {
      close()
      throw err
    }
  }
  if (signal) {
    checkSignal()
    signal.addEventListener("abort", onMuxAbort, { once: true })
    detachMuxSignal = () => {
      signal.removeEventListener("abort", onMuxAbort)
      detachMuxSignal = undefined
    }
  }

  function releaseSlot(slot: StreamSlot<T>) {
    slot.detach?.()
    slot.detach = undefined
    queuedBytes -= slot.queuedBytes
    slot.active = false
    slot.queue.length = 0
    slot.qHead = 0
    slot.qCount = 0
    slot.unreadOffset = 0
    slot.queuedBytes = 0
  }

  function unregister(stream: string): boolean {
    const slot = slots.get(stream)
    if (!slot) return false
    releaseSlot(slot)
    slotMutationEpoch++
    return slots.delete(stream)
  }

  function cancel(stream: string, reason?: unknown): boolean {
    const slot = slots.get(stream)
    if (!slot?.active) return false
    // Keep the reason only on the old delivery's slot, never in the tombstones.
    slot.cancellation = { reason }
    unregister(stream)
    if (cancelled.size >= maxCancelledStreams) cancelled.delete(cancelled.values().next().value!)
    cancelled.add(stream)
    cancelledStreams++
    emit("cancelled", stream)
    return true
  }

  function isCancelled(stream: string): boolean {
    return cancelled.has(stream)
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
    if (slot.cancellation) {
      const { reason } = slot.cancellation
      if (reason !== undefined) throw reason
      throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED")
    }
    if (seq > slot.committedSeq) {
      signal?.throwIfAborted()
      if (closed || !slot.active || seq !== slot.committedSeq + 1 || slot.qCount === 0) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK")
      }
      const headEntry = slot.queue[slot.qHead]!
      slot.queue[slot.qHead] = undefined
      slot.qHead = (slot.qHead + 1) % slot.queue.length
      slot.qCount--
      if (slot.unreadOffset > 0) slot.unreadOffset--
      slot.queuedBytes -= headEntry.bytes
      queuedBytes -= headEntry.bytes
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
    queuedBytes += entry.bytes
    if (queuedBytes > peakQueuedBytes) peakQueuedBytes = queuedBytes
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
    checkSignal()
    if (processing) throw new ChatProtocolError("Reentrant multiplexer push is not allowed")
    if (closed || finished || decoder === undefined) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    const activeDecoder = decoder
    processing = true
    let accepted = 0

    try {
      if (!final) activeDecoder.enqueue(bytes!)
      while (!closed && !finished && decoder === activeDecoder) {
        let line: string | undefined
        let lineBytes: number
        if (deferredLine !== undefined) {
          line = deferredLine
          lineBytes = deferredLineBytes
          deferredLine = undefined
          deferredLineBytes = 0
        } else {
          line = activeDecoder.nextLine(final)
          if (line === undefined) break
          lineBytes = activeDecoder.lastLineBytes
        }
        if (isBlankLine(line)) continue
        if (signal !== undefined) checkSignal()
        if (closed) break
        const raw = decodeFrameLine(line)
        const { stream, sequence, cursor: rawCursor, data } = raw

        let slot = slots.get(stream)
        let isNewSlot = false
        if (!slot) {
          if (cancelled.has(stream)) {
            dropCancelledFrame(stream)
            continue
          }
          if (!allowDynamicStreams) {
            const err = new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM")
            if (onStreamError) {
              onStreamError(stream, err)
              continue
            }
            throw err
          }
          if (slots.size >= maxStreams) {
            const err = new ChatProtocolError("Too many streams", "STREAM_LIMIT")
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
        const epochBeforeParse = slotMutationEpoch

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
              if (!onStreamError) {
                deferredLine = line
                deferredLineBytes = lineBytes
              }
              throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT")
            }
            if (
              maxQueuedBytesPerStream !== undefined &&
              slot.queuedBytes + lineBytes > maxQueuedBytesPerStream
            ) {
              if (!onStreamError && lineBytes <= maxQueuedBytesPerStream) {
                deferredLine = line
                deferredLineBytes = lineBytes
              }
              throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT")
            }
          } else if (maxQueuedBytesPerStream !== undefined && lineBytes > maxQueuedBytesPerStream) {
            throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT")
          }
          parsed = parse(data, stream)
        } catch (err) {
          if (signal?.aborted) throw err
          if (slot?.cancellation) {
            dropCancelledFrame(stream)
            continue
          }
          if (onStreamError) {
            onStreamError(stream, err instanceof Error ? err : new Error(String(err)))
            continue
          }
          throw err
        }

        // Re-verify open state, signal, slot identity, and capacity after user `parse` callback.
        if (signal !== undefined) checkSignal()
        if (slotMutationEpoch !== epochBeforeParse || isNewSlot) {
          if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")

          if (slot?.cancellation || (isNewSlot && cancelled.has(stream))) {
            dropCancelledFrame(stream)
            continue
          }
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
              const err = new ChatProtocolError("Too many streams", "STREAM_LIMIT")
              if (onStreamError) {
                onStreamError(stream, err)
                continue
              }
              throw err
            }
            slot = makeSlot({ stream, afterSequence: 0 })
            slots.set(stream, slot)
            slotMutationEpoch++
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
              const err = new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT")
              if (onStreamError) {
                onStreamError(stream, err)
                continue
              }
              deferredLine = line
              deferredLineBytes = lineBytes
              throw err
            }
            if (
              maxQueuedBytesPerStream !== undefined &&
              slot!.queuedBytes + lineBytes > maxQueuedBytesPerStream
            ) {
              const err = new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT")
              if (onStreamError) {
                onStreamError(stream, err)
                continue
              }
              if (lineBytes <= maxQueuedBytesPerStream) {
                deferredLine = line
                deferredLineBytes = lineBytes
              }
              throw err
            }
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
          if (signal !== undefined) checkSignal()
          onFrame(delivery)
          if (signal !== undefined) checkSignal()
        }
      }

      if (signal !== undefined) checkSignal()
      if (final) {
        finished = true
        releaseDecoder()
      }
      return accepted
    } catch (err) {
      if (closed || signal?.aborted || isTerminalMultiplexerError(err)) {
        finished = true
        releaseDecoder()
      }
      throw err
    } finally {
      processing = false
      if (closed) {
        finished = true
        releaseDecoder()
      }
    }
  }

  function push(bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void): number {
    return processLines(false, bytes, onFrame)
  }

  function finish(onFrame?: (delivery: MultiplexedDelivery<T>) => void): number {
    return processLines(true, undefined, onFrame)
  }

  function drain(stream: string): MultiplexedDelivery<T>[] {
    checkSignal()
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
    checkSignal()
    const slot = slots.get(stream)
    if (!slot && cancelled.has(stream)) throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED")
    if (!slot) throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM")
    if (sequence !== undefined) {
      if (!Number.isSafeInteger(sequence) || sequence < 1) {
        throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE")
      }
      if (sequence === slot.committedSeq) {
        return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor)
      }
      if (sequence < slot.committedSeq) {
        throw new ChatProtocolError("Sequence already acknowledged", "INVALID_ACK")
      }
      if (slot.qCount === 0 || slot.queue[slot.qHead]!.seq !== sequence) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK")
      }
    }
    if (slot.qCount === 0) {
      throw new ChatProtocolError("No unacknowledged frames for stream", "INVALID_ACK")
    }
    const head = slot.queue[slot.qHead]!
    if (!head.delivered) {
      throw new ChatProtocolError("Expected frame to be delivered before acknowledgement", "INVALID_ACK")
    }
    return ackEntry(slot, head.seq, head.nextCursor)
  }

  function close(): void {
    closed = true
    finished = true
    slotMutationEpoch++
    releaseDecoder()
    for (const slot of slots.values()) releaseSlot(slot)
    cancelled.clear()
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
      bufferedBytes: (decoder ? decoder.bufferedBytes : 0) + deferredLineBytes,
      peakActiveStreams,
      queuedBytes,
      peakQueuedBytes,
      cancelledStreams,
      cancelledFramesDropped,
      peakQueuedFrames,
    }
  }

  return {
    register,
    cancel,
    isCancelled,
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
