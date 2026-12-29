import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError, type ChatErrorCode } from "./decoder.js"
import {
  advance,
  checkFrame,
  createLane,
  dropHeld,
  HELD,
  laneCursor,
  noticeError,
  payloadOf,
  type Lane,
} from "./lane.js"
import type { Priority, StreamNotice, StreamRequest } from "./protocol.js"
import { FrameScanner } from "./scanner.js"
import type { Cursor, Frame, StreamEnd } from "./wire.js"

export type { Priority, StreamRequest } from "./protocol.js"
export type { Cursor, Frame, StreamEnd } from "./wire.js"

export const DEFAULT_MAX_STREAMS = 1024
export const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64
/** Limit for all queued and held bytes with `isolate`. */
export const DEFAULT_MAX_QUEUED_BYTES = 32 * 1024 * 1024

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

const asError = (error: unknown) => (error instanceof Error ? error : new Error(String(error)))

/** A name from the wire can be a slice of a whole input chunk. Copy it before keeping it. */
const ownText = (text: string) => JSON.parse(JSON.stringify(text)) as string

export type MultiplexerDiagnosticEvent = {
  type: "cancelled" | "cancelled_frame_dropped"
  stream: string
}

export type StreamMultiplexerOptions<T> = {
  parse: (value: unknown, stream: string) => T
  /** Maximum concurrent tracked streams (default 1024). Ended, cancelled and unregistered streams do not count. */
  maxStreams?: number
  /**
   * Names remembered so that late frames cannot bring a stream back. One FIFO for cancelled and one for
   * ended streams, each with this limit. Defaults to max(4096, 4 * maxStreams).
   */
  maxCancelledStreams?: number
  onDiagnostic?: (event: MultiplexerDiagnosticEvent) => void
  /** Maximum unacknowledged frames buffered per stream (default 64). */
  maxQueuedFramesPerStream?: number
  /** Optional maximum unacknowledged UTF-8 bytes buffered per stream, with the parts of an unfinished value. */
  maxQueuedBytesPerStream?: number
  /**
   * Maximum unacknowledged UTF-8 bytes of all streams together, with the parts of unfinished values.
   * Default 32 MiB with `isolate`, else no limit.
   */
  maxQueuedBytes?: number
  /** Maximum bytes per NDJSON frame for the shared decoder, and for one value that arrives in parts. */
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
   * Keep every stream independent (default false; needs `onStreamError`). A stream without room parks:
   * its later lines are dropped, and it opens again from its own position when there is room. A stream
   * with a bad line, a failed `parse` or a throwing `onFrame` never stops a sibling.
   */
  isolate?: boolean
  /**
   * Requests for the sender; needs `isolate`. Never called from inside `parse`. Deliver them in order. If one
   * cannot be delivered, start a new connection with `reconnect()`. Do not call `push` from here.
   */
  onRequest?: (request: StreamRequest) => void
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
   *
   * With `isolate`, it is called once when a stream fails. `resync()` starts that stream again.
   */
  onStreamError?: (stream: string, error: Error) => void
  signal?: AbortSignal
}

export type MultiplexedDelivery<T> = {
  stream: string
  frame: Frame<T>
  /** The checkpoint that `ack()` returns. Store it in the same write as the effect of this frame. */
  readonly cursor: Cursor
  ack: () => Cursor
}

/** "parked": no room, waits to open again. "rejoining": opened again, its next event is on the way. */
export type StreamSlotState = "live" | "parked" | "rejoining" | "failed"

export type StreamSlotStats = {
  stream: string
  state: StreamSlotState
  framesDelivered: number
  duplicatesSuppressed: number
  queuedFrames: number
  queuedBytes: number
  /** Bytes of a value that is still arriving in parts. */
  heldBytes: number
  peakQueuedFrames: number
  /** Peak of queued and held bytes. */
  peakQueuedBytes: number
  committedSequence: number
  /** Last sequence taken from the wire. */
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
  /** Bytes of values that are still arriving in parts. `queuedBytes + heldBytes` obeys `maxQueuedBytes`. */
  heldBytes: number
  /** Peak of queued and held bytes. */
  peakQueuedBytes: number
  /** Streams that are parked now. */
  parkedStreams: number
  /** Lines dropped because their stream was parked, rejoining or failed. A rejoined stream receives them again. */
  parkedFramesDropped: number
  /** Streams that finished since the start. */
  endedStreams: number
  /** Streams that are failed now. */
  failedStreams: number
  cancelledStreams: number
  /** Late lines of cancelled streams and, with `isolate`, of unregistered streams. */
  cancelledFramesDropped: number
  peakQueuedFrames: number
}

const WAITING = 0, DELIVERED = 1, ACKED = 2

/** One delivery and its place in the queue. The bookkeeping is private, so a host never sees it. */
class Entry<T> implements MultiplexedDelivery<T> {
  // V8 throws away compiled code when the last object of a shape that it knows is collected. Between two events
  // every entry can be gone, so this one stays. Without it, each full collection cost several times the CPU after it.
  static readonly #shape = new Entry("", makeFrame("", 1, undefined, undefined, undefined, ""), () => { throw new Error() },
    createLane({ stream: "shape", afterSequence: 0 }), 0, 0)

  #sequence: number
  #cursor: number | undefined
  #epoch: string | undefined
  #bytes: number
  #state: number

  // `ack` comes in as an argument on purpose. When a closure is stored into an entry that exists already, V8
  // keeps every entry alive until the next full collection, which tripled the peak heap.
  constructor(
    readonly stream: string, readonly frame: Frame<T>, readonly ack: () => Cursor, lane: Lane, bytes: number, state: number,
  ) {
    this.#sequence = lane.sequence
    this.#cursor = lane.cursor
    this.#epoch = lane.epoch
    this.#bytes = bytes
    this.#state = state
  }

  get cursor(): Cursor {
    return formatCursor(this.stream, this.#sequence, this.#cursor, this.#epoch)
  }

  static sequence(entry: Entry<unknown>): number { return entry.#sequence }
  static bytes(entry: Entry<unknown>): number { return entry.#bytes }
  static state(entry: Entry<unknown>): number { return entry.#state }
  static setState(entry: Entry<unknown>, state: number): void { entry.#state = state }
  static commit(entry: Entry<unknown>, slot: StreamSlot<unknown>): void {
    entry.#state = ACKED
    slot.committedSeq = entry.#sequence
    slot.committedCursor = entry.#cursor
    slot.committedEpoch = entry.#epoch
  }
}

type StreamSlot<T> = {
  stream: string
  lane: Lane
  state: StreamSlotState
  active: boolean
  detach?: () => void
  cancellation?: { reason: unknown }
  priority: Priority | undefined
  committedSeq: number
  committedCursor: number | undefined
  committedEpoch: string | undefined
  queue: Array<Entry<T> | undefined>
  qHead: number
  qCount: number
  unreadOffset: number
  queuedBytes: number
  framesDelivered: number
  duplicatesSuppressed: number
  peakQueuedFrames: number
  peakQueuedBytes: number
  /** Highest `through` that the sender was told. */
  through: number
  /** Free bytes and total bytes that the value which did not fit will take, by estimate. */
  needBytes: number
  valueBytes: number
  /** The value that did not fit arrives in parts, so sending it again is expensive. */
  large: boolean
  /** The run that this stream left through `resync()` or a new `register()`. Its lines can still be on the wire. */
  left: { epoch: string | undefined } | undefined
  /** This `open` was sent a second time, because an old line stood where its answer was due. */
  asked: boolean
  /** The slot of the line that came after ours last time. */
  follower: StreamSlot<T> | undefined
}

type Tombstone = { byHost: boolean; epoch: string | undefined }
type EndedStream = { cursor: Cursor; end: StreamEnd; reported: boolean }

export type StreamMultiplexer<T> = {
  register: (cursor: Cursor, options?: { signal?: AbortSignal; priority?: Priority }) => void
  /** Stop a stream for good. With `isolate`, also asks the sender to stop its producer. */
  cancel: (stream: string, reason?: unknown) => boolean
  isCancelled: (stream: string) => boolean
  /** Forget a stream. With `isolate`, also asks the sender to stop sending; the producer keeps running. */
  unregister: (stream: string) => boolean
  /** Last acknowledged position, also of a stream that ended. */
  cursor: (stream: string) => Cursor | undefined
  cursors: () => Map<string, Cursor>
  push: (bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number
  finish: (onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number
  drain: (stream: string) => MultiplexedDelivery<T>[]
  /** Streams with events for `drain()`, the one that waits longest first. */
  ready: () => string[]
  ack: (stream: string, sequence?: number) => Cursor
  /**
   * Start a new connection. Forgets the unread rest of the old one and keeps everything else: queues, open
   * acknowledgements, parts, tombstones and counters. Works after `finish()` and after a wire error.
   * Returns the requests to send first, in this order: cancels that the sender may have missed, then one
   * `open` for each stream that can continue.
   */
  reconnect: () => StreamRequest[]
  /** Continue one stream from another position, for example after a snapshot. Drops its open deliveries. */
  resync: (cursor: Cursor) => void
  /** How a stream finished, once its last event is acknowledged. */
  ended: (stream: string) => StreamEnd | undefined
  close: () => void
  stats: {
    (): MultiplexerStats
    (stream: string): StreamSlotStats | undefined
  }
}

const PRIORITIES: readonly (Priority | undefined)[] = ["interactive", "normal", "background"]

function formatCursor(stream: string, seq: number, cur: number | undefined, epoch: string | undefined): Cursor {
  if (epoch !== undefined) {
    return cur === undefined ? { stream, afterSequence: seq, epoch } : { stream, afterSequence: seq, cursor: cur, epoch }
  }
  return cur === undefined ? { stream, afterSequence: seq } : { stream, afterSequence: seq, cursor: cur }
}

function makeFrame<T>(
  stream: string, sequence: number, cursor: number | undefined,
  epoch: string | undefined, end: StreamEnd | undefined, data: T,
): Frame<T> {
  if (end !== undefined) {
    return {
      stream, sequence,
      ...(cursor !== undefined && { cursor }),
      ...(epoch !== undefined && { epoch }),
      end, data,
    }
  }
  if (epoch !== undefined) {
    return cursor !== undefined ? { stream, sequence, cursor, epoch, data } : { stream, sequence, epoch, data }
  }
  return cursor !== undefined ? { stream, sequence, cursor, data } : { stream, sequence, data }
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
    throw new ChatProtocolError("A multiplexer needs a parse function", "INVALID_OPTIONS")
  }
  const {
    parse,
    maxStreams = DEFAULT_MAX_STREAMS,
    maxCancelledStreams = Math.max(maxStreams * 4, 4096),
    onDiagnostic,
    maxQueuedFramesPerStream = DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM,
    maxQueuedBytesPerStream,
    isolate = false,
    maxQueuedBytes = isolate ? DEFAULT_MAX_QUEUED_BYTES : undefined,
    maxBytes,
    maxPendingBytes,
    allowDynamicStreams = true,
    cursors: initialCursors,
    onRequest,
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
    throw new ChatProtocolError("Invalid maxQueuedFramesPerStream limit", "INVALID_OPTIONS")
  }
  if (
    maxQueuedBytesPerStream !== undefined &&
    (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)
  ) {
    throw new ChatProtocolError("Invalid maxQueuedBytesPerStream limit", "INVALID_OPTIONS")
  }
  if (maxQueuedBytes !== undefined && (!Number.isSafeInteger(maxQueuedBytes) || maxQueuedBytes < 1)) {
    throw new ChatProtocolError("Invalid maxQueuedBytes limit", "INVALID_OPTIONS")
  }
  if (isolate && typeof onStreamError !== "function") {
    throw new ChatProtocolError("The isolate option needs onStreamError", "INVALID_OPTIONS")
  }
  if (onRequest !== undefined && typeof onRequest !== "function") {
    throw new ChatProtocolError("Invalid onRequest callback", "INVALID_OPTIONS")
  }
  if (onRequest !== undefined && !isolate) {
    throw new ChatProtocolError("The onRequest option needs isolate", "INVALID_OPTIONS")
  }

  const byteLimit = maxQueuedBytes ?? Infinity
  const slotByteLimit = maxQueuedBytesPerStream ?? Infinity
  const valueByteLimit = maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES
  const windowStep = Math.max(1, maxQueuedFramesPerStream >> 1)

  let scanner: FrameScanner | undefined = new FrameScanner(maxBytes, maxPendingBytes)
  /** The current frame of the scanner did not fit. Take it again before reading on. */
  let stashed = false
  let closedBytesDecoded = 0
  const slots = new Map<string, StreamSlot<T>>()
  let activeStreams = 0
  /** Slots per state, so that `stats()` costs the same for one stream and for a thousand. */
  const counts: Record<StreamSlotState, number> = { live: 0, parked: 0, rejoining: 0, failed: 0 }
  let lastSlot: StreamSlot<T> | undefined
  /** Slots with undelivered frames, oldest first. Used by drain mode only. */
  const readySlots = new Set<StreamSlot<T>>()
  let finished = false
  let closed = false
  let processing = false
  let parsing = false
  /** Requests made inside `parse`. */
  const deferredRequests: StreamRequest[] = []
  let totalStreamsCreated = 0
  let totalFramesDelivered = 0
  let totalDuplicatesSuppressed = 0
  let peakActiveStreams = 0
  let peakQueuedFrames = 0
  let queuedBytes = 0
  let heldBytes = 0
  let peakQueuedBytes = 0
  let cancelledStreams = 0
  let cancelledFramesDropped = 0
  let parkedFramesDropped = 0
  let endedStreams = 0
  let slotMutationEpoch = 0
  /** Names whose late lines are dropped: after cancel(), and after unregister() with `isolate`. */
  const cancelled = new Map<string, Tombstone>()
  /** Cancels that the sender may not know. True: returned by the last `reconnect()`. */
  const newCancels = new Map<string, boolean>()
  /** The current connection brought input, so its first requests arrived. */
  let heard = false
  const endedByName = new Map<string, EndedStream>()
  let detachMuxSignal: (() => void) | undefined

  // Parked slots whose own queue has room again, first come first served. They wait for bytes of others.
  const waiting = new Set<StreamSlot<T>>()
  /** No waiting slot fits while the total is above this, so most acknowledgements skip the search. */
  let rejoinBelow = -1
  /** The one slot whose large value is sent again. Several at once would push each other out. */
  let resending: StreamSlot<T> | undefined

  function emit(type: MultiplexerDiagnosticEvent["type"], stream: string) {
    try { onDiagnostic?.({ type, stream }) } catch { /* observer only */ }
  }

  function dropCancelledFrame(stream: string) {
    cancelledFramesDropped++
    if (cancelled.get(stream)?.byHost !== false) emit("cancelled_frame_dropped", stream)
  }

  function request(message: StreamRequest): void {
    if (onRequest === undefined) return
    if (parsing) {
      deferredRequests.push(message)
      return
    }
    try {
      onRequest(message)
    } catch (error) {
      onStreamError!(message.stream, asError(error))
    }
  }

  /** Send all of them, even if the host throws for one. Its first error goes on afterwards. */
  function requestAll<V>(items: V[], send: (item: V) => void): void {
    let failure: { error: unknown } | undefined
    for (const item of items) {
      try { send(item) } catch (error) { failure ??= { error } }
    }
    if (failure !== undefined) throw failure.error
  }

  function releaseDecoder(): void {
    stashed = false
    detachMuxSignal?.()
    if (scanner !== undefined) {
      closedBytesDecoded += scanner.decodedBytes
      scanner = undefined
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

  function attachMuxSignal(): void {
    if (!signal || detachMuxSignal) return
    signal.addEventListener("abort", onMuxAbort, { once: true })
    detachMuxSignal = () => {
      signal.removeEventListener("abort", onMuxAbort)
      detachMuxSignal = undefined
    }
  }

  function makeSlot(cursor: Cursor, priority?: Priority): StreamSlot<T> {
    const lane = createLane(cursor)
    return {
      stream: lane.stream,
      lane,
      state: "live",
      active: true,
      priority,
      committedSeq: lane.sequence,
      committedCursor: lane.cursor,
      committedEpoch: lane.epoch,
      queue: [],
      qHead: 0,
      qCount: 0,
      unreadOffset: 0,
      queuedBytes: 0,
      framesDelivered: 0,
      duplicatesSuppressed: 0,
      peakQueuedFrames: 0,
      peakQueuedBytes: 0,
      through: lane.sequence,
      needBytes: 0,
      valueBytes: 0,
      large: false,
      left: undefined,
      asked: false,
      follower: undefined,
    }
  }

  /** One stream alone and streams in turns both hit the guess, which saves the hash lookup. */
  function findSlot(stream: string): StreamSlot<T> | undefined {
    let slot = lastSlot?.follower
    if (slot === undefined || !slot.active || slot.stream !== stream) {
      slot = slots.get(stream)
      if (slot === undefined) return undefined
      if (lastSlot !== undefined) lastSlot.follower = slot
    }
    return lastSlot = slot
  }

  function setState(slot: StreamSlot<T>, state: StreamSlotState): void {
    counts[slot.state]--
    counts[state]++
    slot.state = state
    slot.asked = false
  }

  function addSlot(slot: StreamSlot<T>): void {
    activeStreams++
    counts[slot.state]++
    endedByName.delete(slot.stream)
    slots.set(slot.stream, slot)
    slotMutationEpoch++
    totalStreamsCreated++
    if (slots.size > peakActiveStreams) peakActiveStreams = slots.size
  }

  /** The `open` request for the current position. */
  function openRequest(slot: StreamSlot<T>): StreamRequest {
    const { lane, priority } = slot
    slot.through = lane.sequence + maxQueuedFramesPerStream - slot.qCount
    return {
      type: "open",
      ...laneCursor(lane),
      // Without onRequest nobody would raise the limit later.
      ...(onRequest !== undefined && { through: slot.through }),
      ...(priority !== undefined && { priority }),
    }
  }

  function register(cursor: Cursor, options?: { signal?: AbortSignal; priority?: Priority }): void {
    checkSignal()
    if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    const priority = options?.priority
    if (priority !== undefined && !PRIORITIES.includes(priority)) {
      throw new ChatProtocolError("Invalid stream priority", "INVALID_OPTIONS")
    }
    const slot = makeSlot(cursor, priority)
    const { stream } = slot
    if (slots.has(stream)) {
      throw new ChatProtocolError("Stream already registered", "INVALID_OPTIONS")
    }
    if (slots.size >= maxStreams) {
      throw new ChatProtocolError("Too many streams", "STREAM_LIMIT")
    }
    if (isolate && (cancelled.has(stream) || endedByName.has(stream))) {
      // Lines from the earlier use of this name can still be on the wire.
      slot.state = "rejoining"
      slot.left = { epoch: cancelled.get(stream)?.epoch ?? endedByName.get(stream)?.cursor.epoch }
    }
    const local = options?.signal
    cancelled.delete(stream)
    newCancels.delete(stream)
    addSlot(slot)
    if (local) {
      const onAbort = () => cancel(stream, local.reason)
      if (local.aborted) {
        onAbort()
        return
      }
      local.addEventListener("abort", onAbort, { once: true })
      slot.detach = () => local.removeEventListener("abort", onAbort)
    }
    request(openRequest(slot))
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
    attachMuxSignal()
  }

  function clearQueue(slot: StreamSlot<T>): void {
    queuedBytes -= slot.queuedBytes
    slot.queue.length = 0
    slot.qHead = 0
    slot.qCount = 0
    slot.unreadOffset = 0
    slot.queuedBytes = 0
    readySlots.delete(slot)
  }

  /** Forget the parts of an unfinished value, and the place among the parked slots. */
  function dropParts(slot: StreamSlot<T>): void {
    heldBytes -= slot.lane.heldBytes
    dropHeld(slot.lane)
    waiting.delete(slot)
    if (resending === slot) {
      resending = undefined
      rejoinBelow = Infinity
    }
  }

  function releaseSlot(slot: StreamSlot<T>) {
    slot.detach?.()
    slot.detach = undefined
    if (slot.active) activeStreams--
    slot.active = false
    dropParts(slot)
    clearQueue(slot)
  }

  function removeSlot(slot: StreamSlot<T>): void {
    releaseSlot(slot)
    counts[slot.state]--
    // Another slot can still guess this one, but it keeps no other slot alive.
    slot.follower = undefined
    if (lastSlot === slot) lastSlot = undefined
    slotMutationEpoch++
    slots.delete(slot.stream)
  }

  function remember<V>(names: Map<string, V>, stream: string, value: V): void {
    names.delete(stream)
    if (names.size >= maxCancelledStreams) {
      const oldest = names.keys().next().value!
      names.delete(oldest)
      if (names as unknown === cancelled) newCancels.delete(oldest)
    }
    names.set(stream, value)
  }

  function unregister(stream: string): boolean {
    const slot = slots.get(stream)
    if (!slot) return false
    const { active } = slot
    removeSlot(slot)
    if (isolate && active) {
      remember(cancelled, slot.stream, { byHost: false, epoch: slot.lane.epoch ?? slot.left?.epoch })
      try { request({ type: "detach", stream: slot.stream }) } finally { rejoinWaiting() }
    }
    return true
  }

  function cancel(stream: string, reason?: unknown): boolean {
    const slot = slots.get(stream)
    if (!slot?.active) return false
    // Keep the reason only on the old delivery's slot, never in the tombstones.
    slot.cancellation = { reason }
    removeSlot(slot)
    remember(cancelled, slot.stream, { byHost: true, epoch: slot.lane.epoch ?? slot.left?.epoch })
    newCancels.set(slot.stream, false)
    cancelledStreams++
    emit("cancelled", slot.stream)
    try {
      if (isolate) request({ type: "cancel", stream: slot.stream })
    } finally {
      rejoinWaiting()
    }
    return true
  }

  function isCancelled(stream: string): boolean {
    return cancelled.get(stream)?.byHost === true
  }

  function ended(stream: string): StreamEnd | undefined {
    return endedByName.get(stream)?.end
  }

  /** The last event is acknowledged. Free the slot, but remember where the stream ended. */
  function finishSlot(slot: StreamSlot<T>, epoch = slot.lane.epoch): void {
    const { stream, lane } = slot
    removeSlot(slot)
    remember(endedByName, stream, {
      cursor: formatCursor(stream, slot.committedSeq, slot.committedCursor, epoch),
      end: lane.end!,
      reported: false,
    })
    endedStreams++
  }

  function cursor(stream: string): Cursor | undefined {
    const slot = slots.get(stream)
    if (!slot) {
      const past = endedByName.get(stream)
      return past && { ...past.cursor }
    }
    return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor, slot.committedEpoch)
  }

  function cursors(): Map<string, Cursor> {
    const result = new Map<string, Cursor>()
    for (const [name, slot] of slots) {
      result.set(name, formatCursor(name, slot.committedSeq, slot.committedCursor, slot.committedEpoch))
    }
    return result
  }

  /**
   * The highest total at which a parked slot can open again. While its consumer still has events, wait for
   * a real gap, so that the stream does not park again at once. With an empty queue it must not wait longer
   * than the value needs, or stopped siblings could hold it back for ever.
   */
  function rejoinLimit(slot: StreamSlot<T>): number {
    const limit = byteLimit - slot.queuedBytes - slot.needBytes
    // An estimate can be too high. With nothing left anywhere, try.
    if (slot.qCount === 0) return Math.max(0, limit)
    return slot.queuedBytes + slot.valueBytes > slotByteLimit ? -1 : Math.min(limit, byteLimit / 2)
  }

  function rejoinWaiting(): void {
    if (onRequest === undefined || waiting.size === 0 || queuedBytes + heldBytes > rejoinBelow) return
    const open: StreamSlot<T>[] = []
    let total = queuedBytes + heldBytes
    rejoinBelow = -1
    for (const slot of waiting) {
      const limit = rejoinLimit(slot)
      if (total > limit) rejoinBelow = Math.max(rejoinBelow, limit)
      else if (rejoin(slot)) {
        open.push(slot)
        // Leave room for its next value, so that the streams that open together do not park again at once.
        total += slot.needBytes
      }
    }
    requestAll(open, slot => {
      // An earlier request of this loop can have changed the slot.
      if (slot.active && slot.state === "rejoining") request(openRequest(slot))
    })
  }

  function rejoin(slot: StreamSlot<T>): boolean {
    if (slot.large) {
      if (resending !== undefined) return false
      resending = slot
    }
    waiting.delete(slot)
    setState(slot, "rejoining")
    return true
  }

  function waitForRoom(slot: StreamSlot<T>): void {
    if (slot.qCount * 2 > maxQueuedFramesPerStream) return
    waiting.add(slot)
    rejoinBelow = Math.max(rejoinBelow, rejoinLimit(slot))
  }

  /** The current line does not fit. Drop it and what follows, or fail the stream if it can never fit. */
  function park(slot: StreamSlot<T>, bytes: number, part: number | undefined, parts: number | undefined): void {
    const { lane } = slot
    // Alone, with an empty queue, this line would still not fit. Waiting cannot help.
    if (lane.heldBytes + bytes > slotByteLimit || 2 * lane.heldBytes + bytes > byteLimit) {
      failSlot(slot, new ChatProtocolError("One value is larger than the queue limits allow", "QUEUE_BYTE_LIMIT"))
      return
    }
    // The parts of one value usually have the same size. The estimate only decides when to try again.
    const value = part === undefined ? bytes : Math.ceil((lane.heldBytes + bytes) / part * parts!)
    parkedFramesDropped++
    dropParts(slot)
    setState(slot, "parked")
    slot.valueBytes = value
    slot.needBytes = 2 * value - bytes
    slot.large = part !== undefined
    waitForRoom(slot)
    rejoinWaiting()
  }

  function failSlot(slot: StreamSlot<T>, error: unknown): void {
    dropParts(slot)
    setState(slot, "failed")
    // The parts that this stream held can be the room that a parked one waits for, whatever the host does.
    try { onStreamError!(slot.stream, asError(error)) } finally { rejoinWaiting() }
  }

  function sendWindow(slot: StreamSlot<T>): void {
    if (onRequest === undefined || slot.lane.end !== undefined) return
    const through = slot.lane.sequence + maxQueuedFramesPerStream - slot.qCount
    if (through - slot.through < windowStep) return
    slot.through = through
    request({ type: "window", stream: slot.stream, through })
  }

  function ackEntry(slot: StreamSlot<T>, entry: Entry<T>): Cursor {
    if (slot.cancellation) {
      const { reason } = slot.cancellation
      if (reason !== undefined) throw reason
      throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED")
    }
    if (Entry.state(entry) !== ACKED) {
      signal?.throwIfAborted()
      if (closed || !slot.active || slot.qCount === 0 || slot.queue[slot.qHead] !== entry) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK")
      }
      const bytes = Entry.bytes(entry)
      slot.queue[slot.qHead] = undefined
      slot.qHead = slot.qHead + 1 === slot.queue.length ? 0 : slot.qHead + 1
      slot.qCount--
      if (slot.unreadOffset > 0) slot.unreadOffset--
      slot.queuedBytes -= bytes
      queuedBytes -= bytes
      Entry.commit(entry, slot as StreamSlot<unknown>)
      if (isolate || slot.lane.end !== undefined) afterAck(slot)
    }
    return entry.cursor
  }

  function afterAck(slot: StreamSlot<T>): void {
    try {
      if (slot.lane.end !== undefined && slot.qCount === 0) finishSlot(slot)
      else if (slot.state === "parked") waitForRoom(slot)
      else if (slot.state !== "failed") sendWindow(slot)
    } finally {
      rejoinWaiting()
    }
  }

  function notePeak(slot: StreamSlot<T>): void {
    const total = queuedBytes + heldBytes
    if (total > peakQueuedBytes) peakQueuedBytes = total
    const own = slot.queuedBytes + slot.lane.heldBytes
    if (own > slot.peakQueuedBytes) slot.peakQueuedBytes = own
  }

  function enqueueSlot(slot: StreamSlot<T>, entry: Entry<T>, bytes: number): void {
    if (slot.qCount === slot.queue.length) {
      const nextCap = Math.min(maxQueuedFramesPerStream, Math.max(2, slot.queue.length * 2))
      const nextQueue = new Array<Entry<T> | undefined>(nextCap)
      const oldCap = slot.queue.length
      for (let i = 0; i < slot.qCount; i++) {
        nextQueue[i] = slot.queue[(slot.qHead + i) % oldCap]
      }
      slot.queue = nextQueue
      slot.qHead = 0
    }
    const tail = slot.qHead + slot.qCount
    slot.queue[tail < slot.queue.length ? tail : tail - slot.queue.length] = entry
    slot.qCount++
    slot.queuedBytes += bytes
    queuedBytes += bytes
    if (slot.qCount > slot.peakQueuedFrames) {
      slot.peakQueuedFrames = slot.qCount
      if (slot.qCount > peakQueuedFrames) peakQueuedFrames = slot.qCount
    }
    notePeak(slot)
  }

  /** An error of one stream, without a change of its state. */
  function reportOrThrow(stream: string, error: unknown): void {
    if (!onStreamError) throw error
    onStreamError(stream, asError(error))
  }

  function streamError(slot: StreamSlot<T>, isNew: boolean, error: unknown): void {
    if (!isolate) {
      // A value that lost a part cannot finish. Only a line that waits in the stash continues it.
      if (!stashed && slot.lane.held !== undefined) dropParts(slot)
      reportOrThrow(slot.stream, error)
      return
    }
    if (isNew) {
      // Remember the failure, so that the rest of this stream is dropped without more reports.
      if (slots.has(slot.stream) || slots.size >= maxStreams) {
        reportOrThrow(slot.stream, error)
        return
      }
      addSlot(slot)
    }
    failSlot(slot, error)
  }

  /** A line of a stream that has no slot. Returns a new slot, not yet registered, or undefined to skip the line. */
  function unknownStream(line: FrameScanner): StreamSlot<T> | undefined {
    const { stream, sequence } = line
    if (cancelled.has(stream)) {
      dropCancelledFrame(stream)
      return undefined
    }
    const past = endedByName.get(stream)
    if (past !== undefined && (line.notice !== undefined || past.cursor.epoch === line.epoch)) {
      if (line.notice !== undefined) return undefined
      if (sequence <= past.cursor.afterSequence) totalDuplicatesSuppressed++
      else if (!isolate || !past.reported) {
        past.reported = true
        reportOrThrow(past.cursor.stream, new ChatProtocolError("The stream sent an event after its end.", "STREAM_ENDED"))
      }
      return undefined
    }
    if (line.notice !== undefined) {
      reportOrThrow(ownText(stream), noticeError(ownText(stream), line.notice))
      return undefined
    }
    if (!allowDynamicStreams) {
      reportOrThrow(stream, new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM"))
      return undefined
    }
    if (slots.size >= maxStreams) {
      reportOrThrow(stream, new ChatProtocolError("Too many streams", "STREAM_LIMIT"))
      return undefined
    }
    return makeSlot({ stream: ownText(stream), afterSequence: 0 })
  }

  /** A line that names its stream but breaks the envelope. */
  function badLine(line: FrameScanner, error: unknown): void {
    const { stream } = line
    const slot = slots.get(stream)
    if (slot !== undefined) {
      // The sender repeats lines for a parked stream later, but a rejoining one could wait for this line for ever.
      if (slot.state === "live" || slot.state === "rejoining") failSlot(slot, error)
      else parkedFramesDropped++
    } else if (cancelled.has(stream)) dropCancelledFrame(stream)
    else if (!endedByName.has(stream)) {
      if (allowDynamicStreams) streamError(makeSlot({ stream: ownText(stream), afterSequence: 0 }), true, error)
      else reportOrThrow(stream, error)
    }
  }

  /**
   * True for a line that was sent before the sender read our last `open`. Within one run the sequence tells.
   * A line of another run, for example of the one that the stream left, can also stand exactly where the answer
   * is due, and nothing on it says which one it is. Drop it and send `open` again: the sender repeats an answer,
   * but not an old line.
   */
  function isStale(slot: StreamSlot<T>, line: FrameScanner): boolean {
    const { lane, left } = slot
    const { notice, sequence, epoch } = line
    if (notice !== undefined) return isStaleNotice(lane, notice)
    const known = left !== undefined && epoch === left.epoch
    // A stream can leave a run before its first event. Then `left` has no name for it, but our own epoch tells.
    const foreign = epoch !== lane.epoch && (known || lane.epoch !== undefined)
    const next = lane.sequence + 1
    // An ended log answers with its last event once more.
    if (sequence !== next && (sequence !== next - 1 || line.end === undefined)) return foreign || sequence > next
    // While a stream waits here it holds no parts, so a later part belongs to a value that it dropped.
    if (!foreign && (sequence !== next || line.part === undefined || line.part === 1)) return false
    // Without onRequest nobody asks again. A run that we do not know must then fail, not wait for ever.
    if (slot.asked || (foreign && !known && onRequest === undefined)) {
      slot.left = undefined
      return false
    }
    slot.asked = true
    request(openRequest(slot))
    return true
  }

  function isStaleNotice(lane: Lane, notice: StreamNotice): boolean {
    if (notice.kind !== "expired") return false
    if (notice.requested !== lane.sequence) return true
    // The reason "epoch" says that the request named another run than the log has. So a notice where the
    // reason and our epoch do not agree answers an earlier request.
    if (notice.reason === undefined) return false
    if (lane.epoch === undefined) return notice.reason === "epoch"
    return (notice.reason === "epoch") === (notice.epoch === lane.epoch)
  }

  function processLines(
    final: boolean,
    bytes: Uint8Array | undefined,
    onFrame?: (delivery: MultiplexedDelivery<T>) => void,
  ): number {
    checkSignal()
    if (processing) throw new ChatProtocolError("Reentrant multiplexer push is not allowed")
    if (closed || finished || scanner === undefined) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    const line = scanner
    processing = true
    let accepted = 0
    let queuedInput = false

    try {
      if (!final) {
        line.enqueue(bytes!)
        queuedInput = bytes!.byteLength > 0
        if (queuedInput) heard = true
      }
      while (!closed && !finished) {
        if (stashed) stashed = false
        else {
          try {
            if (!line.next(final)) break
          } catch (err) {
            if (!isolate || !line.stream || !(err instanceof ChatProtocolError) || err.code !== "INVALID_FRAME") throw err
            badLine(line, err)
            continue
          }
        }
        if (signal !== undefined) checkSignal()
        const { sequence, cursor: rawCursor, epoch, end, part, bytes: lineBytes } = line

        let slot = findSlot(line.stream)
        let isNewSlot = false
        if (slot === undefined) {
          slot = unknownStream(line)
          if (slot === undefined) continue
          isNewSlot = true
        }
        const { stream, lane } = slot
        if (slot.state !== "live" && (slot.state !== "rejoining" || isStale(slot, line))) {
          parkedFramesDropped++
          continue
        }

        const epochBeforeParse = slotMutationEpoch
        let next: number
        let parsed: T | undefined
        let held = false
        try {
          if (line.notice !== undefined) throw noticeError(stream, line.notice)
          next = checkFrame(lane, line)
          if (next === -1) {
            slot.duplicatesSuppressed++
            totalDuplicatesSuppressed++
            // A repeated last event tells a reader at the end that nothing follows.
            if (lane.end !== undefined && slot.qCount === 0) {
              finishSlot(slot, lane.epoch ?? (epoch && ownText(epoch)))
              rejoinWaiting()
            }
            continue
          }
          const value = lane.heldBytes + lineBytes
          if (slot.qCount >= maxQueuedFramesPerStream) {
            if (isolate) {
              park(slot, lineBytes, part, line.parts)
              continue
            }
            stashed = !onStreamError
            throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT")
          }
          // With isolate, a stream may use as much as it leaves free, so there is always room for another one.
          const own = isolate ? slot.queuedBytes + lane.heldBytes : 0
          if (slot.queuedBytes + value > slotByteLimit || own + queuedBytes + heldBytes + lineBytes > byteLimit) {
            if (isolate) {
              if (isNewSlot) addSlot(slot)
              park(slot, lineBytes, part, line.parts)
              continue
            }
            stashed = !onStreamError && value <= slotByteLimit && value <= byteLimit
            throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT")
          }
          const payload = part === undefined ? line.data : payloadOf(lane, line, lineBytes, valueByteLimit)
          if (payload === HELD) held = true
          else {
            parsing = true
            try {
              parsed = parse(payload, stream)
            } finally {
              parsing = false
              if (deferredRequests.length > 0) requestAll(deferredRequests.splice(0), request)
            }
          }
        } catch (err) {
          if (signal?.aborted) throw err
          if (isolate && closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
          if (slot.cancellation) {
            dropCancelledFrame(stream)
            continue
          }
          if (slot.lane !== lane) {
            parkedFramesDropped++
            continue
          }
          if (isolate && !slot.active) {
            reportOrThrow(stream, err)
            continue
          }
          streamError(slot, isNewSlot, err)
          continue
        }

        // Re-verify open state, signal, slot identity, and capacity after user `parse` callback.
        if (signal !== undefined) checkSignal()
        if (slotMutationEpoch !== epochBeforeParse || isNewSlot) {
          if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")

          if (slot.cancellation || (isNewSlot && cancelled.has(stream))) {
            dropCancelledFrame(stream)
            continue
          }
          const currentSlot = slots.get(stream)
          if (isNewSlot) {
            if (currentSlot !== undefined) {
              reportOrThrow(stream, new ChatProtocolError("Stream state changed during parse"))
              continue
            }
            if (slots.size >= maxStreams) {
              reportOrThrow(stream, new ChatProtocolError("Too many streams", "STREAM_LIMIT"))
              continue
            }
            addSlot(slot)
          } else if (currentSlot !== slot || !slot.active) {
            reportOrThrow(stream, new ChatProtocolError("Stream state changed during parse"))
            continue
          } else if (slot.lane !== lane) {
            // parse() called resync(), so this line belongs to the old position.
            parkedFramesDropped++
            continue
          }
        }

        const heldBefore = lane.heldBytes
        const newEpoch = epoch !== undefined && lane.epoch === undefined
        advance(lane, line, next)
        if (newEpoch) lane.epoch = ownText(epoch)
        if (part !== undefined) heldBytes += lane.heldBytes - heldBefore
        if (slot.state === "rejoining") {
          setState(slot, "live")
          slot.left = undefined
        }
        if (held) {
          notePeak(slot)
          sendWindow(slot)
          continue
        }

        // A stream with undelivered events stays in order: its next events wait for drain() too.
        const direct = onFrame !== undefined && (!isolate || slot.unreadOffset === slot.qCount)
        const entryBytes = heldBefore + lineBytes
        const target = slot
        const entry: Entry<T> = new Entry(
          stream, makeFrame(stream, sequence, rawCursor, lane.epoch, end, parsed as T), () => ackEntry(target, entry),
          lane, entryBytes, direct ? DELIVERED : WAITING,
        )
        if (part !== undefined) entry.frame.parts = part
        enqueueSlot(slot, entry, entryBytes)
        slot.framesDelivered++
        totalFramesDelivered++
        accepted++
        if (slot.needBytes !== 0) {
          slot.needBytes = slot.valueBytes = 0
          if (resending === slot) {
            resending = undefined
            rejoinBelow = Infinity
            rejoinWaiting()
          }
        }

        if (!direct) readySlots.add(slot)
        else {
          if (slot.unreadOffset === slot.qCount - 1) slot.unreadOffset = slot.qCount
          if (signal !== undefined) checkSignal()
          if (!isolate) onFrame!(entry)
          else {
            try {
              onFrame!(entry)
            } catch (err) {
              if (signal !== undefined) checkSignal()
              if (slot.active && slot.lane === lane && Entry.state(entry) !== ACKED) {
                Entry.setState(entry, WAITING)
                slot.unreadOffset = Math.min(slot.unreadOffset, slot.qCount - 1)
                readySlots.add(slot)
              }
              onStreamError!(stream, asError(err))
            }
          }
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
      } else if (queuedInput) {
        // The caller may reuse its buffer as soon as this call ends.
        line.detach()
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

  function reconnect(): StreamRequest[] {
    checkSignal()
    if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    if (processing) throw new ChatProtocolError("Reentrant multiplexer reconnect is not allowed")
    releaseDecoder()
    scanner = new FrameScanner(maxBytes, maxPendingBytes)
    finished = false
    attachMuxSignal()
    // The old connection is gone, and a request that brought a large value again went with it.
    resending = undefined
    rejoinBelow = Infinity
    let total = queuedBytes + heldBytes
    const open: StreamSlot<T>[] = []
    for (const slot of slots.values()) {
      if (slot.state === "failed") continue
      if (slot.state === "parked") {
        if (!waiting.has(slot) || total > rejoinLimit(slot) || !rejoin(slot)) continue
        total += slot.needBytes
      }
      setState(slot, "live")
      slot.left = undefined
      // A stream that waits only for its last acknowledgements needs nothing more.
      if (slot.lane.end === undefined) open.push(slot)
    }
    const rank = (slot: StreamSlot<T>) => PRIORITIES.indexOf(slot.priority ?? "normal")
    const requests: StreamRequest[] = []
    for (const [stream, returned] of newCancels) {
      if (returned && heard) newCancels.delete(stream)
      else {
        newCancels.set(stream, true)
        requests.push({ type: "cancel", stream })
      }
    }
    heard = false
    for (const slot of open.sort((a, b) => rank(a) - rank(b))) requests.push(openRequest(slot))
    return requests
  }

  function resync(cursor: Cursor): void {
    checkSignal()
    if (closed) throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED")
    const lane = createLane(cursor)
    const slot = slots.get(lane.stream)
    if (!slot?.active) throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM")
    dropParts(slot)
    clearQueue(slot)
    slotMutationEpoch++
    // Without an epoch and without one event since the last resync(), the run before it still counts.
    if (slot.left === undefined || slot.lane.epoch !== undefined) slot.left = { epoch: slot.lane.epoch }
    slot.lane = lane
    setState(slot, "rejoining")
    slot.needBytes = slot.valueBytes = 0
    slot.committedSeq = lane.sequence
    slot.committedCursor = lane.cursor
    slot.committedEpoch = lane.epoch
    try { request(openRequest(slot)) } finally { rejoinWaiting() }
  }

  function ready(): string[] {
    return Array.from(readySlots, slot => slot.stream)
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
      if (Entry.state(entry) === WAITING) {
        Entry.setState(entry, DELIVERED)
        out.push(entry)
      }
    }
    slot.unreadOffset = slot.qCount
    readySlots.delete(slot)
    return out
  }

  function ack(stream: string, sequence?: number): Cursor {
    checkSignal()
    const slot = slots.get(stream)
    if (!slot && isCancelled(stream)) throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED")
    if (!slot) {
      const past = endedByName.get(stream)
      if (past && sequence === past.cursor.afterSequence) return { ...past.cursor }
      throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM")
    }
    if (sequence !== undefined) {
      if (!Number.isSafeInteger(sequence) || sequence < 1) {
        throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE")
      }
      if (sequence === slot.committedSeq) return cursor(stream)!
      if (sequence < slot.committedSeq) {
        throw new ChatProtocolError("Sequence already acknowledged", "INVALID_ACK")
      }
      if (slot.qCount === 0 || Entry.sequence(slot.queue[slot.qHead]!) !== sequence) {
        throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK")
      }
    }
    if (slot.qCount === 0) {
      throw new ChatProtocolError("No unacknowledged frames for stream", "INVALID_ACK")
    }
    const head = slot.queue[slot.qHead]!
    if (Entry.state(head) === WAITING) {
      throw new ChatProtocolError("Expected frame to be delivered before acknowledgement", "INVALID_ACK")
    }
    return ackEntry(slot, head)
  }

  function close(): void {
    closed = true
    finished = true
    slotMutationEpoch++
    releaseDecoder()
    for (const slot of slots.values()) releaseSlot(slot)
    cancelled.clear()
    newCancels.clear()
    endedByName.clear()
    deferredRequests.length = 0
  }

  function stats(): MultiplexerStats
  function stats(stream: string): StreamSlotStats | undefined
  function stats(stream?: string): MultiplexerStats | StreamSlotStats | undefined {
    if (stream !== undefined) {
      const slot = slots.get(stream)
      if (!slot) return undefined
      return {
        stream: slot.stream,
        state: slot.state,
        framesDelivered: slot.framesDelivered,
        duplicatesSuppressed: slot.duplicatesSuppressed,
        queuedFrames: slot.qCount,
        queuedBytes: slot.queuedBytes,
        heldBytes: slot.lane.heldBytes,
        peakQueuedFrames: slot.peakQueuedFrames,
        peakQueuedBytes: slot.peakQueuedBytes,
        committedSequence: slot.committedSeq,
        deliveredSequence: slot.lane.sequence,
      }
    }
    return {
      activeStreams,
      totalStreamsCreated,
      framesDelivered: totalFramesDelivered,
      duplicatesSuppressed: totalDuplicatesSuppressed,
      bytesDecoded: closedBytesDecoded + (scanner ? scanner.decodedBytes : 0),
      bufferedBytes: scanner ? scanner.bufferedBytes + (stashed ? scanner.bytes : 0) : 0,
      peakActiveStreams,
      queuedBytes,
      heldBytes,
      peakQueuedBytes,
      parkedStreams: counts.parked,
      parkedFramesDropped,
      endedStreams,
      failedStreams: counts.failed,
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
    ready,
    ack,
    reconnect,
    resync,
    ended,
    close,
    stats,
  }
}
