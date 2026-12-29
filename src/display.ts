import { ChatProtocolError } from "./decoder.js"
import { advance, checkFrame, createLane, laneCursor } from "./lane.js"
import type { Retry } from "./protocol.js"
import type { FrameDelivery } from "./reader.js"
import { classifyStreamError } from "./sequence.js"
import { checkpointCursor, isEpoch, isStreamEnd, type Cursor, type Frame, type RawFrame, type StreamEnd } from "./wire.js"

export type { Retry } from "./protocol.js"

/** One event of an ordinary stream. `stream`, `epoch` and `end` count when they have the types of a `Frame`. */
export type DisplayEvent = { sequence: number; cursor?: number }

export type DisplayEvents<E> = AsyncIterable<E> | Iterable<E>

/** An open stream, or a function that opens it after a cursor. */
export type DisplaySource<E> =
  | DisplayEvents<E>
  | ((cursor: Cursor, signal?: AbortSignal) => DisplayEvents<E> | Promise<DisplayEvents<E>>)

export type DisplayOptions<E> = {
  /** The last saved position. A reader knows it; every other source needs it. */
  cursor?: Cursor
  /** Show one event. A promise is awaited. An error stops everything before the position moves. */
  display: (event: E, cursor: Cursor) => unknown
  /** Store the position. Runs after `display` succeeded, and before `ack()`. A promise is awaited. */
  save: (cursor: Cursor, event: E) => unknown
  /** Open the source again after an interruption. Only for a function source. Never repeats a failed `display` or `save`. */
  retry?: Retry
  /** Goes to a function source, and is checked before each event. */
  signal?: AbortSignal
}

/** Where the stream stopped, and how it ended when it says so. */
export type DisplayResult = { cursor: Cursor; end?: StreamEnd }

/** What a reader or a session stream knows about itself. */
type Watched = { committed?: () => Cursor; ended?: StreamEnd | (() => StreamEnd | undefined) }

function isIterable(value: unknown): value is DisplayEvents<unknown> & Watched {
  return typeof value === "object" && value !== null &&
    (typeof (value as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function" ||
     typeof (value as Iterable<unknown>)[Symbol.iterator] === "function")
}

function isDelivery(value: unknown): value is FrameDelivery<unknown> {
  const { frame, ack } = (value ?? {}) as Partial<FrameDelivery<unknown>>
  return typeof ack === "function" && typeof frame === "object" && frame !== null
}

/** The position after a delivery: what `ack()` returns. Deliveries of 0.1.0 do not show it, so it comes from the frame. */
function deliveredCursor({ frame, cursor: own }: FrameDelivery<unknown>, last: Cursor): Cursor {
  const { stream, sequence, cursor, epoch } = frame
  const next = checkpointCursor(own ?? {
    ...last, afterSequence: sequence, ...(cursor !== undefined && { cursor }), ...(epoch !== undefined && { epoch }),
  })
  if (stream !== last.stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
  if (next.afterSequence <= last.afterSequence || (last.epoch !== undefined && next.epoch !== last.epoch)) throw notAtCursor()
  return next
}

function notAtCursor() {
  return new ChatProtocolError("The source does not start at cursor", "INVALID_CURSOR")
}

function wait(delayMs: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const stop = () => { clearTimeout(timer); reject(signal!.reason) }
    const timer = setTimeout(() => { signal?.removeEventListener("abort", stop); resolve() }, delayMs)
    signal?.addEventListener("abort", stop, { once: true })
    if (signal?.aborted) stop()
  })
}

/**
 * Show each event, then save its position, then acknowledge it. The position moves only when `display` succeeded.
 * An error of `display` or `save` is thrown unchanged, and nobody tries again. Call this function again with the
 * saved cursor to continue at the first event that is not saved. If the process dies between `display` and `save`,
 * that event is shown again: delivery is at least once.
 */
export function consumeDisplayed<E extends DisplayEvent | FrameDelivery<unknown>>(
  source: DisplaySource<E>,
  // One signature: with two overloads, a source written as an arrow function loses the type of its events.
  options: DisplayOptions<E extends FrameDelivery<infer T> ? Frame<T> : E>,
): Promise<DisplayResult>
export async function consumeDisplayed(source: DisplaySource<any>, options: DisplayOptions<any>): Promise<DisplayResult> {
  const { cursor: start, display, save, retry, signal } = options ?? {} as DisplayOptions<unknown>
  const open = typeof source === "function" ? source : undefined
  if (open === undefined && !isIterable(source)) {
    throw new ChatProtocolError("Expected source to be an iterable or a function that returns one", "INVALID_OPTIONS")
  }
  for (const [name, hook] of Object.entries({ display, save })) {
    if (typeof hook !== "function") throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
  }
  if (retry !== undefined && (open === undefined || typeof retry?.next !== "function" || typeof retry.progress !== "function" ||
      (retry.wait !== undefined && typeof retry.wait !== "function"))) {
    throw new ChatProtocolError("Invalid retry: it needs a retry policy and a function source", "INVALID_OPTIONS")
  }
  if (signal !== undefined && typeof signal?.throwIfAborted !== "function") throw new ChatProtocolError("Invalid signal", "INVALID_OPTIONS")
  const known = open === undefined ? (source as Watched).committed?.() : undefined
  if (known === undefined && start === undefined) throw new ChatProtocolError("This source needs cursor", "INVALID_OPTIONS")
  /** The last saved position. */
  let last = checkpointCursor(known ?? start!)
  let end: StreamEnd | undefined
  let failure: { error: unknown } | undefined

  while (true) {
    const lane = createLane(last)
    let interruption: unknown
    try {
      signal?.throwIfAborted()
      const events = open === undefined ? source : await open({ ...last }, signal)
      if (!isIterable(events)) throw new ChatProtocolError("Expected source to return an iterable", "INVALID_OPTIONS")
      const from = events.committed?.()
      // A reader that starts on another stream, too early, or on another run would show wrong or old events.
      if (from !== undefined) {
        if (from.stream !== last.stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
        if (from.afterSequence < last.afterSequence || (last.epoch !== undefined && from.epoch !== last.epoch)) {
          throw notAtCursor()
        }
      }
      for await (const item of events) {
        signal?.throwIfAborted()
        const delivery = isDelivery(item) ? item : undefined
        let next: Cursor
        if (delivery) {
          const synced = events.committed?.() // a snapshot moves a reader between two events
          if (synced !== undefined) {
            if (synced.stream !== last.stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
            last = synced
          }
          next = deliveredCursor(delivery, last)
        } else {
          const { stream, sequence, cursor, epoch, end: mark } = (item ?? {}) as Partial<RawFrame>
          if (typeof stream === "string" && stream !== last.stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
          const frame: RawFrame = {
            stream: last.stream, sequence: sequence as number, data: undefined,
            ...(cursor !== undefined && { cursor }), ...(isEpoch(epoch) && { epoch }), ...(isStreamEnd(mark) && { end: mark }),
          }
          const position = checkFrame(lane, frame)
          if (position === -1) {
            // A repeated last event only brings the end.
            if ((end = lane.end) !== undefined) break
            continue
          }
          advance(lane, frame, position)
          next = laneCursor(lane)
        }
        const event = delivery ? delivery.frame : item
        try {
          retry?.progress(true)
          await display(event, { ...next })
          await save({ ...next }, event)
          delivery?.ack()
        } catch (error) {
          // Set before the source closes, so that an error while it closes does not hide this one.
          failure = { error }
          break
        }
        last = next
        end = delivery ? (isStreamEnd(delivery.frame.end) ? delivery.frame.end : undefined) : lane.end
        if (end !== undefined) break
        signal?.throwIfAborted()
      }
      if (failure === undefined) {
        // Read now, not before: a source that starts at its end learns it without an event.
        const ended = typeof events.ended === "function" ? events.ended() : events.ended
        end ??= isStreamEnd(ended) ? ended : undefined
        return { cursor: { ...(events.committed?.() ?? last) }, ...(end !== undefined && { end }) }
      }
    } catch (error) {
      interruption = error
    }
    if (failure !== undefined) throw failure.error
    // Nothing follows the last event, so a break after it changes nothing.
    if (end !== undefined) return { cursor: { ...last }, end }
    if (retry === undefined || !classifyStreamError(interruption, signal).recoverable) throw interruption
    const delayMs = retry.next(interruption)
    if (delayMs === undefined) throw interruption
    if (!(delayMs >= 0 && delayMs < 2 ** 31)) throw new ChatProtocolError("Invalid retry: next must give milliseconds", "INVALID_OPTIONS")
    await (retry.wait ? retry.wait(delayMs, signal) : wait(delayMs, signal))
  }
}
