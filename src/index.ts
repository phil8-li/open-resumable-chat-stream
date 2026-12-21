import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js"
import { applySequence, createSequenceState } from "./sequence.js"
export * from "./decoder.js"
export * from "./sequence.js"

export type Frame<T> = { stream: string; sequence: number; cursor?: number; data: T }
export type Cursor = { stream: string; afterSequence: number; cursor?: number }

export function encode<T>(frame: Frame<T>): Uint8Array {
  const json = JSON.stringify(frame)
  decode(json)
  return new TextEncoder().encode(json + "\n")
}

function decode(line: string): Frame<unknown> {
  let value: Frame<unknown>
  try {
    value = JSON.parse(line)
  } catch {
    throw new ChatProtocolError("Invalid frame JSON")
  }
  if (!value || typeof value.stream !== "string" || !value.stream ||
      !Number.isSafeInteger(value.sequence) || value.sequence < 1 ||
      (value.cursor !== undefined && (!Number.isSafeInteger(value.cursor) || value.cursor < 1)) ||
      !Object.hasOwn(value, "data")) throw new ChatProtocolError("Invalid stream frame")
  return value
}

function checkpoint(initial: Cursor): Cursor {
  if (!initial || typeof initial.stream !== "string" || !initial.stream ||
      !Number.isSafeInteger(initial.afterSequence) || initial.afterSequence < 0)
    throw new ChatProtocolError("Invalid cursor")
  const { stream, afterSequence, cursor } = initial
  createSequenceState({ lastSequence: afterSequence, lastCursor: cursor })
  return cursor === undefined ? { stream, afterSequence } : { stream, afterSequence, cursor }
}

// Validate on a copy. Never expose the candidate checkpoint to the handler.
function prepare<T>(line: string, position: Cursor, parse: (data: unknown) => T, full = false) {
  if (!line.trim()) return
  const { stream, sequence, cursor, data } = decode(line)
  if (stream !== position.stream) throw new ChatProtocolError("Wrong stream")
  const state = createSequenceState({ lastSequence: position.afterSequence, lastCursor: position.cursor })
  if (!applySequence({ sequence, cursor }, state)) return
  if (full) throw new ChatProtocolError("Too many unacknowledged frames")
  const frame: Frame<T> = { stream, sequence, data: parse(data) }
  if (cursor !== undefined) frame.cursor = cursor
  const next = { ...position, afterSequence: sequence }
  // Preserve the legacy cursorless wire shape; afterSequence is its implicit cursor.
  if (cursor !== undefined || position.cursor !== undefined) next.cursor = state.lastCursor
  return { frame, next }
}

/** Start one reader per connection. Commit only after successful synchronous delivery. */
export function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number, signal?: AbortSignal) {
  signal?.throwIfAborted()
  const decoder = new ChatNdjsonDecoder(maxBytes)
  let position = checkpoint(initial)
  let closed = false
  type Accept = (value: Frame<T>) => undefined
  function deliver(final: boolean, accept: Accept, bytes?: Uint8Array) {
    signal?.throwIfAborted()
    if (closed) throw new ChatProtocolError("Reader closed")
    closed = true
    for (const line of bytes ? decoder.push(bytes) : decoder.finish()) {
      const delivery = prepare(line, position, parse)
      if (!delivery) continue
      signal?.throwIfAborted()
      if (accept(delivery.frame) !== undefined)
        throw new ChatProtocolError("Expected synchronous callback returning undefined")
      signal?.throwIfAborted()
      position = delivery.next
    }
    closed = final
  }
  return {
    cursor: (): Cursor => ({ ...position }),
    push: (bytes: Uint8Array, accept: Accept) => deliver(false, accept, bytes),
    finish: (accept: Accept) => deliver(true, accept),
  }
}

// Cancel a pending pull even if the underlying transport ignores cancellation.
async function pull(input: AsyncIterator<Uint8Array>, signal?: AbortSignal) {
  if (!signal) return input.next()
  signal.throwIfAborted()
  let abort: () => void
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason)
    signal.addEventListener("abort", abort, { once: true })
  })
  try {
    return await Promise.race([input.next(), cancelled])
  } finally {
    signal.removeEventListener("abort", abort!)
  }
}

/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export async function* readFrames<T>(source: AsyncIterable<Uint8Array>, options: {
  cursor: Cursor
  parse: (value: unknown) => T
  maxBytes?: number
  maxQueuedFrames?: number
  signal?: AbortSignal
}): AsyncGenerator<{ frame: Frame<T>; ack: () => Cursor }> {
  const { signal, parse, maxQueuedFrames = 1 } = options
  signal?.throwIfAborted()
  if (!Number.isSafeInteger(maxQueuedFrames) || maxQueuedFrames < 1)
    throw new ChatProtocolError("Invalid frame queue limit")
  const decoder = new ChatNdjsonDecoder(options.maxBytes)
  let committed = checkpoint(options.cursor)
  let delivered = committed
  const input = source[Symbol.asyncIterator]()
  let ended = false
  let closed = false
  let failed = false
  try {
    while (!ended) {
      const result = await pull(input, signal)
      signal?.throwIfAborted()
      ended = !!result.done
      for (const line of result.done ? decoder.finish() : decoder.push(result.value)) {
        const full = delivered.afterSequence - committed.afterSequence >= maxQueuedFrames
        const delivery = prepare(line, delivered, parse, full)
        if (!delivery) continue
        const { frame, next } = delivery
        delivered = next
        signal?.throwIfAborted()
        yield { frame, ack() {
          if (next.afterSequence > committed.afterSequence) {
            signal?.throwIfAborted()
            if (closed || next.afterSequence !== committed.afterSequence + 1)
              throw new ChatProtocolError("Expected in-order acknowledgement on an open reader")
            committed = next
          }
          return { ...next }
        } }
        signal?.throwIfAborted()
      }
    }
  } catch (error) {
    failed = true
    throw error
  } finally {
    closed = true
    if (!ended) {
      const cleanup = Promise.resolve().then(() => input.return?.())
      // A generator blocked in next() may never resolve return() after abort.
      if (signal?.aborted) void cleanup.catch(() => {})
      else if (failed) await cleanup.catch(() => {}) // preserve the original failure
      else await cleanup
    }
  }
}
