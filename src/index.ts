import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.ts"
export * from "./decoder.ts"

export type Frame<T> = { stream: string; sequence: number; data: T }
export type Cursor = { stream: string; afterSequence: number }

export function encode<T>(frame: Frame<T>): Uint8Array {
  const json = JSON.stringify(frame)
  validate(JSON.parse(json))
  return new TextEncoder().encode(json + "\n")
}

function validate(value: Frame<unknown>): void {
  if (
    !value ||
    typeof value.stream !== "string" ||
    !value.stream ||
    !Number.isSafeInteger(value.sequence) ||
    value.sequence < 1 ||
    !Object.hasOwn(value, "data")
  )
    throw new ChatProtocolError("Invalid stream frame")
}

/** Start one reader per connection. Commit the returned cursor only after a successful delivery. */
export function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number) {
  const decoder = new ChatNdjsonDecoder(maxBytes)
  const { stream } = initial
  let last = initial.afterSequence
  if (!stream || !Number.isSafeInteger(last) || last < 0)
    throw new ChatProtocolError("Invalid cursor")
  let closed = false
  function deliver(lines: Iterable<string>, accept: (value: Frame<T>) => undefined) {
    if (closed) throw new ChatProtocolError("Reader closed")
    closed = true
    for (const line of lines) {
      if (!line.trim()) continue
      const frame = JSON.parse(line)
      validate(frame)
      if (frame.stream !== stream) throw new ChatProtocolError("Wrong stream")
      if (frame.sequence <= last) continue
      if (frame.sequence !== last + 1) throw new ChatProtocolError("Missing frame")
      const value = parse(frame.data)
      if (accept({ stream, sequence: frame.sequence, data: value }) !== undefined)
        throw new ChatProtocolError("Expected synchronous callback returning undefined")
      last++
    }
    closed = false
  }
  return {
    cursor: (): Cursor => ({ stream, afterSequence: last }),
    push: (bytes: Uint8Array, accept: (value: Frame<T>) => undefined) =>
      deliver(decoder.push(bytes), accept),
    finish(accept: (value: Frame<T>) => undefined) {
      deliver(decoder.finish(), accept)
      closed = true
    },
  }
}
