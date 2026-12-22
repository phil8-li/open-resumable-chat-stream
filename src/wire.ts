import { ChatProtocolError } from "./decoder.js"
import { createSequenceState } from "./sequence.js"

const UTF8_ENCODER = new TextEncoder()
const ENCODE_SCRATCH = new Uint8Array(8192)
const ENCODE_SCRATCH_MAX_CHARS = Math.floor((ENCODE_SCRATCH.byteLength - 1) / 3)
const BATCH_CHAR_FLUSH_THRESHOLD = 4 * 1024 * 1024

// Optional zero-import Node/Bun Buffer fast path (Buffer is a Uint8Array subclass).
// Falls back cleanly to standard WHATWG TextEncoder on browsers/Workers/Deno.
type FastUtf8Buffer = Uint8Array & {
  write(str: string, offset: number, encoding: "utf8"): number
}
type FastUtf8BufferCtor = {
  from(input: string, encoding: "utf8"): Uint8Array
  alloc(size: number): FastUtf8Buffer
}
const gBuffer = (globalThis as { Buffer?: FastUtf8BufferCtor }).Buffer
const FAST_BUFFER: FastUtf8BufferCtor | undefined =
  gBuffer && typeof gBuffer.from === "function" && typeof gBuffer.alloc === "function"
    ? gBuffer
    : undefined

export type Frame<T> = { stream: string; sequence: number; cursor?: number; data: T }
export type Cursor = { stream: string; afterSequence: number; cursor?: number }

export function decodeFrameLine(line: string): Frame<unknown> {
  let value: Frame<unknown>
  try {
    value = JSON.parse(line)
  } catch {
    throw new ChatProtocolError("Invalid frame JSON")
  }
  if (
    !value ||
    typeof value !== "object" ||
    Array.isArray(value) ||
    typeof value.stream !== "string" ||
    !value.stream ||
    !Number.isSafeInteger(value.sequence) ||
    value.sequence < 1 ||
    (value.cursor !== undefined && (!Number.isSafeInteger(value.cursor) || value.cursor < 1)) ||
    !Object.hasOwn(value, "data")
  ) {
    throw new ChatProtocolError("Invalid stream frame")
  }
  return value
}

export function isBlankLine(line: string): boolean {
  const len = line.length
  if (len === 0) return true
  // Fast path: valid JSON objects start with '{' (0x7b), never whitespace.
  if (line.charCodeAt(0) === 123) return false
  return line.trim().length === 0
}

export function checkpointCursor(initial: Cursor): Cursor {
  if (
    !initial ||
    typeof initial !== "object" ||
    typeof initial.stream !== "string" ||
    !initial.stream ||
    !Number.isSafeInteger(initial.afterSequence) ||
    initial.afterSequence < 0
  ) {
    throw new ChatProtocolError("Invalid cursor")
  }
  const { stream, afterSequence, cursor } = initial
  createSequenceState({ lastSequence: afterSequence, lastCursor: cursor })
  return cursor === undefined ? { stream, afterSequence } : { stream, afterSequence, cursor }
}

function serializeFrame<T>(frame: Frame<T>): string {
  if (!frame || typeof frame !== "object" || Array.isArray(frame)) {
    throw new ChatProtocolError("Invalid stream frame")
  }
  const proto = Object.getPrototypeOf(frame)
  const isPlain =
    (proto === Object.prototype || proto === null) &&
    typeof (frame as { toJSON?: unknown }).toJSON !== "function"

  if (!isPlain) {
    let json: string | undefined
    try {
      json = JSON.stringify(frame)
    } catch {
      throw new ChatProtocolError("Invalid stream frame")
    }
    if (typeof json !== "string") throw new ChatProtocolError("Invalid stream frame")
    decodeFrameLine(json)
    return json
  }

  const { stream, sequence, cursor, data } = frame
  if (
    typeof stream !== "string" ||
    !stream ||
    !Number.isSafeInteger(sequence) ||
    sequence < 1 ||
    (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) ||
    !Object.prototype.propertyIsEnumerable.call(frame, "stream") ||
    !Object.prototype.propertyIsEnumerable.call(frame, "sequence") ||
    (cursor !== undefined && !Object.prototype.propertyIsEnumerable.call(frame, "cursor")) ||
    !Object.prototype.propertyIsEnumerable.call(frame, "data") ||
    data === undefined ||
    typeof data === "function" ||
    typeof data === "symbol"
  ) {
    throw new ChatProtocolError("Invalid stream frame")
  }

  const dataHasToJson =
    data !== null &&
    typeof data === "object" &&
    typeof (data as { toJSON?: unknown }).toJSON === "function"

  let json: string
  try {
    json = JSON.stringify(frame)
  } catch {
    throw new ChatProtocolError("Invalid stream frame")
  }
  if (dataHasToJson) {
    // Only fall back to validation when data.toJSON() could have omitted `data`.
    decodeFrameLine(json)
  }
  return json
}

export function encode<T>(frame: Frame<T>): Uint8Array {
  const json = serializeFrame(frame)
  if (FAST_BUFFER !== undefined) {
    const b = FAST_BUFFER.from(json + "\n", "utf8")
    return new Uint8Array(b.buffer, b.byteOffset, b.byteLength)
  }
  if (json.length <= ENCODE_SCRATCH_MAX_CHARS) {
    const { written } = UTF8_ENCODER.encodeInto(json, ENCODE_SCRATCH)
    ENCODE_SCRATCH[written] = 10
    return ENCODE_SCRATCH.slice(0, written + 1)
  }
  return UTF8_ENCODER.encode(json + "\n")
}

/** Encode multiple frames into a single contiguous NDJSON wire buffer. */
export function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array {
  if (FAST_BUFFER !== undefined) {
    let buf: FastUtf8Buffer | undefined
    let pos = 0
    for (const frame of frames) {
      const line = serializeFrame(frame)
      const maxBytes = line.length * 3 + 1
      if (buf === undefined) {
        buf = FAST_BUFFER.alloc(Math.max(4096, maxBytes))
      } else if (pos + maxBytes > buf.byteLength) {
        let nextCap = buf.byteLength * 2
        while (nextCap < pos + maxBytes) nextCap *= 2
        const next = FAST_BUFFER.alloc(nextCap)
        next.set(buf.subarray(0, pos))
        buf = next
      }
      pos += buf.write(line, pos, "utf8")
      buf[pos++] = 10
    }
    if (buf === undefined) return new Uint8Array(0)
    if (pos >= buf.byteLength / 2) {
      return new Uint8Array(buf.buffer, buf.byteOffset, pos)
    }
    const compact = new Uint8Array(pos)
    compact.set(buf.subarray(0, pos))
    return compact
  }

  let lines: string[] = []
  let chars = 0
  let chunks: Uint8Array[] | undefined

  const flush = () => {
    if (lines.length === 0) return
    const encoded = UTF8_ENCODER.encode(lines.join("\n") + "\n")
    lines = []
    chars = 0
    if (chunks === undefined) chunks = [encoded]
    else chunks.push(encoded)
  }

  for (const frame of frames) {
    const line = serializeFrame(frame)
    lines.push(line)
    chars += line.length + 1
    if (chars >= BATCH_CHAR_FLUSH_THRESHOLD) flush()
  }

  if (lines.length === 0 && chunks === undefined) return new Uint8Array(0)
  if (chunks === undefined) {
    return UTF8_ENCODER.encode(lines.join("\n") + "\n")
  }
  flush()
  if (chunks.length === 1) return chunks[0]
  let total = 0
  for (let i = 0; i < chunks.length; i++) total += chunks[i].byteLength
  const out = new Uint8Array(total)
  let offset = 0
  for (let i = 0; i < chunks.length; i++) {
    out.set(chunks[i], offset)
    offset += chunks[i].byteLength
  }
  return out
}
