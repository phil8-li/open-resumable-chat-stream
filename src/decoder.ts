export const CHAT_STREAM_MAX_FRAME_BYTES = 8 * 1024 * 1024

// Stateless single-shot UTF-8 decoder (fatal: true resets automatically per call).
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true })

export type ChatErrorCode =
  | "DECODER_FAILED"
  | "FRAME_BYTE_LIMIT"
  | "INVALID_ACK"
  | "INVALID_CALLBACK"
  | "INVALID_CHUNK"
  | "INVALID_CURSOR"
  | "INVALID_FRAME"
  | "INVALID_JSON"
  | "INVALID_OPTIONS"
  | "INVALID_SEQUENCE"
  | "INVALID_SEQUENCE_STATE"
  | "INVALID_UTF8"
  | "MIXED_SEQUENCE_MODE"
  | "PARSE_ERROR"
  | "PENDING_BYTE_LIMIT"
  | "PENDING_CHUNK_LIMIT"
  | "PROTOCOL_ERROR"
  | "QUEUE_BYTE_LIMIT"
  | "QUEUE_FRAME_LIMIT"
  | "READER_CLOSED"
  | "REPLAY_CONFLICT"
  | "REPLAY_UNVERIFIED"
  | "REPLAY_WINDOW_EXPIRED"
  | "REQUEST_REJECTED"
  | "SEQUENCE_GAP"
  | "STREAM_CANCELLED"
  | "STREAM_ENDED"
  | "STREAM_LIMIT"
  | "UNKNOWN_STREAM"
  | "WRONG_STREAM"

const INITIAL_PARTIAL_BUFFER_BYTES = 512
const BATCH_WINDOW_BYTES = 16384

function copyBytes(chunk: Uint8Array, offset = 0): Uint8Array {
  const view = offset === 0 ? chunk : chunk.subarray(offset)
  const copy = new Uint8Array(view.byteLength)
  copy.set(view)
  return copy
}

function describeValueType(value: unknown): string {
  if (value === null) return "null"
  if (value === undefined) return "undefined"
  const t = typeof value
  if (t !== "object") return t
  if (Array.isArray(value)) return "Array"
  const tag = Object.prototype.toString.call(value).slice(8, -1)
  return tag === "Object" ? "object" : tag
}

function isByteChunk(value: unknown): value is Uint8Array {
  return (
    value instanceof Uint8Array ||
    (ArrayBuffer.isView(value) && (value as { BYTES_PER_ELEMENT?: unknown }).BYTES_PER_ELEMENT === 1)
  )
}

/** What a refused HTTP response said. Only with `errorDetails` of `fetchFrames`. */
export type HttpErrorDetails = {
  status: number
  /** What the body was. Only "json" and "text" can give a message. "unusable": cut, broken, binary, or not an error text. */
  body: "json" | "text" | "html" | "empty" | "unusable"
  /** For a person, from the server. Show it as text, never as HTML. */
  message?: string
  code?: string | number
  type?: string
  /** Reading stopped at 16 KiB. An unusable prefix needs no further read to check for EOF. */
  truncated?: true
}

export class ChatProtocolError extends Error {
  declare readonly http?: HttpErrorDetails
  constructor(message: string, readonly code: ChatErrorCode = "PROTOCOL_ERROR") {
    super(message)
    this.name = "ChatProtocolError"
  }
}

export class ChatNdjsonDecoder {
  private buffer: Uint8Array | undefined
  private bytes = 0
  private readonly maxFrameBytes: number
  private readonly maxPendingBytes: number | undefined

  // Two-slot unread queue with an offset cursor avoids subarray() and shift() per line.
  private headChunk: Uint8Array | undefined
  private headOffset = 0
  private headDetached = false
  private nextChunk: Uint8Array | undefined
  private nextDetached = false
  private pendingBytes = 0

  // Optimistic batch-decoded slice of complete lines within headChunk (capped at 16 KiB).
  private batchText: string | undefined
  private batchCharPos = 0
  private batchIsAscii = false
  private batchByteEnd = 0
  // End offset of a window that failed UTF-8 batch decoding, to avoid quadratic retries.
  private badBatchEnd = -1

  private failed = false
  private _decodedBytes = 0
  private _lastLineBytes = 0

  constructor(maxFrameBytes = CHAT_STREAM_MAX_FRAME_BYTES, maxPendingBytes?: number) {
    if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
      throw new ChatProtocolError("The chat frame limit maxFrameBytes is invalid.", "INVALID_OPTIONS")
    }
    if (maxPendingBytes !== undefined && (!Number.isSafeInteger(maxPendingBytes) || maxPendingBytes < 1)) {
      throw new ChatProtocolError("The pending byte limit maxPendingBytes is invalid.", "INVALID_OPTIONS")
    }
    this.maxFrameBytes = maxFrameBytes
    this.maxPendingBytes = maxPendingBytes
  }

  /** Total UTF-8 bytes decoded across completed lines (including LF delimiters). */
  get decodedBytes(): number {
    return this._decodedBytes
  }

  /** Current bytes retained in the partial-line buffer plus unread pending chunks. */
  get bufferedBytes(): number {
    return this.bytes + this.pendingBytes
  }

  /** UTF-8 byte length of the most recently emitted line (excluding LF). */
  get lastLineBytes(): number {
    return this._lastLineBytes
  }

  /** Enqueue one chunk while enforcing chunk-count and opt-in pending byte budgets. */
  enqueue(chunk: Uint8Array): void {
    if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
    if (!isByteChunk(chunk)) {
      throw new ChatProtocolError(
        `Expected Uint8Array chunks but got ${describeValueType(chunk)}. Convert the source with fromMessages() or fromSse().`,
        "INVALID_CHUNK",
      )
    }
    const len = chunk.byteLength
    if (len === 0) return
    // Allow a previous unread tail and one new chunk, never an unbounded queue.
    if (this.headChunk !== undefined && this.nextChunk !== undefined) {
      throw new ChatProtocolError("Drain pending input before pushing another chunk.", "PENDING_CHUNK_LIMIT")
    }
    if (this.maxPendingBytes !== undefined && len > this.maxPendingBytes - this.pendingBytes) {
      throw new ChatProtocolError("Pending decoder input exceeds byte limit.", "PENDING_BYTE_LIMIT")
    }
    if (this.headChunk === undefined) {
      this.headChunk = chunk
      this.headOffset = 0
      this.headDetached = false
      this.badBatchEnd = -1
    } else {
      this.nextChunk = chunk
      this.nextDetached = false
    }
    this.pendingBytes += len
  }

  /** Copy unread input of queued chunks into standalone memory so callers may reuse read buffers. */
  detach(): void {
    if (this.headChunk === undefined) return
    if (!this.headDetached) {
      const off = this.headOffset
      this.headChunk = copyBytes(this.headChunk, off)
      this.headOffset = 0
      if (this.batchText !== undefined) {
        this.batchByteEnd -= off
      }
      if (this.badBatchEnd >= 0) {
        this.badBatchEnd = this.badBatchEnd > off ? this.badBatchEnd - off : -1
      }
      this.headDetached = true
    }
    if (this.nextChunk !== undefined && !this.nextDetached) {
      this.nextChunk = copyBytes(this.nextChunk)
      this.nextDetached = true
    }
  }

  push(chunk: Uint8Array): Generator<string> {
    if (!this.failed) this.enqueue(chunk)
    return this.drain(false)
  }

  finish(): Generator<string> {
    return this.drain(true)
  }

  /**
   * Non-generator hot path: synchronously emits every complete line in `chunk`
   * without allocating a generator or per-line iterator results.
   */
  pushEach(chunk: Uint8Array, onLine: (line: string) => void): void {
    this.enqueue(chunk)
    this.drainEach(false, onLine)
  }

  /** Non-generator hot path counterpart to `finish()`. */
  finishEach(onLine: (line: string) => void): void {
    this.drainEach(true, onLine)
  }

  /**
   * Pull the next complete line without allocating a generator.
   * Returns `undefined` when no further complete lines are available.
   */
  nextLine(final = false): string | undefined {
    while (true) {
      if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
      if (this.batchText !== undefined) {
        return this.consumeBatchLine()
      }
      const chunk = this.headChunk
      if (chunk === undefined) break
      const offset = this.headOffset
      const len = chunk.byteLength
      const newline = chunk.indexOf(10, offset)
      if (newline < 0) {
        this.advanceHeadToNext()
        this.appendSlice(chunk, offset, len)
        continue
      }
      // Optimistic batch UTF-8 decode only when bytes remain after the first newline.
      if (
        this.bytes === 0 &&
        offset >= this.badBatchEnd &&
        newline + 1 < len &&
        this.tryStartBatch(chunk, offset, len, newline)
      ) {
        return this.consumeBatchLine()
      }
      const lineLen = newline - offset
      const nextOffset = newline + 1
      if (nextOffset === len) {
        this.advanceHeadToNext()
      } else {
        this.headOffset = nextOffset
        this.pendingBytes -= lineLen + 1
      }
      if (this.bytes === 0) {
        if (lineLen > this.maxFrameBytes) {
          this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT")
        }
        const line = lineLen === 0 ? "" : this.decodeView(chunk.subarray(offset, newline))
        this._lastLineBytes = lineLen
        this._decodedBytes += lineLen + 1
        return line
      }
      if (lineLen > 0) this.appendSlice(chunk, offset, newline)
      const totalLineBytes = this.bytes
      const line = this.take()
      this._lastLineBytes = totalLineBytes
      this._decodedBytes += totalLineBytes + 1
      return line
    }
    if (final && this.bytes > 0) {
      const totalLineBytes = this.bytes
      const line = this.take()
      this._lastLineBytes = totalLineBytes
      this._decodedBytes += totalLineBytes
      return line
    }
    return undefined
  }

  private *drain(final: boolean): Generator<string> {
    while (true) {
      const line = this.nextLine(final)
      if (line === undefined) return
      yield line
    }
  }

  private drainEach(final: boolean, onLine: (line: string) => void): void {
    while (true) {
      if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
      while (this.batchText !== undefined) {
        onLine(this.consumeBatchLine())
        if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
      }
      const chunk = this.headChunk
      if (chunk === undefined) break
      const offset = this.headOffset
      const len = chunk.byteLength
      const newline = chunk.indexOf(10, offset)
      if (newline < 0) {
        this.advanceHeadToNext()
        this.appendSlice(chunk, offset, len)
        continue
      }
      if (
        this.bytes === 0 &&
        offset >= this.badBatchEnd &&
        newline + 1 < len &&
        this.tryStartBatch(chunk, offset, len, newline)
      ) {
        continue
      }
      const lineLen = newline - offset
      const nextOffset = newline + 1
      if (nextOffset === len) {
        this.advanceHeadToNext()
      } else {
        this.headOffset = nextOffset
        this.pendingBytes -= lineLen + 1
      }
      if (this.bytes === 0) {
        if (lineLen > this.maxFrameBytes) {
          this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT")
        }
        const line = lineLen === 0 ? "" : this.decodeView(chunk.subarray(offset, newline))
        this._lastLineBytes = lineLen
        this._decodedBytes += lineLen + 1
        onLine(line)
      } else {
        if (lineLen > 0) this.appendSlice(chunk, offset, newline)
        const totalLineBytes = this.bytes
        const line = this.take()
        this._lastLineBytes = totalLineBytes
        this._decodedBytes += totalLineBytes + 1
        onLine(line)
      }
    }
    if (final && this.bytes > 0) {
      const totalLineBytes = this.bytes
      const line = this.take()
      this._lastLineBytes = totalLineBytes
      this._decodedBytes += totalLineBytes
      onLine(line)
    }
  }

  /**
   * When >= 2 complete lines reside inside `chunk` within a window of `min(16 KiB, maxFrameBytes)`,
   * decode the slice in a single TextDecoder call. On invalid UTF-8 anywhere in the window,
   * remember `windowEnd + 1` and fall back to linear line-by-line decoding up to that boundary.
   */
  private tryStartBatch(chunk: Uint8Array, offset: number, len: number, firstNewline: number): boolean {
    const windowLimit = this.maxFrameBytes < BATCH_WINDOW_BYTES ? this.maxFrameBytes : BATCH_WINDOW_BYTES
    const searchLimit = offset + windowLimit
    if (firstNewline >= searchLimit) return false
    const end = searchLimit < len ? searchLimit : len - 1
    const windowEnd = chunk[end] === 10 ? end : chunk.lastIndexOf(10, end)
    if (windowEnd <= firstNewline) return false
    const span = windowEnd - offset
    let text: string
    try {
      text = UTF8_DECODER.decode(chunk.subarray(offset, windowEnd))
    } catch {
      this.badBatchEnd = windowEnd + 1
      return false
    }
    this.batchText = text
    this.batchCharPos = 0
    this.batchIsAscii = text.length === span
    this.batchByteEnd = windowEnd
    return true
  }

  private consumeBatchLine(): string {
    const text = this.batchText!
    const chunk = this.headChunk!
    const startChar = this.batchCharPos
    const nlChar = text.indexOf("\n", startChar)
    const offset = this.headOffset

    if (nlChar >= 0) {
      // TextDecoder already stripped at most one BOM at startChar === 0; match per-line BOM stripping on subsequent lines.
      const bomSkip =
        !this.batchIsAscii && startChar > 0 && startChar < nlChar && text.charCodeAt(startChar) === 0xfeff
          ? 1
          : 0
      const lineStart = startChar + bomSkip
      const line = lineStart === nlChar ? "" : text.slice(lineStart, nlChar)
      const lineBytes = this.batchIsAscii
        ? nlChar - startChar
        : chunk.indexOf(10, offset) - offset
      this.batchCharPos = nlChar + 1
      this.headOffset = offset + lineBytes + 1
      this.pendingBytes -= lineBytes + 1
      this._lastLineBytes = lineBytes
      this._decodedBytes += lineBytes + 1
      return line
    }

    // Final line in the batch window, terminated at batchByteEnd.
    const bomSkip =
      !this.batchIsAscii && startChar > 0 && startChar < text.length && text.charCodeAt(startChar) === 0xfeff
        ? 1
        : 0
    const lineStart = startChar + bomSkip
    const line = lineStart === text.length ? "" : text.slice(lineStart)
    const lineBytes = this.batchByteEnd - offset
    const nextOffset = this.batchByteEnd + 1
    this.batchText = undefined
    if (nextOffset === chunk.byteLength) {
      this.advanceHeadToNext()
    } else {
      this.headOffset = nextOffset
      this.pendingBytes -= lineBytes + 1
    }
    this._lastLineBytes = lineBytes
    this._decodedBytes += lineBytes + 1
    return line
  }

  private advanceHeadToNext(): void {
    this.batchText = undefined
    this.badBatchEnd = -1
    if (this.headChunk !== undefined) {
      this.pendingBytes -= this.headChunk.byteLength - this.headOffset
    }
    this.headChunk = this.nextChunk
    this.headOffset = 0
    this.headDetached = this.nextDetached
    this.nextChunk = undefined
    this.nextDetached = false
  }

  private fail(message: string, code: ChatErrorCode): never {
    this.failed = true
    this.batchText = undefined
    this.badBatchEnd = -1
    this.headChunk = undefined
    this.headOffset = 0
    this.headDetached = false
    this.nextChunk = undefined
    this.nextDetached = false
    this.pendingBytes = 0
    this.bytes = 0
    this.buffer = undefined
    throw new ChatProtocolError(message, code)
  }

  private appendSlice(chunk: Uint8Array, start: number, end: number): void {
    const len = end - start
    if (this.bytes + len > this.maxFrameBytes) {
      this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT")
    }
    const required = this.bytes + len
    let buf = this.buffer
    if (buf === undefined) {
      buf = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, INITIAL_PARTIAL_BUFFER_BYTES)))
      this.buffer = buf
    } else if (required > buf.byteLength) {
      const next = new Uint8Array(
        Math.min(this.maxFrameBytes, Math.max(required, buf.byteLength * 2)),
      )
      next.set(buf.subarray(0, this.bytes))
      buf = next
      this.buffer = buf
    }
    buf.set(start === 0 && end === chunk.byteLength ? chunk : chunk.subarray(start, end), this.bytes)
    this.bytes = required
  }

  private decodeView(view: Uint8Array): string {
    try {
      return UTF8_DECODER.decode(view)
    } catch {
      this.fail("The chat stream returned invalid UTF-8.", "INVALID_UTF8")
    }
  }

  private take(): string {
    const buf = this.buffer!
    const len = this.bytes
    this.bytes = 0
    return this.decodeView(buf.subarray(0, len))
  }
}
