export const CHAT_STREAM_MAX_FRAME_BYTES = 8 * 1024 * 1024

export class ChatProtocolError extends Error {
  constructor(message: string) {
    super(message)
    this.name = "ChatProtocolError"
  }
}

export class ChatNdjsonDecoder {
  private buffer: Uint8Array
  private bytes = 0
  private readonly maxFrameBytes: number

  constructor(maxFrameBytes = CHAT_STREAM_MAX_FRAME_BYTES) {
    if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
      throw new ChatProtocolError("The chat frame limit is invalid.")
    }
    this.maxFrameBytes = maxFrameBytes
    this.buffer = new Uint8Array(Math.min(maxFrameBytes, 64 * 1024))
  }

  *push(chunk: Uint8Array): Generator<string> {
    let offset = 0
    while (offset < chunk.byteLength) {
      const newline = chunk.indexOf(10, offset)
      const end = newline === -1 ? chunk.byteLength : newline
      this.append(chunk.subarray(offset, end))
      if (newline === -1) return
      yield this.take()
      offset = newline + 1
    }
  }

  *finish(): Generator<string> {
    if (this.bytes) yield this.take()
  }

  private append(part: Uint8Array): void {
    if (this.bytes + part.byteLength > this.maxFrameBytes) {
      throw new ChatProtocolError("The chat stream returned an oversized frame.")
    }
    const required = this.bytes + part.byteLength
    if (required > this.buffer.byteLength) {
      const next = new Uint8Array(
        Math.min(this.maxFrameBytes, Math.max(required, this.buffer.byteLength * 2)),
      )
      next.set(this.buffer.subarray(0, this.bytes))
      this.buffer = next
    }
    this.buffer.set(part, this.bytes)
    this.bytes = required
  }

  private take(): string {
    const decoder = new TextDecoder("utf-8", { fatal: true })
    try {
      return decoder.decode(this.buffer.subarray(0, this.bytes))
    } catch {
      throw new ChatProtocolError("The chat stream returned invalid UTF-8.")
    } finally {
      this.bytes = 0
    }
  }
}
