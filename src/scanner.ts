import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js"
import type { StreamNotice } from "./protocol.js"
import { decodeWireLine, isBlankLine, type StreamEnd } from "./wire.js"

/**
 * Bytes to frames. After `next()` returns true, this object holds the current frame, so no
 * object is allocated per frame. Copy what you keep before the next call.
 */
export class FrameScanner {
  stream = ""
  sequence = 0
  cursor: number | undefined
  epoch: string | undefined
  end: StreamEnd | undefined
  part: number | undefined
  parts: number | undefined
  notice: StreamNotice | undefined
  data: unknown
  /** UTF-8 length of the current line, excluding LF. */
  bytes = 0
  private readonly decoder: ChatNdjsonDecoder

  constructor(maxFrameBytes?: number, maxPendingBytes?: number) {
    this.decoder = new ChatNdjsonDecoder(maxFrameBytes, maxPendingBytes)
  }

  get decodedBytes(): number {
    return this.decoder.decodedBytes
  }

  get bufferedBytes(): number {
    return this.decoder.bufferedBytes
  }

  enqueue(chunk: Uint8Array): void {
    this.decoder.enqueue(chunk)
  }

  /**
   * Read the next frame. Returns false when more input is needed. After INVALID_FRAME, `stream` holds
   * the name on the bad line, or "", and the next call continues with the line after it.
   */
  next(final = false): boolean {
    let line: string | undefined
    while ((line = this.decoder.nextLine(final)) !== undefined) {
      if (isBlankLine(line)) continue
      let frame
      try {
        frame = decodeWireLine(line)
      } catch (error) {
        const named = error instanceof ChatProtocolError && error.code === "INVALID_FRAME" && JSON.parse(line)
        this.stream = typeof named?.stream === "string" ? named.stream : ""
        throw error
      }
      this.stream = frame.stream
      this.sequence = frame.sequence
      this.cursor = frame.cursor
      this.epoch = frame.epoch
      this.end = frame.end
      this.part = frame.part
      this.parts = frame.parts
      this.notice = frame.notice
      this.data = frame.data
      this.bytes = this.decoder.lastLineBytes
      return true
    }
    this.data = undefined
    return false
  }

  /** Copy unread input, so that the caller may reuse its buffer. */
  detach(): void {}
}
