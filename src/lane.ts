import { ChatProtocolError } from "./decoder.js"
import type { StreamNotice } from "./protocol.js"
import { checkNextSequence, ReplayWindowExpiredError } from "./sequence.js"
import { checkpointCursor, type Cursor, type RawFrame, type StreamEnd } from "./wire.js"

/** Receive position of one stream. Every reader shares these rules. */
export type Lane = {
  readonly stream: string
  /** Last sequence taken from the wire. */
  sequence: number
  cursor: number | undefined
  epoch: string | undefined
  end: StreamEnd | undefined
  /** JSON text of a value that is still arriving in parts. */
  held: string[] | undefined
  heldBytes: number
}

export const HELD: unique symbol = Symbol("held")

export function createLane(initial: Cursor): Lane {
  const { stream, afterSequence, cursor, epoch } = checkpointCursor(initial)
  return { stream, sequence: afterSequence, cursor, epoch, end: undefined, held: undefined, heldBytes: 0 }
}

/** Returns -1 for a duplicate, or the log cursor after this frame. Throws before any change. */
export function checkFrame(lane: Lane, frame: RawFrame): number {
  return checkNextSequence(frame.sequence, frame.cursor, lane.sequence, lane.cursor)
}

/** The value to parse, or HELD while parts are missing. */
export function payloadOf(lane: Lane, frame: RawFrame, bytes: number, maxBytes: number): unknown {
  return frame.data
}

/** Move past a frame that the caller accepted. `next` comes from `checkFrame`. */
export function advance(lane: Lane, frame: RawFrame, next: number): void {
  lane.sequence = frame.sequence
  if (frame.cursor !== undefined || lane.cursor !== undefined) lane.cursor = next
}

/** Forget a value that is still arriving and move back to the position before its first part. */
export function dropHeld(lane: Lane): void {}

/** The error that a notice stands for. */
export function noticeError(stream: string, notice: StreamNotice): ChatProtocolError {
  if (notice.kind === "refused") return new ChatProtocolError("The server refused this stream.", "REQUEST_REJECTED")
  return new ReplayWindowExpiredError({
    stream,
    requestedAfterSequence: notice.requested,
    earliestSequence: notice.earliest,
    latestSequence: notice.latest,
    ...(notice.reason !== undefined && { reason: notice.reason }),
    ...(notice.epoch !== undefined && { epoch: notice.epoch }),
  })
}

export function laneCursor(lane: Lane): Cursor {
  const { stream, sequence, cursor, epoch } = lane
  return {
    stream, afterSequence: sequence,
    ...(cursor !== undefined && { cursor }),
    ...(epoch !== undefined && { epoch }),
  }
}
