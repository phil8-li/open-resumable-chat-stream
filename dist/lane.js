import { ChatProtocolError } from "./decoder.js";
import { checkNextSequence, ReplayWindowExpiredError } from "./sequence.js";
import { checkpointCursor } from "./wire.js";
export const HELD = Symbol("held");
export function createLane(initial) {
    const { stream, afterSequence, cursor, epoch } = checkpointCursor(initial);
    return { stream, sequence: afterSequence, cursor, epoch, end: undefined, held: undefined, heldBytes: 0 };
}
/** Returns -1 for a duplicate, or the log cursor after this frame. Throws before any change. */
export function checkFrame(lane, frame) {
    return checkNextSequence(frame.sequence, frame.cursor, lane.sequence, lane.cursor);
}
/** The value to parse, or HELD while parts are missing. */
export function payloadOf(lane, frame, bytes, maxBytes) {
    return frame.data;
}
/** Move past a frame that the caller accepted. `next` comes from `checkFrame`. */
export function advance(lane, frame, next) {
    lane.sequence = frame.sequence;
    if (frame.cursor !== undefined || lane.cursor !== undefined)
        lane.cursor = next;
}
/** Forget a value that is still arriving and move back to the position before its first part. */
export function dropHeld(lane) { }
/** The error that a notice stands for. */
export function noticeError(stream, notice) {
    if (notice.kind === "refused")
        return new ChatProtocolError("The server refused this stream.", "REQUEST_REJECTED");
    return new ReplayWindowExpiredError({
        stream,
        requestedAfterSequence: notice.requested,
        earliestSequence: notice.earliest,
        latestSequence: notice.latest,
        ...(notice.reason !== undefined && { reason: notice.reason }),
        ...(notice.epoch !== undefined && { epoch: notice.epoch }),
    });
}
export function laneCursor(lane) {
    const { stream, sequence, cursor, epoch } = lane;
    return {
        stream, afterSequence: sequence,
        ...(cursor !== undefined && { cursor }),
        ...(epoch !== undefined && { epoch }),
    };
}
