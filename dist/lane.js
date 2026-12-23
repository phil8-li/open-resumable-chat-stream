import { ChatProtocolError } from "./decoder.js";
import { checkNextSequence, ReplayWindowExpiredError } from "./sequence.js";
import { checkpointCursor } from "./wire.js";
export const HELD = Symbol("held");
export function createLane(initial) {
    const { stream, afterSequence, cursor, epoch } = checkpointCursor(initial);
    return {
        stream, sequence: afterSequence, cursor, epoch, end: undefined,
        held: undefined, heldBytes: 0, heldParts: 0, heldAfter: afterSequence, heldCursor: cursor, heldEpoch: epoch,
    };
}
/**
 * Returns -1 for a duplicate, or the log cursor after this frame. Throws before any change. The only
 * change it makes: a repeated last frame that carries `end` ends the lane, so a reader that resumes
 * exactly at the end learns that nothing follows. The first `end` stays.
 */
export function checkFrame(lane, frame) {
    const { sequence } = frame;
    if (lane.epoch !== undefined && frame.epoch !== lane.epoch) {
        throw new ReplayWindowExpiredError({
            stream: lane.stream,
            requestedAfterSequence: lane.sequence,
            earliestSequence: sequence,
            latestSequence: sequence,
            message: "The stream started a new run. Obtain a fresh snapshot.",
            reason: "epoch",
            ...(frame.epoch !== undefined && { epoch: frame.epoch }),
        });
    }
    // An invalid number falls through to checkNextSequence, which names it.
    if (lane.end !== undefined && sequence > lane.sequence && Number.isSafeInteger(sequence)) {
        throw new ChatProtocolError("The stream sent an event after its end.", "STREAM_ENDED");
    }
    const next = checkNextSequence(sequence, frame.cursor, lane.sequence, lane.cursor);
    if (next === -1) {
        if (sequence === lane.sequence && lane.held === undefined)
            lane.end ??= frame.end;
        return -1;
    }
    const { held } = lane;
    if (held === undefined
        ? frame.part !== undefined && frame.part !== 1
        : frame.part !== held.length + 1 || frame.parts !== lane.heldParts) {
        throw new ChatProtocolError("The stream sent the parts of a value out of order.", "INVALID_FRAME");
    }
    return next;
}
/**
 * The value to parse, or HELD while parts are missing. Never changes the lane, so a caller may repeat it
 * after back-pressure. `maxBytes` limits the wire bytes of all parts of one value.
 */
export function payloadOf(lane, frame, bytes, maxBytes) {
    if (frame.part === undefined)
        return frame.data;
    if (lane.heldBytes + bytes > maxBytes) {
        throw new ChatProtocolError("The chat stream returned an oversized value.", "FRAME_BYTE_LIMIT");
    }
    if (frame.part < frame.parts)
        return HELD;
    try {
        return JSON.parse(lane.held.join("") + frame.data);
    }
    catch {
        throw new ChatProtocolError("The parts of a value are not valid JSON.", "INVALID_JSON");
    }
}
/**
 * Move past a frame that the caller accepted. `next` comes from `checkFrame`. A FrameScanner carries
 * `bytes`; for a bare frame the length of the text stands in, so held parts never count as zero.
 */
export function advance(lane, frame, next) {
    if (frame.part !== undefined) {
        if (frame.part === frame.parts)
            clearHeld(lane);
        else {
            if (lane.held === undefined) {
                lane.held = [];
                lane.heldParts = frame.parts;
                lane.heldAfter = lane.sequence;
                lane.heldCursor = lane.cursor;
                lane.heldEpoch = lane.epoch;
            }
            lane.held.push(frame.data);
            lane.heldBytes += frame.bytes ?? frame.data.length;
        }
    }
    lane.sequence = frame.sequence;
    if (frame.cursor !== undefined || lane.cursor !== undefined)
        lane.cursor = next;
    if (lane.epoch === undefined)
        lane.epoch = frame.epoch;
    if (frame.end !== undefined)
        lane.end = frame.end;
}
function clearHeld(lane) {
    lane.held = undefined;
    lane.heldBytes = 0;
}
/** Forget a value that is still arriving and move back to the position before its first part. */
export function dropHeld(lane) {
    if (lane.held === undefined)
        return;
    lane.sequence = lane.heldAfter;
    lane.cursor = lane.heldCursor;
    lane.epoch = lane.heldEpoch;
    clearHeld(lane);
}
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
/** The position to ask the sender for. Only the process that holds the parts may use it inside a value. */
export function laneCursor(lane) {
    const { stream, sequence, cursor, epoch } = lane;
    return {
        stream, afterSequence: sequence,
        ...(cursor !== undefined && { cursor }),
        ...(epoch !== undefined && { epoch }),
    };
}
/** The position to store: never inside a value that arrives in parts. */
export function laneCheckpoint(lane) {
    if (lane.held === undefined)
        return laneCursor(lane);
    return laneCursor({ ...lane, sequence: lane.heldAfter, cursor: lane.heldCursor, epoch: lane.heldEpoch });
}
