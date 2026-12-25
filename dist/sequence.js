import { ChatProtocolError } from "./decoder.js";
import { eventIdOf } from "./protocol.js";
export class IncompleteChatStreamError extends ChatProtocolError {
    constructor(message = "The chat stream ended without a completed answer.") {
        super(message, "SEQUENCE_GAP");
        this.name = "IncompleteChatStreamError";
    }
}
/** The server can no longer replay from this checkpoint. Obtain a fresh snapshot. */
export class ReplayWindowExpiredError extends IncompleteChatStreamError {
    code = "REPLAY_WINDOW_EXPIRED";
    resyncRequired = true;
    stream;
    requestedAfterSequence;
    earliestSequence;
    latestSequence;
    constructor(info) {
        super(info.message ?? "The requested cursor is outside the replay window.");
        this.name = "ReplayWindowExpiredError";
        this.stream = info.stream;
        this.requestedAfterSequence = info.requestedAfterSequence;
        this.earliestSequence = info.earliestSequence;
        this.latestSequence = info.latestSequence;
        if (info.reason !== undefined)
            this.reason = info.reason;
        if (info.epoch !== undefined)
            this.epoch = info.epoch;
    }
}
/** The connection ended early. Not a protocol error, so readers classify it as recoverable. */
export class StreamInterruptedError extends Error {
    code;
    retryAfterMs;
    constructor(message, code, retryAfterMs) {
        super(message);
        this.code = code;
        this.retryAfterMs = retryAfterMs;
        this.name = "StreamInterruptedError";
    }
}
/** Classify transport failures; application parser/consumer failures are never retried. */
export function classifyStreamError(error, signal) {
    const code = error instanceof ChatProtocolError ? error.code : undefined;
    if (signal?.aborted || code === "STREAM_CANCELLED" ||
        (error instanceof Error && error.name === "AbortError")) {
        return { kind: "aborted", recoverable: false, resyncRequired: false, ...(code && { code }) };
    }
    if (code === "REPLAY_WINDOW_EXPIRED") {
        return { kind: "resync_required", recoverable: false, resyncRequired: true, code };
    }
    if (error instanceof ChatProtocolError) {
        return { kind: "protocol", recoverable: false, resyncRequired: false, code: error.code };
    }
    return { kind: "recoverable", recoverable: true, resyncRequired: false };
}
export function isRecoverableStreamError(error, signal) {
    return classifyStreamError(error, signal).recoverable;
}
export function isResyncRequiredError(error) {
    return classifyStreamError(error).resyncRequired;
}
function validateState(state) {
    if (!state || !Number.isSafeInteger(state.lastSequence) || state.lastSequence < 0 ||
        typeof state.sawUnsequencedEvent !== "boolean" ||
        state.sawSequencedEvent !== (state.lastSequence > 0) ||
        (state.sawSequencedEvent && state.sawUnsequencedEvent) ||
        (state.lastCursor !== undefined && (!state.sawSequencedEvent ||
            !Number.isSafeInteger(state.lastCursor) || state.lastCursor < 1))) {
        throw new ChatProtocolError("Invalid sequence state.", "INVALID_SEQUENCE_STATE");
    }
}
export function createSequenceState(initial = {}) {
    if (!initial || typeof initial !== "object")
        throw new ChatProtocolError("Invalid sequence state.", "INVALID_SEQUENCE_STATE");
    const state = {
        lastSequence: 0,
        sawSequencedEvent: (initial.lastSequence ?? 0) > 0,
        sawUnsequencedEvent: false,
        ...initial,
    };
    validateState(state);
    return state;
}
/**
 * Zero-allocation atomic transition check for sequenced streams whose prior
 * `(lastSequence, lastCursor)` has already been validated.
 * Returns `-1` when `sequence` is a replay (`<= lastSequence`), or the next
 * effective cursor (`>= 1`) when accepted. Throws on gaps or invalid positions.
 */
export function checkNextSequence(sequence, cursor, lastSequence, lastCursor) {
    if (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) {
        throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR");
    }
    if (!Number.isSafeInteger(sequence) || sequence < 1) {
        throw new ChatProtocolError("The chat stream returned an invalid sequence.", "INVALID_SEQUENCE");
    }
    if (sequence <= lastSequence)
        return -1;
    if (cursor !== undefined && cursor <= (lastCursor ?? lastSequence)) {
        throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR");
    }
    if (sequence !== lastSequence + 1) {
        throw new IncompleteChatStreamError("The chat stream skipped an event.");
    }
    return cursor ?? (lastCursor !== undefined && lastCursor > sequence ? lastCursor : sequence);
}
/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export function applySequence(event, state) {
    validateState(state);
    if (!event || typeof event !== "object" || (event.cursor !== undefined && (event.sequence === undefined ||
        !Number.isSafeInteger(event.cursor) || event.cursor < 1))) {
        throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR");
    }
    if (event.sequence === undefined) {
        if (state.sawSequencedEvent) {
            throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.", "MIXED_SEQUENCE_MODE");
        }
        state.sawUnsequencedEvent = true;
        return true;
    }
    if (!Number.isSafeInteger(event.sequence) || event.sequence < 1) {
        throw new ChatProtocolError("The chat stream returned an invalid sequence.", "INVALID_SEQUENCE");
    }
    if (state.sawUnsequencedEvent) {
        throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.", "MIXED_SEQUENCE_MODE");
    }
    if (event.sequence <= state.lastSequence)
        return false;
    if (event.cursor !== undefined &&
        event.cursor <= (state.lastCursor ?? state.lastSequence)) {
        throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR");
    }
    if (event.sequence !== state.lastSequence + 1) {
        throw new IncompleteChatStreamError("The chat stream skipped an event.");
    }
    const lastCursor = event.cursor ?? Math.max(state.lastCursor ?? 0, event.sequence);
    state.sawSequencedEvent = true;
    state.lastSequence = event.sequence;
    state.lastCursor = lastCursor;
    return true;
}
/** Compare repeated events of one stream with the last ones, by id. */
export function createReplayCheck(options) {
    const { eventId, maxEntries = 1024 } = options ?? {};
    if (typeof eventId !== "function")
        throw new ChatProtocolError("A replay check needs eventId", "INVALID_OPTIONS");
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1)
        throw new ChatProtocolError("Invalid maxEntries", "INVALID_OPTIONS");
    const ids = new Map();
    let newest = 0, stream = "", epoch;
    let evictions = 0, evictedThrough = 0, duplicates = 0, conflicts = 0, unverified = 0;
    return {
        check(frame, lastSequence = 0) {
            const { sequence } = frame;
            if (!Number.isSafeInteger(sequence) || sequence < 1 || !Number.isSafeInteger(lastSequence) || lastSequence < 0) {
                throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE");
            }
            if (newest > 0 && frame.stream !== stream)
                throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
            const id = eventIdOf(eventId, frame);
            const known = ids.get(sequence);
            if ((newest > 0 && frame.epoch !== epoch) || (known !== undefined && known !== id)) {
                conflicts++;
                return "conflict";
            }
            if (known !== undefined) {
                duplicates++;
                return "duplicate";
            }
            if (sequence <= Math.max(newest, lastSequence)) {
                unverified++;
                return "evicted";
            }
            ids.set(sequence, id);
            newest = sequence;
            stream = frame.stream;
            epoch = frame.epoch;
            if (ids.size > maxEntries) {
                evictedThrough = ids.keys().next().value;
                ids.delete(evictedThrough);
                evictions++;
            }
            return "new";
        },
        reset() {
            ids.clear();
            newest = evictedThrough = 0;
            stream = "";
            epoch = undefined;
        },
        stats: () => ({ entries: ids.size, evictions, evictedThrough, duplicates, conflicts, unverified }),
    };
}
