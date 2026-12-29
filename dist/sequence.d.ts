import { ChatProtocolError, type ChatErrorCode, type HttpErrorDetails } from "./decoder.js";
import type { Frame } from "./wire.js";
export type { ChatErrorCode, HttpErrorDetails } from "./decoder.js";
export type { Frame } from "./wire.js";
export type SequenceState = {
    lastSequence: number;
    lastCursor?: number;
    sawSequencedEvent: boolean;
    sawUnsequencedEvent: boolean;
};
export declare class IncompleteChatStreamError extends ChatProtocolError {
    constructor(message?: string);
}
export type ReplayExpiryReason = "evicted" | "ahead" | "epoch";
/** The server can no longer replay from this checkpoint. Obtain a fresh snapshot. */
export declare class ReplayWindowExpiredError extends IncompleteChatStreamError {
    readonly code: "REPLAY_WINDOW_EXPIRED";
    readonly resyncRequired = true;
    readonly stream: string;
    readonly requestedAfterSequence: number;
    readonly earliestSequence: number;
    readonly latestSequence: number;
    /** Why the history is unavailable. "epoch" means that the cursor belongs to another run. */
    readonly reason?: ReplayExpiryReason;
    /** Epoch of the log that answered, when it has one. */
    readonly epoch?: string;
    constructor(info: {
        stream: string;
        requestedAfterSequence: number;
        earliestSequence: number;
        latestSequence: number;
        message?: string;
        reason?: ReplayExpiryReason;
        epoch?: string;
    });
}
export type StreamInterruptedCode = "CONNECT_TIMEOUT" | "HTTP_STATUS" | "IDLE_TIMEOUT" | "STREAM_INCOMPLETE";
/** The connection ended early. Not a protocol error, so readers classify it as recoverable. */
export declare class StreamInterruptedError extends Error {
    readonly code: StreamInterruptedCode;
    readonly retryAfterMs?: number | undefined;
    readonly http?: HttpErrorDetails;
    constructor(message: string, code: StreamInterruptedCode, retryAfterMs?: number | undefined);
}
export type StreamErrorKind = "recoverable" | "resync_required" | "protocol" | "aborted";
export type StreamErrorClassification = {
    kind: StreamErrorKind;
    recoverable: boolean;
    resyncRequired: boolean;
    code?: ChatErrorCode;
};
/** Classify transport failures; application parser/consumer failures are never retried. */
export declare function classifyStreamError(error: unknown, signal?: AbortSignal): StreamErrorClassification;
export declare function isRecoverableStreamError(error: unknown, signal?: AbortSignal): boolean;
export declare function isResyncRequiredError(error: unknown): boolean;
export declare function createSequenceState(initial?: Partial<SequenceState>): SequenceState;
/**
 * Zero-allocation atomic transition check for sequenced streams whose prior
 * `(lastSequence, lastCursor)` has already been validated.
 * Returns `-1` when `sequence` is a replay (`<= lastSequence`), or the next
 * effective cursor (`>= 1`) when accepted. Throws on gaps or invalid positions.
 */
export declare function checkNextSequence(sequence: number, cursor: number | undefined, lastSequence: number, lastCursor: number | undefined): number;
/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export declare function applySequence(event: {
    sequence?: number;
    cursor?: number;
}, state: SequenceState): boolean;
/**
 * "new": not seen before. "duplicate": the same id at the same position. "conflict": another id, or another
 * run, at that position. "evicted": an old position that the window does not hold, so nothing is proved.
 */
export type ReplayOutcome = "new" | "duplicate" | "conflict" | "evicted";
export type ReplayCheckOptions<T> = {
    /** A stable name of the event, at most 1,024 characters, that a replay repeats. */
    eventId: (frame: Frame<T>) => string;
    /** Positions to remember (default 1,024). The oldest leaves first. */
    maxEntries?: number;
};
export type ReplayCheckStats = {
    entries: number;
    evictions: number;
    evictedThrough: number;
    duplicates: number;
    conflicts: number;
    unverified: number;
};
export type ReplayCheck<T> = {
    /** Compares, and remembers a new event. Positions up to `lastSequence` count as repeats. */
    check: (frame: Frame<T>, lastSequence?: number) => ReplayOutcome;
    /** Forget every position, for a new run or after a snapshot. */
    reset: () => void;
    stats: () => ReplayCheckStats;
};
/** Compare repeated events of one stream with the last ones, by id. */
export declare function createReplayCheck<T>(options: ReplayCheckOptions<T>): ReplayCheck<T>;
