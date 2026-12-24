import { ChatProtocolError, type ChatErrorCode } from "./decoder.js";
export type { ChatErrorCode } from "./decoder.js";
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
