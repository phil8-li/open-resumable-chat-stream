import { type ChatErrorCode } from "./decoder.js";
import { type Retry } from "./protocol.js";
import { type ReplayCheck, type ReplayWindowExpiredError } from "./sequence.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export type BackpressureStrategy = "error" | "wait";
/** Observer events intentionally contain no frames, payloads, errors, or messages. */
export type StreamDiagnosticEvent = {
    type: "backpressure_enter" | "high_water_mark";
    queuedFrames: number;
    queuedBytes: number;
} | {
    type: "backpressure_exit";
    queuedFrames: number;
    queuedBytes: number;
    waitMs: number;
} | {
    type: "recoverable_error" | "cancelled";
}
/** The first bytes of a connection arrived, also if they are only a heartbeat. Only with `retry`, and in a session. */
 | {
    type: "connected";
    attempt: number;
} | {
    type: "reconnect_scheduled";
    attempt: number;
    delayMs: number;
} | {
    type: "reconnect_succeeded";
    attempt: number;
    recoveryMs: number;
} | {
    type: "resync_required" | "protocol_error";
    code: ChatErrorCode;
};
export type StreamStats = {
    framesDelivered: number;
    duplicatesSuppressed: number;
    bytesDecoded: number;
    bufferedBytes: number;
    queuedFrames: number;
    queuedBytes: number;
    peakQueuedFrames: number;
    peakQueuedBytes: number;
    reconnects: number;
    backpressureWaits: number;
    backpressureWaitMs: number;
    recoverableErrors: number;
    protocolErrors: number;
    resyncRequired: number;
    lastRecoveryMs: number;
    maxRecoveryMs: number;
    totalRecoveryMs: number;
};
export type FrameDelivery<T> = {
    frame: Frame<T>;
    /**
     * The checkpoint that `ack()` will return. Store it together with the effect of this frame. The readers
     * always set it. It is optional here because code from before this field builds the type without it.
     */
    readonly cursor?: Cursor;
    ack: () => Cursor;
};
export type FrameStream<T> = AsyncGenerator<FrameDelivery<T>, void, unknown> & {
    stats: () => StreamStats;
};
/** What `readFrames` and `readResumableFrames` return: a `FrameStream` with every field set. */
export type FrameReader<T> = AsyncGenerator<Required<FrameDelivery<T>>, void, unknown> & {
    stats: () => StreamStats;
    /** How the stream ended, once its last frame arrived. */
    ended: () => StreamEnd | undefined;
    /** The last acknowledged position, or that of the last snapshot. */
    committed?: () => Cursor;
};
export type ReadFramesOptions<T> = {
    cursor: Cursor;
    parse: (value: unknown) => T;
    maxBytes?: number;
    maxQueuedFrames?: number;
    maxQueuedBytes?: number;
    maxPendingBytes?: number;
    /** Default "error". In wait mode, acknowledge independently of the next pull. */
    backpressure?: BackpressureStrategy;
    /** Emit a high_water_mark event on crossing either configured threshold. */
    highWaterMarkFrames?: number;
    highWaterMarkBytes?: number;
    onDiagnostic?: (event: StreamDiagnosticEvent) => void;
    signal?: AbortSignal;
    /**
     * What a clean end of input means. "eof" (default): the stream is complete. "end": only a frame with
     * `end` completes it, and any other end is an interruption.
     */
    completion?: "eof" | "end";
    /** Longest wait for a byte while the reader waits for the source (default: no limit). */
    idleTimeoutMs?: number;
    /** Longest wait for the source to close (default 500). */
    closeTimeoutMs?: number;
    /** Compare repeated events. They go through `parse` too. One check for each stream. */
    replay?: ReplayCheck<T>;
    /**
     * A mismatch stops the reader with `REPLAY_CONFLICT` or `REPLAY_UNVERIFIED`. Returning "continue"
     * overrides this only when the reader was already dropping the repeat.
     */
    onReplayMismatch?: (mismatch: ReplayMismatch) => "continue" | "stop";
};
export type ReplayMismatch = {
    outcome: "conflict" | "evicted";
    /** False on redelivery of an unacknowledged event. A mismatch there always stops the reader. */
    dropped: boolean;
    stream: string;
    sequence: number;
    epoch?: string;
};
export type ResumableConnect = (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array> | Promise<AsyncIterable<Uint8Array>>;
export type ResumableReconnectInfo = {
    attempt: number;
    cursor: Cursor;
    error: unknown;
    delayMs: number;
};
export type ResumableFramesOptions<T> = ReadFramesOptions<T> & {
    /** Maximum reconnect attempts after the initial connection (default 3; 0 disables retries; Infinity never stops). */
    maxReconnects?: number;
    /**
     * Decide whether an error should trigger a reconnect.
     * Default: reconnects on non-protocol, non-parser errors while `signal` is not aborted.
     */
    shouldReconnect?: (error: unknown, attempt: number, cursor: Cursor) => boolean;
    /** Reconnect delay in milliseconds or `(attempt, error) => ms` (default 0). */
    backoffMs?: number | ((attempt: number, error: unknown) => number);
    /** Decides the delays and when to give up, for example `createRetry()`. Replaces `maxReconnects` and `backoffMs`. */
    retry?: Retry;
    /** Longest wait for `connect` to resolve (default: no limit). */
    connectTimeoutMs?: number;
    /**
     * Keep open deliveries across a reconnect and continue after the last frame received, not the last
     * one acknowledged. Then a live process never gets a frame twice (default false).
     */
    keepDeliveries?: boolean;
    /**
     * The server no longer has the history, or it started a new run. Replace the state with a snapshot and
     * return the cursor of that snapshot. Open deliveries become invalid. Without this hook the error is thrown.
     */
    onResync?: (error: ReplayWindowExpiredError, signal?: AbortSignal) => Cursor | Promise<Cursor>;
    /** Legacy policy hook. Unlike diagnostics, includes the original transport error. */
    onReconnect?: (info: ResumableReconnectInfo) => void;
};
/** Start one reader per connection. Commit only after successful synchronous delivery. */
export declare function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number, signal?: AbortSignal): {
    cursor: () => Cursor;
    push: (bytes: Uint8Array, accept: (value: Frame<T>) => undefined) => void;
    finish: (accept: (value: Frame<T>) => undefined) => void;
    stats: () => StreamStats;
};
/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export declare function readFrames<T>(source: AsyncIterable<Uint8Array>, options: ReadFramesOptions<T>): FrameReader<T>;
/** Retry transport interruptions from the last successfully acknowledged cursor. */
export declare function readResumableFrames<T>(connect: ResumableConnect, options: ResumableFramesOptions<T>): FrameReader<T>;
