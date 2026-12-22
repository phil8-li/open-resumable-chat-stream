import { type ChatErrorCode } from "./decoder.js";
import { type Cursor, type Frame } from "./wire.js";
export * from "./decoder.js";
export * from "./sequence.js";
export { encode, encodeBatch, type Cursor, type Frame } from "./wire.js";
export * from "./replay.js";
export * from "./multiplexer.js";
export * from "./transport.js";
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
declare const initialMetrics: {
    backpressureWaits: number;
    backpressureWaitMs: number;
    recoverableErrors: number;
    protocolErrors: number;
    resyncRequired: number;
    lastRecoveryMs: number;
    maxRecoveryMs: number;
    totalRecoveryMs: number;
};
export type StreamStats = typeof initialMetrics & {
    framesDelivered: number;
    duplicatesSuppressed: number;
    bytesDecoded: number;
    bufferedBytes: number;
    queuedFrames: number;
    queuedBytes: number;
    peakQueuedFrames: number;
    peakQueuedBytes: number;
    reconnects: number;
};
export type FrameDelivery<T> = {
    frame: Frame<T>;
    ack: () => Cursor;
};
export type FrameStream<T> = AsyncGenerator<FrameDelivery<T>, void, unknown> & {
    stats: () => StreamStats;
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
};
export type ResumableConnect = (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array> | Promise<AsyncIterable<Uint8Array>>;
export type ResumableReconnectInfo = {
    attempt: number;
    cursor: Cursor;
    error: unknown;
    delayMs: number;
};
export type ResumableFramesOptions<T> = ReadFramesOptions<T> & {
    /** Maximum reconnect attempts after the initial connection (default 3; 0 disables retries). */
    maxReconnects?: number;
    /**
     * Decide whether an error should trigger a reconnect.
     * Default: reconnects on non-protocol, non-parser errors while `signal` is not aborted.
     */
    shouldReconnect?: (error: unknown, attempt: number, cursor: Cursor) => boolean;
    /** Reconnect delay in milliseconds or `(attempt, error) => ms` (default 0). */
    backoffMs?: number | ((attempt: number, error: unknown) => number);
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
export declare function readFrames<T>(source: AsyncIterable<Uint8Array>, options: ReadFramesOptions<T>): FrameStream<T>;
/** Retry transport interruptions from the last successfully acknowledged cursor. */
export declare function readResumableFrames<T>(connect: ResumableConnect, options: ResumableFramesOptions<T>): FrameStream<T>;
