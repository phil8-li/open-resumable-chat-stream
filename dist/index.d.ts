import { type Cursor, type Frame } from "./wire.js";
export * from "./decoder.js";
export * from "./sequence.js";
export { encode, encodeBatch, type Cursor, type Frame } from "./wire.js";
export * from "./replay.js";
export * from "./multiplexer.js";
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
    /** Optional observer called before each reconnect attempt (never receives payload data). */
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
/**
 * Host-pluggable resumable stream driver. The host supplies `connect(cursor, signal)`
 * and retains full ownership of authorization, replay storage, and transport lifecycle.
 * Automatically resumes from the last acknowledged cursor on transient errors.
 */
export declare function readResumableFrames<T>(connect: ResumableConnect, options: ResumableFramesOptions<T>): FrameStream<T>;
