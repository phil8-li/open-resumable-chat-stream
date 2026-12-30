import { type Cursor, type Frame } from "./wire.js";
export type { HttpErrorDetails } from "./decoder.js";
export type { Cursor, Frame } from "./wire.js";
export type FetchFramesRequest = {
    url: string | URL;
    init?: RequestInit;
};
export type FetchFramesOptions = {
    request: (cursor: Cursor, signal?: AbortSignal) => FetchFramesRequest | Promise<FetchFramesRequest>;
    fetch?: typeof globalThis.fetch;
    maxBytes?: number;
    /** Keep up to 16 KiB of a refused response and put what it says into `error.http` (default false). */
    errorDetails?: boolean;
};
/**
 * Create a `connect` function for `readResumableFrames` backed by `fetch`.
 * Classifies HTTP status codes and Content-Type so transient outages retry,
 * expired replay windows trigger resync, and bad requests fail immediately.
 */
export declare function fetchFrames(options: FetchFramesOptions): (cursor: Cursor, signal?: AbortSignal) => Promise<AsyncIterable<Uint8Array>>;
/**
 * Adapt a Web `ReadableStream<Uint8Array>` using an explicit reader loop.
 * Works in engines that do not implement `Symbol.asyncIterator` on `ReadableStream`.
 */
export declare function fromReadableStream(stream: ReadableStream<Uint8Array>): AsyncIterable<Uint8Array>;
export type MessageEventLike = {
    data?: unknown;
    code?: number;
    wasClean?: boolean;
    reason?: string;
};
export type MessageSource = {
    addEventListener(type: string, listener: (event: MessageEventLike) => void): void;
    removeEventListener(type: string, listener: (event: MessageEventLike) => void): void;
    start?: () => void;
    close?: () => void;
};
export type FromMessagesOptions = {
    /** Maximum buffered bytes before closing the source and throwing StreamInterruptedError (default 8 MiB). */
    maxBufferedBytes?: number;
    signal?: AbortSignal;
};
/**
 * Adapt a push-based message source (`WebSocket`, `MessagePort`, `Worker`, or custom event target)
 * into a bounded `AsyncIterable<Uint8Array>`. Adds a trailing LF when a message lacks one.
 */
export declare function fromMessages(port: MessageSource, options?: FromMessagesOptions): AsyncIterable<Uint8Array>;
export type FromSseOptions = {
    /** Maximum UTF-8 bytes per SSE event payload (default 8 MiB). */
    maxBytes?: number;
};
/**
 * Convert a Server-Sent Events byte stream into NDJSON frames.
 * One frame per event. Comment lines become blank heartbeat lines (`\n`).
 * Handles CR, LF, CRLF, multi-line `data:` events, and a leading UTF-8 BOM.
 * Truncated lines or unterminated events at EOF raise `StreamInterruptedError` (`STREAM_INCOMPLETE`).
 * Receivers take their position from the frame itself, never from SSE `id:`.
 */
export declare function fromSse(source: AsyncIterable<Uint8Array>, options?: FromSseOptions): AsyncIterable<Uint8Array>;
/**
 * Convert an NDJSON byte stream into Server-Sent Events bytes.
 * Each frame becomes one SSE event with `id:` set to its `sequence` when present.
 * Blank heartbeat lines become SSE comment lines (`:\n\n`).
 * A source that ends inside a frame raises `StreamInterruptedError` (`STREAM_INCOMPLETE`). Bad bytes raise
 * `INVALID_UTF8`, also in a last line without LF.
 */
export declare function toSse(source: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array>;
/**
 * Convert an in-process sync or async iterable of frames into NDJSON bytes via `encode()`.
 * Useful for local agents, in-memory pipelines, and tests.
 */
export declare function fromFrames<T>(frames: Iterable<Frame<T>> | AsyncIterable<Frame<T>>): AsyncIterable<Uint8Array>;
