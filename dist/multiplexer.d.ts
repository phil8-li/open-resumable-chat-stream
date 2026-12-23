import { type Cursor, type Frame } from "./wire.js";
export declare const DEFAULT_MAX_STREAMS = 1024;
export declare const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64;
export type MultiplexerDiagnosticEvent = {
    type: "cancelled" | "cancelled_frame_dropped";
    stream: string;
};
export type StreamMultiplexerOptions<T> = {
    parse: (value: unknown, stream: string) => T;
    /** Maximum concurrent tracked streams (default 1024). */
    maxStreams?: number;
    /** FIFO tombstones for late frames. Defaults to max(4096, 4 * maxStreams). */
    maxCancelledStreams?: number;
    onDiagnostic?: (event: MultiplexerDiagnosticEvent) => void;
    /** Maximum unacknowledged frames buffered per stream (default 64). */
    maxQueuedFramesPerStream?: number;
    /** Optional maximum unacknowledged UTF-8 bytes buffered per stream. */
    maxQueuedBytesPerStream?: number;
    /** Maximum bytes per NDJSON frame for the shared decoder. */
    maxBytes?: number;
    /** Optional maximum unread bytes retained inside the shared decoder. */
    maxPendingBytes?: number;
    /**
     * When true (default), frames for unseen streams auto-register at afterSequence: 0
     * up to `maxStreams`. Set false to restrict demultiplexing strictly to pre-registered streams.
     */
    allowDynamicStreams?: boolean;
    /** Optional initial cursors to register upfront (e.g. when reconnecting). */
    cursors?: Iterable<Cursor>;
    /**
     * Optional per-stream error hook. When omitted (default):
     * - Transient queue backpressure (`QUEUE_FRAME_LIMIT`, or `QUEUE_BYTE_LIMIT` where
     *   `lineBytes <= maxQueuedBytesPerStream`) retains the blocked frame in a bounded
     *   1-line stash ahead of unread decoder bytes; drain/ack (or cancel) the full stream
     *   and call `push(new Uint8Array(0), onFrame)` (or push the next bytes / `finish()`)
     *   to resume in wire order.
     * - `PENDING_BYTE_LIMIT` / `PENDING_CHUNK_LIMIT` reject the chunk without modifying
     *   buffered decoder state.
     * - Non-backpressure per-stream errors (`STREAM_LIMIT`, `UNKNOWN_STREAM`, oversized
     *   `QUEUE_BYTE_LIMIT`, sequence/parse errors) consume the offending line without
     *   closing the multiplexer; reconnect/replay from committed `cursors()` if a multi-frame
     *   batch failed mid-chunk, or supply `onStreamError` to isolate per-stream errors while
     *   sibling streams continue unaffected.
     * - Wire framing/JSON errors (`INVALID_UTF8`, `FRAME_BYTE_LIMIT`, `DECODER_FAILED`,
     *   `INVALID_JSON`, `INVALID_FRAME`), `close()`, and mux-level `AbortSignal` aborts
     *   always fail closed and release buffered decoder bytes immediately.
     */
    onStreamError?: (stream: string, error: Error) => void;
    signal?: AbortSignal;
};
export type MultiplexedDelivery<T> = {
    stream: string;
    frame: Frame<T>;
    ack: () => Cursor;
};
export type StreamSlotStats = {
    stream: string;
    framesDelivered: number;
    duplicatesSuppressed: number;
    queuedFrames: number;
    queuedBytes: number;
    peakQueuedFrames: number;
    peakQueuedBytes: number;
    committedSequence: number;
    deliveredSequence: number;
};
export type MultiplexerStats = {
    activeStreams: number;
    totalStreamsCreated: number;
    framesDelivered: number;
    duplicatesSuppressed: number;
    bytesDecoded: number;
    bufferedBytes: number;
    peakActiveStreams: number;
    /** Aggregate bytes across all active streams, excluding line delimiters. */
    queuedBytes: number;
    peakQueuedBytes: number;
    cancelledStreams: number;
    cancelledFramesDropped: number;
    peakQueuedFrames: number;
};
export type StreamMultiplexer<T> = {
    register: (cursor: Cursor, options?: {
        signal?: AbortSignal;
    }) => void;
    cancel: (stream: string, reason?: unknown) => boolean;
    isCancelled: (stream: string) => boolean;
    unregister: (stream: string) => boolean;
    cursor: (stream: string) => Cursor | undefined;
    cursors: () => Map<string, Cursor>;
    push: (bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number;
    finish: (onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number;
    drain: (stream: string) => MultiplexedDelivery<T>[];
    ack: (stream: string, sequence?: number) => Cursor;
    close: () => void;
    stats: {
        (): MultiplexerStats;
        (stream: string): StreamSlotStats | undefined;
    };
};
/**
 * Demultiplex N concurrent independent resumable streams over a single NDJSON
 * byte transport with isolated cursors, bounded per-stream queues, and O(1)
 * stream routing.
 */
export declare function createStreamMultiplexer<T>(options: StreamMultiplexerOptions<T>): StreamMultiplexer<T>;
