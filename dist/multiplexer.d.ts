import type { Priority, StreamRequest } from "./protocol.js";
import type { Cursor, Frame, StreamEnd } from "./wire.js";
export type { Priority, StreamRequest } from "./protocol.js";
export type { Cursor, Frame, StreamEnd } from "./wire.js";
export declare const DEFAULT_MAX_STREAMS = 1024;
export declare const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64;
/** Limit for all queued and held bytes with `isolate`. */
export declare const DEFAULT_MAX_QUEUED_BYTES: number;
export type MultiplexerDiagnosticEvent = {
    type: "cancelled" | "cancelled_frame_dropped";
    stream: string;
};
export type StreamMultiplexerOptions<T> = {
    parse: (value: unknown, stream: string) => T;
    /** Maximum concurrent tracked streams (default 1024). Ended, cancelled and unregistered streams do not count. */
    maxStreams?: number;
    /**
     * Names remembered so that late frames cannot bring a stream back. One FIFO for cancelled and one for
     * ended streams, each with this limit. Defaults to max(4096, 4 * maxStreams).
     */
    maxCancelledStreams?: number;
    onDiagnostic?: (event: MultiplexerDiagnosticEvent) => void;
    /** Maximum unacknowledged frames buffered per stream (default 64). */
    maxQueuedFramesPerStream?: number;
    /** Optional maximum unacknowledged UTF-8 bytes buffered per stream, with the parts of an unfinished value. */
    maxQueuedBytesPerStream?: number;
    /**
     * Maximum unacknowledged UTF-8 bytes of all streams together, with the parts of unfinished values.
     * Default 32 MiB with `isolate`, else no limit.
     */
    maxQueuedBytes?: number;
    /** Maximum bytes per NDJSON frame for the shared decoder, and for one value that arrives in parts. */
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
     * Keep every stream independent (default false; needs `onStreamError`). A stream without room parks:
     * its later lines are dropped, and it opens again from its own position when there is room. A stream
     * with a bad line, a failed `parse` or a throwing `onFrame` never stops a sibling.
     */
    isolate?: boolean;
    /**
     * Requests for the sender; needs `isolate`. Never called from inside `parse`. Deliver them in order. If one
     * cannot be delivered, start a new connection with `reconnect()`. Do not call `push` from here.
     */
    onRequest?: (request: StreamRequest) => void;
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
     *
     * With `isolate`, it is called once when a stream fails. `resync()` starts that stream again.
     */
    onStreamError?: (stream: string, error: Error) => void;
    signal?: AbortSignal;
};
export type MultiplexedDelivery<T> = {
    stream: string;
    frame: Frame<T>;
    /** The checkpoint that `ack()` returns. Store it in the same write as the effect of this frame. */
    readonly cursor: Cursor;
    ack: () => Cursor;
};
/** "parked": no room, waits to open again. "rejoining": opened again, its next event is on the way. */
export type StreamSlotState = "live" | "parked" | "rejoining" | "failed";
export type StreamSlotStats = {
    stream: string;
    state: StreamSlotState;
    framesDelivered: number;
    duplicatesSuppressed: number;
    queuedFrames: number;
    queuedBytes: number;
    /** Bytes of a value that is still arriving in parts. */
    heldBytes: number;
    peakQueuedFrames: number;
    /** Peak of queued and held bytes. */
    peakQueuedBytes: number;
    committedSequence: number;
    /** Last sequence taken from the wire. */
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
    /** Bytes of values that are still arriving in parts. `queuedBytes + heldBytes` obeys `maxQueuedBytes`. */
    heldBytes: number;
    /** Peak of queued and held bytes. */
    peakQueuedBytes: number;
    /** Streams that are parked now. */
    parkedStreams: number;
    /** Lines dropped because their stream was parked, rejoining or failed. A rejoined stream receives them again. */
    parkedFramesDropped: number;
    /** Streams that finished since the start. */
    endedStreams: number;
    /** Streams that are failed now. */
    failedStreams: number;
    cancelledStreams: number;
    /** Late lines of cancelled streams and, with `isolate`, of unregistered streams. */
    cancelledFramesDropped: number;
    peakQueuedFrames: number;
};
export type StreamMultiplexer<T> = {
    register: (cursor: Cursor, options?: {
        signal?: AbortSignal;
        priority?: Priority;
    }) => void;
    /** Stop a stream for good. With `isolate`, also asks the sender to stop its producer. */
    cancel: (stream: string, reason?: unknown) => boolean;
    isCancelled: (stream: string) => boolean;
    /** Forget a stream. With `isolate`, also asks the sender to stop sending; the producer keeps running. */
    unregister: (stream: string) => boolean;
    /** Last acknowledged position, also of a stream that ended. */
    cursor: (stream: string) => Cursor | undefined;
    cursors: () => Map<string, Cursor>;
    push: (bytes: Uint8Array, onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number;
    finish: (onFrame?: (delivery: MultiplexedDelivery<T>) => void) => number;
    drain: (stream: string) => MultiplexedDelivery<T>[];
    /** Streams with events for `drain()`, the one that waits longest first. */
    ready: () => string[];
    ack: (stream: string, sequence?: number) => Cursor;
    /**
     * Start a new connection. Forgets the unread rest of the old one and keeps everything else: queues, open
     * acknowledgements, parts, tombstones and counters. Works after `finish()` and after a wire error.
     * Returns the requests to send first, in this order: cancels that the sender may have missed, then one
     * `open` for each stream that can continue.
     */
    reconnect: () => StreamRequest[];
    /** Continue one stream from another position, for example after a snapshot. Drops its open deliveries. */
    resync: (cursor: Cursor) => void;
    /** How a stream finished, once its last event is acknowledged. */
    ended: (stream: string) => StreamEnd | undefined;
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
