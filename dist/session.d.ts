import type { StreamDiagnosticEvent } from "./reader.js";
import { type MultiplexedDelivery, type MultiplexerDiagnosticEvent, type MultiplexerStats } from "./multiplexer.js";
import type { Priority, Retry, StreamRequest } from "./protocol.js";
import { type Cursor, type StreamEnd } from "./wire.js";
export type { MultiplexedDelivery, MultiplexerDiagnosticEvent, MultiplexerStats } from "./multiplexer.js";
export type { Priority, Retry, StreamRequest } from "./protocol.js";
export type { StreamDiagnosticEvent } from "./reader.js";
export type { Cursor, StreamEnd } from "./wire.js";
export type StreamLink = {
    source: AsyncIterable<Uint8Array>;
    /** Carries one request to the sender. A failure ends the connection, and the next one repeats what matters. */
    send: (request: StreamRequest) => void | Promise<void>;
};
export type SessionOptions<T> = {
    /** Open one connection. `requests` go first, in this order. The signal aborts when the connection is given up. */
    connect: (requests: StreamRequest[], signal: AbortSignal) => StreamLink | Promise<StreamLink>;
    parse: (value: unknown, stream: string) => T;
    /** Decides when to connect again, for example `createRetry()`. One instance for one session. */
    retry: Retry;
    /** Longest silence before the connection counts as dead (default 45,000). Send a heartbeat more often. */
    idleTimeoutMs?: number;
    /** Longest wait for `connect`, and for one `send` (default 15,000). */
    connectTimeoutMs?: number;
    /** Longest wait for the old connection to close (default 500). */
    closeTimeoutMs?: number;
    maxStreams?: number;
    maxQueuedFramesPerStream?: number;
    maxQueuedBytes?: number;
    maxBytes?: number;
    onDiagnostic?: (event: StreamDiagnosticEvent | MultiplexerDiagnosticEvent) => void;
    signal?: AbortSignal;
};
export type SessionStream<T> = AsyncIterableIterator<MultiplexedDelivery<T>> & {
    readonly stream: string;
    /** How the stream finished, once its last event was taken. */
    readonly ended: StreamEnd | undefined;
    /** Stop the producer and finish this iterator. `return()` only stops listening. */
    cancel: (reason?: unknown) => void;
};
export type StreamSession<T> = {
    /** Read one stream after `cursor`. Acknowledge each event, in order: the sender waits for it. */
    open: (cursor: Cursor, options?: {
        priority?: Priority;
        signal?: AbortSignal;
    }) => SessionStream<T>;
    stats: () => MultiplexerStats & {
        reconnects: number;
        connected: boolean;
    };
    /** Close the connection and finish every iterator. The producers keep running. */
    close: () => void;
};
/**
 * Many independent iterators over one connection. The session owns the connection: it opens it for the first
 * stream, repairs it, and closes it after the last one. A stream is done when its last event carries `end`.
 */
export declare function createStreamSession<T>(options: SessionOptions<T>): StreamSession<T>;
