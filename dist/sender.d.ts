import type { StreamRequest } from "./protocol.js";
import type { ReplayBuffer } from "./replay.js";
export type { StreamRequest } from "./protocol.js";
export type { ReplayBuffer } from "./replay.js";
/** The part of a `ReplayBuffer` that a sender reads. A log of any event type fits, because nothing is written here. */
export type SenderLog = Pick<ReplayBuffer<unknown>, "size" | "epoch" | "ended" | "page" | "subscribe" | "stats">;
export type FairSenderOptions = {
    /** Authorize and find the log. Returning undefined refuses the stream. */
    resolve: (stream: string) => SenderLog | undefined;
    /** Called once when a client sends a cancel request for an authorized stream. */
    onCancel?: (stream: string) => void;
    /** Maximum concurrent streams per sender (default 1024). */
    maxStreams?: number;
    /** Target maximum bytes per page (default 32,768). */
    pageBytes?: number;
    /** Silence interval before yielding a `\n` heartbeat (default 15,000; 0 disables). */
    heartbeatMs?: number;
    /** Finish the iteration when every opened stream has ended and is sent. Default false. */
    closeWhenDone?: boolean;
    signal?: AbortSignal;
};
export type FairSenderStats = {
    streams: number;
    ready: number;
    blocked: number;
    bytesSent: number;
    framesSent: number;
    notices: number;
    heldBytes: 0;
};
export type FairSender = AsyncIterable<Uint8Array> & {
    request: (request: StreamRequest) => void;
    /** Pull the next wire page (or notice) without blocking, or undefined when nothing is ready. */
    take: (maxBytes?: number) => Uint8Array | undefined;
    stats: () => FairSenderStats;
    close: () => void;
};
/**
 * Validate an untrusted JSON value as a `StreamRequest`.
 * Throws `ChatProtocolError` with code `INVALID_FRAME` without echoing the input.
 */
export declare function parseStreamRequest(value: unknown): StreamRequest;
/**
 * Fair, zero-payload-queue server sender multiplexing many shared `ReplayBuffer` logs
 * onto one connection. Chooses pages lazily on `take()` with 3 priority tiers,
 * anti-starvation, and 16 KiB deficit round robin within each tier.
 */
export declare function createFairSender(options: FairSenderOptions): FairSender;
