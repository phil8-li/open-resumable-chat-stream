import { type Cursor, type Frame } from "./wire.js";
export type { Cursor, Frame } from "./wire.js";
export type MemoryTransportFault = {
    stream: string;
    sequence: number;
    /** "silence" sends nothing more and stays open. "close" ends the input cleanly before this frame. */
    type: "disconnect" | "duplicate" | "out-of-order" | "drop" | "stale-cursor" | "oversized" | "invalid-utf8" | "malformed-json" | "silence" | "close";
    /** Cut position for a disconnect, or minimum line size for an oversized frame. */
    bytes?: number;
};
export type MemoryTransportOptions<T> = {
    /** Synthetic frames in sequence order within each stream. Snapshotted on creation. */
    frames: Iterable<Frame<T>>;
    seed?: number;
    split?: "1byte" | "mid-utf8" | "random" | "fixed";
    /** Maximum chunk size (default 16 KiB). */
    chunkBytes?: number;
    blankLines?: boolean;
    /** Number of already committed frames to replay, if retained. */
    replayOverlap?: number;
    /** Retain the last N frames per stream. Older checkpoints require a snapshot. */
    replayWindowFrames?: number;
    /** One-shot faults in occurrence order. Multiple disconnects at a sequence are allowed. */
    faults?: Iterable<MemoryTransportFault>;
    /** Identity of this run. It goes on every frame, and a cursor from another run is refused. */
    epoch?: string;
    /** Simulated delay per emitted chunk, measured independently in stats(). */
    networkDelayMs?: number;
};
export type MemoryTransportStats = {
    connections: number;
    chunksSent: number;
    bytesSent: number;
    faultsInjected: number;
    disconnects: number;
    networkWaitMs: number;
};
export type MemoryTransport = {
    open: (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array>;
    connect: (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array>;
    openMultiplexed: (cursors: Iterable<Cursor>, signal?: AbortSignal) => AsyncIterable<Uint8Array>;
    stats: () => MemoryTransportStats;
};
/** Deterministic test fixture, not a production transport or an authorization boundary. */
export declare function createMemoryTransport<T>(options: MemoryTransportOptions<T>): MemoryTransport;
