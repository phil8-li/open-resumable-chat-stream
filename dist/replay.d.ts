import { type Cursor, type Frame } from "./wire.js";
export declare const DEFAULT_REPLAY_MAX_FRAMES = 1024;
export type ReplayBufferOptions = {
    stream: string;
    /** Maximum number of frames retained in the ring buffer (default 1024). */
    maxFrames?: number;
    /** Optional maximum total encoded UTF-8 bytes retained in the ring buffer. */
    maxBytes?: number;
};
export type ReplayEntry<T> = {
    frame: Frame<T>;
    encoded: Uint8Array;
    bytes: number;
};
export type ReplayResult<T> = {
    /** Ordered detached frame snapshots with `sequence > afterSequence`, or empty when `gap` is true or caught up. */
    frames: Frame<T>[];
    /** Detached NDJSON byte copies matching `frames`. */
    encoded: Uint8Array[];
    /** True when requested history is unavailable (evicted or cursor ahead of buffer). */
    gap: boolean;
    /** Lowest sequence number currently retained (0 when buffer is empty). */
    earliestSequence: number;
    /** Highest sequence number appended so far (0 when buffer is empty). */
    latestSequence: number;
};
export type ReplayBufferStats = {
    stream: string;
    size: number;
    maxFrames: number;
    bytes: number;
    maxBytes: number | undefined;
    totalAppended: number;
    totalEvicted: number;
    evictedBefore: number;
    latestSequence: number;
    peakFrames: number;
    peakBytes: number;
};
export type ReplayBuffer<T> = {
    readonly size: number;
    append: (data: T, cursor?: number) => ReplayEntry<T>;
    replayAfter: (afterSequence: number | Cursor) => ReplayResult<T>;
    /** Same as `replayAfter`, but throws `ReplayWindowExpiredError` when history is unavailable (`gap: true`). */
    replayOrThrow: (afterSequence: number | Cursor) => ReplayResult<T>;
    latestCursor: () => Cursor;
    /**
     * Returns 0 when no frames have been evicted. Once eviction occurs, returns
     * the first retained sequence number (all sequences strictly less than this
     * value have been evicted).
     */
    evictedBefore: () => number;
    stats: () => ReplayBufferStats;
};
/**
 * Bounded O(1) circular ring-buffer replay log for a single stream.
 * Retains only private pre-encoded NDJSON bytes and returns detached decoded
 * snapshots and byte copies so host mutations never corrupt retained history.
 */
export declare function createReplayBuffer<T>(options: ReplayBufferOptions): ReplayBuffer<T>;
