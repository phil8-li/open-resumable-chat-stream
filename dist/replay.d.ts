import { type ReplayExpiryReason } from "./sequence.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export type { ReplayExpiryReason } from "./sequence.js";
export type { Cursor, Frame, StreamEnd } from "./wire.js";
export declare const DEFAULT_REPLAY_MAX_FRAMES = 1024;
export type ReplayBufferOptions = {
    stream: string;
    /** Maximum number of frames retained in the ring buffer (default 1024). */
    maxFrames?: number;
    /** Optional maximum total encoded UTF-8 bytes retained in the ring buffer. */
    maxBytes?: number;
    /** Optional run identity placed on every frame, cursor, and expiry error. */
    epoch?: string;
    /** Optional starting position; the first append receives sequence `after + 1`. */
    after?: number | Cursor;
    /** Optional maximum encoded UTF-8 bytes per line (>= 1024). Larger values are split into parts. */
    maxFrameBytes?: number;
    /**
     * Largest value that `append` and `end` take, as bytes on the wire with all its parts. Default 8 MiB with
     * `epoch`, else no limit. A reader refuses more than its own `maxBytes`, which is also 8 MiB by default.
     */
    maxValueBytes?: number;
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
    /** True when requested history is unavailable (evicted, ahead of buffer, or different epoch). */
    gap: boolean;
    /** Why history is unavailable when `gap` is true. */
    reason?: ReplayExpiryReason;
    /** Lowest sequence number currently retained (0 when buffer is empty). */
    earliestSequence: number;
    /** Highest sequence number appended so far (0 when buffer is empty). */
    latestSequence: number;
};
export type ReplayPageLimits = {
    /** Maximum UTF-8 bytes in the page. If the first line is longer, that one line is still returned. */
    maxBytes?: number;
    /** Maximum number of lines in the page. */
    maxFrames?: number;
    /** Stop at or before this sequence number. */
    through?: number;
};
export type ReplayPage = {
    /** Contiguous NDJSON byte copy of the selected lines. */
    bytes: Uint8Array;
    /** Next sequence position after the returned lines. */
    after: number;
    /** Number of lines included in `bytes`. */
    frames: number;
    /** True when additional lines remain at or below `through`. */
    more: boolean;
    /** True when requested history is unavailable (evicted, ahead of buffer, or different epoch). */
    gap: boolean;
    /** Why history is unavailable when `gap` is true. */
    reason?: ReplayExpiryReason;
    /** Lowest sequence number currently retained (0 when buffer is empty). */
    earliestSequence: number;
    /** Highest sequence number appended so far (0 when buffer is empty). */
    latestSequence: number;
};
export type ReplayRestoreResult = {
    /** Number of valid lines restored into the log. */
    frames: number;
    /** Number of trailing bytes dropped (torn final line or incomplete final part sequence). */
    droppedBytes: number;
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
    readonly epoch: string | undefined;
    readonly ended: StreamEnd | undefined;
    append: (data: T, cursor?: number) => ReplayEntry<T>;
    /** Append the final event with an end marker. Later `append` or `end` calls throw `STREAM_ENDED`. */
    end: (data: T, end?: StreamEnd, cursor?: number) => ReplayEntry<T>;
    replayAfter: (afterSequence: number | Cursor) => ReplayResult<T>;
    /** Same as `replayAfter`, but throws `ReplayWindowExpiredError` when history is unavailable (`gap: true`). */
    replayOrThrow: (afterSequence: number | Cursor) => ReplayResult<T>;
    /** Return a single contiguous byte copy of whole lines after `after`, without decoding or parsing. */
    page: (after: number | Cursor, limits?: ReplayPageLimits) => ReplayPage;
    /** Evict retained lines up to `through` (stopping before a multi-part value if inside one). Returns count evicted. */
    truncate: (through: number) => number;
    /** Refill an empty log from stored NDJSON bytes. Drops a torn last line or incomplete trailing parts. */
    restore: (bytes: Uint8Array) => ReplayRestoreResult;
    /** Subscribe to successful appends. Returns an unsubscribe function. */
    subscribe: (fn: () => void) => () => void;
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
