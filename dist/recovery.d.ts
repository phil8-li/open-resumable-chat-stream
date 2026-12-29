import type { Checkpoint, CheckpointStore } from "./durable.js";
import { type ReplayBufferOptions } from "./replay.js";
import type { SenderLog } from "./sender.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export type { ReplayBufferOptions } from "./replay.js";
export type { SenderLog } from "./sender.js";
/**
 * A `CheckpointStore` that also keeps lines. The calls for one stream never overlap, except that `save` can run
 * beside the others. A new `openDurableLog` starts with `load` and `readLines`.
 */
export type DurableLogStore<S> = CheckpointStore<S> & {
    /** Every line that `forgetLines` did not remove, in order. Leaves out an append that a crash cut. */
    readLines(stream: string): Promise<Uint8Array>;
    /**
     * Add whole lines at the end, all or none. Resolves when they survive a crash. `through` is the sequence of the
     * last one, so a table can use it as its key.
     */
    appendLines(stream: string, lines: Uint8Array, through: number): Promise<void>;
    /** Lines up to `through` are no longer needed. It may keep some of them, and removes the oldest first. */
    forgetLines(stream: string, through: number): Promise<void>;
};
export type DurableLogOptions<T, S> = Omit<ReplayBufferOptions, "after"> & {
    store: DurableLogStore<S>;
    /** The state before the first event. */
    initial: () => S;
    /** Returns the next state from the old one, without a change to it or to the event. Runs again after a restart. */
    apply: (state: S, frame: Frame<T>) => S;
    /**
     * Most lines that a restart applies (default 4,096). A save starts at half of them and runs beside the appends,
     * which wait for it only at the limit. One event can exceed the limit if it has more parts.
     */
    snapshotEveryFrames?: number;
    /** The same for the bytes of these lines (default 64 MiB). One value always fits. */
    snapshotEveryBytes?: number;
    /** Bytes given to `append` that the store does not have yet (default 32 MiB). */
    maxPendingBytes?: number;
};
export type DurableLogStats = {
    /** Lines that the last start read, and those of them that it applied to the stored state. */
    restoredFrames: number;
    replayedFrames: number;
    /** Lines and bytes in the store that no stored state covers. The next start applies these. */
    unsavedFrames: number;
    unsavedBytes: number;
    pendingBytes: number;
    snapshots: number;
};
export type DurableLog<T, S> = {
    /** What a sender or a route reads. It has only stored events. */
    readonly log: SenderLog;
    /** Resolves with the position of the event when the store has it. Senders see it then, not before. */
    append(data: T, cursor?: number): Promise<Cursor>;
    /** The last event. */
    end(data: T, end?: StreamEnd, cursor?: number): Promise<Cursor>;
    /** The state and the position that it covers: the snapshot for a client that was away for too long. */
    checkpoint(): Checkpoint<S>;
    stats(): DurableLogStats;
    /** Finish the writes and save the state. Throws the error of a write that failed. */
    close(): Promise<void>;
};
/**
 * A log that continues the same run after a restart. Each event is stored before a sender can see it. The state is
 * saved from time to time, so a start loads it and applies only the lines after it.
 * One process owns a stream. After a failed write, every later call fails with the same error: open the log again.
 */
export declare function openDurableLog<T, S>(options: DurableLogOptions<T, S>): Promise<DurableLog<T, S>>;
