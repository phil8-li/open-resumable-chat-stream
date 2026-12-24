import { type ResumableConnect, type ResumableFramesOptions } from "./reader.js";
import type { ReplayWindowExpiredError } from "./sequence.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export type { ResumableConnect, ResumableFramesOptions } from "./reader.js";
export type { Cursor, Frame, StreamEnd } from "./wire.js";
/** The state of the host and the position that it covers. Always stored together. */
export type Checkpoint<S> = {
    state: S;
    cursor: Cursor;
    /** Present when the stream is over. */
    end?: StreamEnd;
};
/**
 * The seam to storage. `save` must replace the whole checkpoint in one atomic step, and resolve only
 * when the new one survives a crash.
 */
export type CheckpointStore<S> = {
    load(stream: string): Promise<Checkpoint<S> | undefined>;
    save(stream: string, checkpoint: Checkpoint<S>): Promise<void>;
};
export type DurableOptions<T, S> = Omit<ResumableFramesOptions<T>, "cursor" | "keepDeliveries" | "onResync" | "backpressure" | "maxQueuedFrames"> & {
    stream: string;
    connect: ResumableConnect;
    store: CheckpointStore<S>;
    /** The state before the first event. */
    initial: () => S;
    /** Returns the next state. It must not change the old one, which may still be on its way to the store. */
    apply: (state: S, frame: Frame<T>) => S;
    /** Fetch the state when the server no longer has the history. Without it, that error is thrown. */
    snapshot?: (error: ReplayWindowExpiredError, signal?: AbortSignal) => Promise<{
        state: S;
        cursor: Cursor;
    }>;
    /** Save after this many frames (default 64). At most twice as many are applied and not saved. */
    saveEveryFrames?: number;
    /** Save this long after the first frame that is not saved (default 1000). */
    saveEveryMs?: number;
    /** "applied": `apply` returned. "committed": the store has it. */
    onState?: (checkpoint: Checkpoint<S>, stage: "applied" | "committed") => void;
};
/**
 * Follow one stream to its end and keep its state in a store. State and cursor are one write, so after a
 * crash the saved state has every event up to its cursor once, and the events after it arrive again.
 * Effects outside that state can repeat: use (stream, epoch, sequence) as their idempotency key.
 * Settles only after the last write settled, so a second call never races with an old one.
 */
export declare function consumeDurable<T, S>(options: DurableOptions<T, S>): Promise<Checkpoint<S>>;
