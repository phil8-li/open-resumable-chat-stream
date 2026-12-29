import { type FrameDelivery, type ResumableConnect, type ResumableFramesOptions } from "./reader.js";
import type { ReplayWindowExpiredError } from "./sequence.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export * from "./recovery.js";
export type { FrameDelivery, ResumableConnect, ResumableFramesOptions } from "./reader.js";
export type { Cursor, Frame, StreamEnd } from "./wire.js";
export * from "./display.js";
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
/**
 * "accepted": the effect is complete. "rejected": it did not happen. "unknown": it may have happened,
 * for example because its receipt was lost.
 */
export type Acceptance = "accepted" | "rejected" | "unknown";
/** The event that a run stopped at, as plain JSON. */
export type PendingEvent = {
    stream: string;
    epoch?: string;
    sequence: number;
    eventId?: string;
    /** The position after this event, and the last committed one before it. Take one from `settlePending`. */
    cursor: Cursor;
    committed: Cursor;
};
/**
 * "stale": the effect is complete, but the stream had left this position, so nothing was committed.
 * `error` is what your code or `ack()` threw.
 */
export type TwoPhaseResult = {
    status: "finished";
    committed: Cursor;
    end?: StreamEnd;
} | {
    status: "rejected" | "unknown" | "stale";
    pending: PendingEvent;
    error?: unknown;
};
/** A reader, a session stream, or any iterable of their deliveries. */
export type TwoPhaseSource<T> = AsyncIterable<Required<FrameDelivery<T>>> & {
    readonly committed?: () => Cursor;
    readonly ended?: StreamEnd | undefined | (() => StreamEnd | undefined);
};
export type TwoPhaseOptions<T> = {
    /** Where `source` starts. A reader knows it; every other source needs it. */
    cursor?: Cursor;
    /** Check the event before any effect. Anything but `true`, also an error, rejects it. */
    validate?: (frame: Frame<T>) => boolean | Promise<boolean>;
    /** Do the effect and say what happened. An error says "unknown", because the effect may have happened. */
    apply: (frame: Frame<T>, pending: PendingEvent) => Acceptance | Promise<Acceptance>;
    eventId?: (frame: Frame<T>) => string;
    /** Observer. Its errors are ignored. */
    onCommit?: (cursor: Cursor) => void;
};
/**
 * Take one event at a time: validate, apply, then commit with `ack()`. Stops at the first event that is not
 * accepted. Your errors come back in the result and never reach the reader, so nobody retries them. What
 * this function throws comes from the stream.
 */
export declare function consumeTwoPhase<T>(source: TwoPhaseSource<T>, options: TwoPhaseOptions<T>): Promise<TwoPhaseResult>;
/**
 * The cursor to continue from, once you know what happened: after the event if it was "applied", else before
 * it, so that it arrives again. Only for the run that `pending` names.
 */
export declare function settlePending(pending: PendingEvent, outcome: "applied" | "not_applied"): Cursor;
