import type { Retry } from "./protocol.js";
import type { FrameDelivery } from "./reader.js";
import { type Cursor, type Frame, type StreamEnd } from "./wire.js";
export type { Retry } from "./protocol.js";
/** One event of an ordinary stream. `stream`, `epoch` and `end` count when they have the types of a `Frame`. */
export type DisplayEvent = {
    sequence: number;
    cursor?: number;
};
export type DisplayEvents<E> = AsyncIterable<E> | Iterable<E>;
/** An open stream, or a function that opens it after a cursor. */
export type DisplaySource<E> = DisplayEvents<E> | ((cursor: Cursor, signal?: AbortSignal) => DisplayEvents<E> | Promise<DisplayEvents<E>>);
export type DisplayOptions<E> = {
    /** The last saved position. A reader knows it; every other source needs it. */
    cursor?: Cursor;
    /** Show one event. A promise is awaited. An error stops everything before the position moves. */
    display: (event: E, cursor: Cursor) => unknown;
    /** Store the position. Runs after `display` succeeded, and before `ack()`. A promise is awaited. */
    save: (cursor: Cursor, event: E) => unknown;
    /** Open the source again after an interruption. Only for a function source. Never repeats a failed `display` or `save`. */
    retry?: Retry;
    /** Goes to a function source, and is checked before each event. */
    signal?: AbortSignal;
};
/** Where the stream stopped, and how it ended when it says so. */
export type DisplayResult = {
    cursor: Cursor;
    end?: StreamEnd;
};
/**
 * Show each event, then save its position, then acknowledge it. The position moves only when `display` succeeded.
 * An error of `display` or `save` is thrown unchanged, and nobody tries again. Call this function again with the
 * saved cursor to continue at the first event that is not saved. If the process dies between `display` and `save`,
 * that event is shown again: delivery is at least once.
 */
export declare function consumeDisplayed<E extends DisplayEvent | FrameDelivery<unknown>>(source: DisplaySource<E>, options: DisplayOptions<E extends FrameDelivery<infer T> ? Frame<T> : E>): Promise<DisplayResult>;
