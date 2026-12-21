export * from "./decoder.js";
export * from "./sequence.js";
export type Frame<T> = {
    stream: string;
    sequence: number;
    cursor?: number;
    data: T;
};
export type Cursor = {
    stream: string;
    afterSequence: number;
    cursor?: number;
};
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Start one reader per connection. Commit only after successful synchronous delivery. */
export declare function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number, signal?: AbortSignal): {
    cursor: () => Cursor;
    push: (bytes: Uint8Array, accept: (value: Frame<T>) => undefined) => void;
    finish: (accept: (value: Frame<T>) => undefined) => void;
};
/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export declare function readFrames<T>(source: AsyncIterable<Uint8Array>, options: {
    cursor: Cursor;
    parse: (value: unknown) => T;
    maxBytes?: number;
    maxQueuedFrames?: number;
    signal?: AbortSignal;
}): AsyncGenerator<{
    frame: Frame<T>;
    ack: () => Cursor;
}>;
