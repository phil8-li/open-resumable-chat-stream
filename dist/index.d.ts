export * from "./decoder.ts";
export type Frame<T> = {
    stream: string;
    sequence: number;
    data: T;
};
export type Cursor = {
    stream: string;
    afterSequence: number;
};
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Start one reader per connection. Commit the returned cursor only after a successful delivery. */
export declare function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number): {
    cursor: () => Cursor;
    push: (bytes: Uint8Array, accept: (value: Frame<T>) => undefined) => void;
    finish(accept: (value: Frame<T>) => undefined): void;
};
