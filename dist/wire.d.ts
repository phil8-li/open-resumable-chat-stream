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
export declare function decodeFrameLine(line: string): Frame<unknown>;
export declare function isBlankLine(line: string): boolean;
export declare function checkpointCursor(initial: Cursor): Cursor;
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Encode multiple frames into a single contiguous NDJSON wire buffer. */
export declare function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array;
