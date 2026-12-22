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
export declare function serializeFrameLine<T>(frame: Frame<T>): string;
export declare function encodeLineUtf8(json: string): Uint8Array;
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Encode multiple frames into a single contiguous standalone NDJSON wire buffer. */
export declare function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array;
