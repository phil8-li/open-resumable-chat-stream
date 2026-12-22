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
/**
 * Internal fast path for pre-validated plain frames with object payloads
 * (used by `createReplayBuffer` to skip shape inspection while preserving `data.toJSON('data')`).
 */
export declare function serializeValidatedObjectFrame(stream: string, sequence: number, cursor: number | undefined, data: object): string;
export declare function decodeFrameLine(line: string): Frame<unknown>;
export declare function isBlankLine(line: string): boolean;
export declare function checkpointCursor(initial: Cursor): Cursor;
export declare function serializeFrameLine<T>(frame: Frame<T>): string;
export declare function encodeLineUtf8(json: string): Uint8Array;
/**
 * Internal fast path for pre-validated plain frames with JSON primitive payloads
 * (used by `createReplayBuffer` to avoid temporary frame objects and shape inspection).
 */
export declare function encodeValidatedPrimitiveFrame(stream: string, sequence: number, cursor: number | undefined, data: string | number | boolean | null): Uint8Array;
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Encode multiple frames into a single contiguous standalone NDJSON wire buffer. */
export declare function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array;
