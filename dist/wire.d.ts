import type { StreamNotice } from "./protocol.js";
export type StreamEnd = "completed" | "failed" | "cancelled";
export type Frame<T> = {
    stream: string;
    sequence: number;
    cursor?: number;
    /** Identity of the run that numbered this frame. Compared for equality only. */
    epoch?: string;
    /** Number of wire parts joined into this delivery. Its sequence is the last part. */
    parts?: number;
    /** Present on the last frame of a stream. */
    end?: StreamEnd;
    data: T;
};
export type Cursor = {
    stream: string;
    afterSequence: number;
    cursor?: number;
    epoch?: string;
};
/** Any line of the wire: an event, one part of a large event (`data` is JSON text), or a notice. */
export type RawFrame = Frame<unknown> & {
    part?: number;
    notice?: StreamNotice;
};
export declare function isEpoch(value: unknown): value is string;
export declare function isStreamEnd(value: unknown): value is StreamEnd;
/**
 * Internal fast path for pre-validated plain frames with object payloads
 * (used by `createReplayBuffer` to skip shape inspection while preserving `data.toJSON('data')`).
 */
export declare function serializeValidatedObjectFrame(stream: string, sequence: number, cursor: number | undefined, data: object, epoch?: string, end?: StreamEnd): string;
export declare function decodeFrameLine(line: string): Frame<unknown>;
/**
 * Decode any line of the wire. A line with `data` follows `decodeFrameLine` exactly; an `epoch` or
 * `end` of another shape is an unknown field and is ignored, as it always was.
 */
export declare function decodeWireLine(line: string): RawFrame;
export declare function isBlankLine(line: string): boolean;
export declare function checkpointCursor(initial: Cursor): Cursor;
export declare function serializeFrameLine<T>(frame: Frame<T>): string;
export declare function encodeLineUtf8(json: string): Uint8Array;
/**
 * Internal fast path for pre-validated plain frames with JSON primitive payloads
 * (used by `createReplayBuffer` to avoid temporary frame objects and shape inspection).
 */
export declare function encodeValidatedPrimitiveFrame(stream: string, sequence: number, cursor: number | undefined, data: string | number | boolean | null, epoch?: string, end?: StreamEnd): Uint8Array;
export declare function encode<T>(frame: Frame<T>): Uint8Array;
/** Encode multiple frames into a single contiguous standalone NDJSON wire buffer. */
export declare function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array;
