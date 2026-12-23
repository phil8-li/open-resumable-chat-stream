import { ChatProtocolError } from "./decoder.js";
import type { StreamNotice } from "./protocol.js";
import { type Cursor, type RawFrame, type StreamEnd } from "./wire.js";
/** Receive position of one stream. Every reader shares these rules. */
export type Lane = {
    readonly stream: string;
    /** Last sequence taken from the wire. Inside a value that arrives in parts, this is its last part. */
    sequence: number;
    cursor: number | undefined;
    epoch: string | undefined;
    end: StreamEnd | undefined;
    /** JSON text of a value that is still arriving in parts. */
    held: string[] | undefined;
    heldBytes: number;
    /** Number of parts of the held value, and the position before its first part. */
    heldParts: number;
    heldAfter: number;
    heldCursor: number | undefined;
    heldEpoch: string | undefined;
};
export declare const HELD: unique symbol;
export declare function createLane(initial: Cursor): Lane;
/**
 * Returns -1 for a duplicate, or the log cursor after this frame. Throws before any change. The only
 * change it makes: a repeated last frame that carries `end` ends the lane, so a reader that resumes
 * exactly at the end learns that nothing follows. The first `end` stays.
 */
export declare function checkFrame(lane: Lane, frame: RawFrame): number;
/**
 * The value to parse, or HELD while parts are missing. Never changes the lane, so a caller may repeat it
 * after back-pressure. `maxBytes` limits the wire bytes of all parts of one value.
 */
export declare function payloadOf(lane: Lane, frame: RawFrame, bytes: number, maxBytes: number): unknown;
/**
 * Move past a frame that the caller accepted. `next` comes from `checkFrame`. A FrameScanner carries
 * `bytes`; for a bare frame the length of the text stands in, so held parts never count as zero.
 */
export declare function advance(lane: Lane, frame: RawFrame & {
    bytes?: number;
}, next: number): void;
/** Forget a value that is still arriving and move back to the position before its first part. */
export declare function dropHeld(lane: Lane): void;
/** The error that a notice stands for. */
export declare function noticeError(stream: string, notice: StreamNotice): ChatProtocolError;
/** The position to ask the sender for. Only the process that holds the parts may use it inside a value. */
export declare function laneCursor(lane: Lane): Cursor;
/** The position to store: never inside a value that arrives in parts. */
export declare function laneCheckpoint(lane: Lane): Cursor;
