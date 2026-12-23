import { ChatProtocolError } from "./decoder.js";
import type { StreamNotice } from "./protocol.js";
import { type Cursor, type RawFrame, type StreamEnd } from "./wire.js";
/** Receive position of one stream. Every reader shares these rules. */
export type Lane = {
    readonly stream: string;
    /** Last sequence taken from the wire. */
    sequence: number;
    cursor: number | undefined;
    epoch: string | undefined;
    end: StreamEnd | undefined;
    /** JSON text of a value that is still arriving in parts. */
    held: string[] | undefined;
    heldBytes: number;
};
export declare const HELD: unique symbol;
export declare function createLane(initial: Cursor): Lane;
/** Returns -1 for a duplicate, or the log cursor after this frame. Throws before any change. */
export declare function checkFrame(lane: Lane, frame: RawFrame): number;
/** The value to parse, or HELD while parts are missing. */
export declare function payloadOf(lane: Lane, frame: RawFrame, bytes: number, maxBytes: number): unknown;
/** Move past a frame that the caller accepted. `next` comes from `checkFrame`. */
export declare function advance(lane: Lane, frame: RawFrame, next: number): void;
/** Forget a value that is still arriving and move back to the position before its first part. */
export declare function dropHeld(lane: Lane): void;
/** The error that a notice stands for. */
export declare function noticeError(stream: string, notice: StreamNotice): ChatProtocolError;
export declare function laneCursor(lane: Lane): Cursor;
