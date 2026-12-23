import type { StreamNotice } from "./protocol.js";
import { type StreamEnd } from "./wire.js";
/**
 * Bytes to frames. After `next()` returns true, this object holds the current frame, so no
 * object is allocated per frame. Copy what you keep before the next call.
 */
export declare class FrameScanner {
    stream: string;
    sequence: number;
    cursor: number | undefined;
    epoch: string | undefined;
    end: StreamEnd | undefined;
    part: number | undefined;
    parts: number | undefined;
    notice: StreamNotice | undefined;
    data: unknown;
    /** UTF-8 length of the current line, excluding LF. */
    bytes: number;
    private readonly decoder;
    constructor(maxFrameBytes?: number, maxPendingBytes?: number);
    get decodedBytes(): number;
    get bufferedBytes(): number;
    enqueue(chunk: Uint8Array): void;
    /**
     * Read the next frame. Returns false when more input is needed. After INVALID_FRAME, `stream` holds
     * the name on the bad line, or "", and the next call continues with the line after it.
     */
    next(final?: boolean): boolean;
    /** Copy unread input, so that the caller may reuse its buffer. */
    detach(): void;
}
