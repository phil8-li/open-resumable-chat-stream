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
    /** After INVALID_UTF8: the line has no bad byte, it only stops inside a character. */
    cut: boolean;
    private readonly maxFrameBytes;
    private readonly maxPendingBytes;
    private buffer;
    private partialBytes;
    private headChunk;
    private headOffset;
    private headDetached;
    private nextChunk;
    private nextDetached;
    private pendingBytes;
    private winText;
    /** The chunk that `winByteStart` counts in. The head moves on before the last line of a window is checked. */
    private winChunk;
    private winPos;
    private winIsAscii;
    private winPlain;
    private winByteStart;
    private winByteEnd;
    private badBatchEnd;
    private readonly names;
    private lastEntry;
    private lastEpoch;
    private hasOptional;
    private failed;
    private _decodedBytes;
    constructor(maxFrameBytes?: number, maxPendingBytes?: number);
    get decodedBytes(): number;
    get bufferedBytes(): number;
    enqueue(chunk: Uint8Array): void;
    /**
     * Read the next frame. Returns false when more input is needed. After INVALID_FRAME, `stream` holds
     * the name on the bad line, or "", and the next call continues with the line after it.
     */
    next(final?: boolean): boolean;
    private clearOptional;
    private nextSlow;
    /** Copy unread input, so that the caller may reuse its buffer. */
    detach(): void;
    private tryStartWindow;
    private isWindowPlain;
    private scanSingleLine;
    private scanFastLine;
    private decodeFallback;
    private internStream;
    private internEpoch;
    private advanceHeadToNext;
    private fail;
    private appendSlice;
    private decodeView;
    private takePartial;
}
