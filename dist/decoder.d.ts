export declare const CHAT_STREAM_MAX_FRAME_BYTES: number;
export declare class ChatProtocolError extends Error {
    constructor(message: string);
}
export declare class ChatNdjsonDecoder {
    private buffer;
    private bytes;
    private readonly maxFrameBytes;
    private readonly maxPendingBytes;
    private headChunk;
    private headOffset;
    private nextChunk;
    private pendingBytes;
    private batchText;
    private batchCharPos;
    private batchIsAscii;
    private batchHasBom;
    private batchByteEnd;
    private failed;
    private _decodedBytes;
    private _lastLineBytes;
    constructor(maxFrameBytes?: number, maxPendingBytes?: number);
    /** Total UTF-8 bytes decoded across completed lines (including LF delimiters). */
    get decodedBytes(): number;
    /** Current bytes retained in the partial-line buffer plus unread pending chunks. */
    get bufferedBytes(): number;
    /** UTF-8 byte length of the most recently emitted line (excluding LF). */
    get lastLineBytes(): number;
    /** Enqueue one chunk while enforcing chunk-count and opt-in pending byte budgets. */
    enqueue(chunk: Uint8Array): void;
    push(chunk: Uint8Array): Generator<string>;
    finish(): Generator<string>;
    /**
     * Non-generator hot path: synchronously emits every complete line in `chunk`
     * without allocating a generator or per-line iterator results.
     */
    pushEach(chunk: Uint8Array, onLine: (line: string) => void): void;
    /** Non-generator hot path counterpart to `finish()`. */
    finishEach(onLine: (line: string) => void): void;
    /**
     * Pull the next complete line without allocating a generator.
     * Returns `undefined` when no further complete lines are available.
     */
    nextLine(final?: boolean): string | undefined;
    private drain;
    private drainEach;
    /**
     * When >= 2 complete lines reside inside `chunk` within a window of `maxFrameBytes`,
     * decode the entire slice in a single TextDecoder call. On invalid UTF-8 anywhere in
     * the slice, return false to fall back to exact line-by-line decoding.
     */
    private tryStartBatch;
    private drainBatch;
    private consumeBatchLine;
    private advanceHeadToNext;
    private fail;
    private appendSlice;
    private decodeView;
    private take;
}
