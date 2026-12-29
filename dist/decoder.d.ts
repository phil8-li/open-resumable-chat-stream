export declare const CHAT_STREAM_MAX_FRAME_BYTES: number;
export type ChatErrorCode = "DECODER_FAILED" | "FRAME_BYTE_LIMIT" | "INVALID_ACK" | "INVALID_CALLBACK" | "INVALID_CHUNK" | "INVALID_CURSOR" | "INVALID_FRAME" | "INVALID_JSON" | "INVALID_OPTIONS" | "INVALID_SEQUENCE" | "INVALID_SEQUENCE_STATE" | "INVALID_UTF8" | "MIXED_SEQUENCE_MODE" | "PARSE_ERROR" | "PENDING_BYTE_LIMIT" | "PENDING_CHUNK_LIMIT" | "PROTOCOL_ERROR" | "QUEUE_BYTE_LIMIT" | "QUEUE_FRAME_LIMIT" | "READER_CLOSED" | "REPLAY_CONFLICT" | "REPLAY_UNVERIFIED" | "REPLAY_WINDOW_EXPIRED" | "REQUEST_REJECTED" | "SEQUENCE_GAP" | "STREAM_CANCELLED" | "STREAM_ENDED" | "STREAM_LIMIT" | "UNKNOWN_STREAM" | "WRONG_STREAM";
/** What a refused HTTP response said. Only with `errorDetails` of `fetchFrames`. */
export type HttpErrorDetails = {
    status: number;
    /** What the body was. Only "json" and "text" can give a message. "unusable": cut, broken, binary, or not an error text. */
    body: "json" | "text" | "html" | "empty" | "unusable";
    /** For a person, from the server. Show it as text, never as HTML. */
    message?: string;
    code?: string | number;
    type?: string;
    /** Reading stopped at 16 KiB. An unusable prefix needs no further read to check for EOF. */
    truncated?: true;
};
export declare class ChatProtocolError extends Error {
    readonly code: ChatErrorCode;
    readonly http?: HttpErrorDetails;
    constructor(message: string, code?: ChatErrorCode);
}
export declare class ChatNdjsonDecoder {
    private buffer;
    private bytes;
    private readonly maxFrameBytes;
    private readonly maxPendingBytes;
    private headChunk;
    private headOffset;
    private headDetached;
    private nextChunk;
    private nextDetached;
    private pendingBytes;
    private batchText;
    private batchCharPos;
    private batchIsAscii;
    private batchByteEnd;
    private badBatchEnd;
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
    /** Copy unread input of queued chunks into standalone memory so callers may reuse read buffers. */
    detach(): void;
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
     * When >= 2 complete lines reside inside `chunk` within a window of `min(16 KiB, maxFrameBytes)`,
     * decode the slice in a single TextDecoder call. On invalid UTF-8 anywhere in the window,
     * remember `windowEnd + 1` and fall back to linear line-by-line decoding up to that boundary.
     */
    private tryStartBatch;
    private consumeBatchLine;
    private advanceHeadToNext;
    private fail;
    private appendSlice;
    private decodeView;
    private take;
}
