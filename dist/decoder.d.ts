export declare const CHAT_STREAM_MAX_FRAME_BYTES: number;
export declare class ChatProtocolError extends Error {
    constructor(message: string);
}
export declare class ChatNdjsonDecoder {
    private buffer;
    private bytes;
    private readonly maxFrameBytes;
    constructor(maxFrameBytes?: number);
    private readonly pending;
    private failed;
    push(chunk: Uint8Array): Generator<string>;
    finish(): Generator<string>;
    private drain;
    private fail;
    private append;
    private take;
}
