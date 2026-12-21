export const CHAT_STREAM_MAX_FRAME_BYTES = 8 * 1024 * 1024;
export class ChatProtocolError extends Error {
    constructor(message) {
        super(message);
        this.name = "ChatProtocolError";
    }
}
export class ChatNdjsonDecoder {
    buffer;
    bytes = 0;
    maxFrameBytes;
    constructor(maxFrameBytes = CHAT_STREAM_MAX_FRAME_BYTES) {
        if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
            throw new ChatProtocolError("The chat frame limit is invalid.");
        }
        this.maxFrameBytes = maxFrameBytes;
        this.buffer = new Uint8Array(Math.min(maxFrameBytes, 64 * 1024));
    }
    // The decoder, not the generator, owns unread tails when a consumer breaks.
    pending = [];
    failed = false;
    push(chunk) {
        // Allow a previous unread tail and one new chunk, never an unbounded queue.
        if (chunk.byteLength && this.pending.length >= 2)
            throw new ChatProtocolError("Drain pending input before pushing another chunk.");
        if (!this.failed && chunk.byteLength)
            this.pending.push(chunk);
        return this.drain(false);
    }
    finish() {
        return this.drain(true);
    }
    *drain(final) {
        while (true) {
            if (this.failed)
                throw new ChatProtocolError("Decoder failed; start a new connection.");
            const chunk = this.pending[0];
            if (!chunk)
                break;
            const newline = chunk.indexOf(10);
            if (newline < 0) {
                this.append(chunk);
                this.pending.shift();
                continue;
            }
            this.append(chunk.subarray(0, newline));
            if (newline + 1 === chunk.length)
                this.pending.shift();
            else
                this.pending[0] = chunk.subarray(newline + 1);
            yield this.take();
        }
        if (final && this.bytes)
            yield this.take();
    }
    fail(message) {
        this.failed = true;
        this.pending.length = 0;
        this.bytes = 0;
        throw new ChatProtocolError(message);
    }
    append(part) {
        if (this.bytes + part.byteLength > this.maxFrameBytes) {
            this.fail("The chat stream returned an oversized frame.");
        }
        const required = this.bytes + part.byteLength;
        if (required > this.buffer.byteLength) {
            const next = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, this.buffer.byteLength * 2)));
            next.set(this.buffer.subarray(0, this.bytes));
            this.buffer = next;
        }
        this.buffer.set(part, this.bytes);
        this.bytes = required;
    }
    take() {
        const decoder = new TextDecoder("utf-8", { fatal: true });
        try {
            return decoder.decode(this.buffer.subarray(0, this.bytes));
        }
        catch {
            this.fail("The chat stream returned invalid UTF-8.");
        }
        finally {
            this.bytes = 0;
        }
    }
}
