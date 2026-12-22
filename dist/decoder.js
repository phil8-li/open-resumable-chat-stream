export const CHAT_STREAM_MAX_FRAME_BYTES = 8 * 1024 * 1024;
// Stateless single-shot UTF-8 decoder (fatal: true resets automatically per call).
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const INITIAL_PARTIAL_BUFFER_BYTES = 512;
export class ChatProtocolError extends Error {
    code;
    constructor(message, code = "PROTOCOL_ERROR") {
        super(message);
        this.code = code;
        this.name = "ChatProtocolError";
    }
}
export class ChatNdjsonDecoder {
    buffer;
    bytes = 0;
    maxFrameBytes;
    maxPendingBytes;
    // Two-slot unread queue with an offset cursor avoids subarray() and shift() per line.
    headChunk;
    headOffset = 0;
    nextChunk;
    pendingBytes = 0;
    // Optimistic batch-decoded slice of complete lines within headChunk.
    batchText;
    batchCharPos = 0;
    batchIsAscii = false;
    batchHasBom = false;
    batchByteEnd = 0;
    failed = false;
    _decodedBytes = 0;
    _lastLineBytes = 0;
    constructor(maxFrameBytes = CHAT_STREAM_MAX_FRAME_BYTES, maxPendingBytes) {
        if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
            throw new ChatProtocolError("The chat frame limit is invalid.", "INVALID_OPTIONS");
        }
        if (maxPendingBytes !== undefined && (!Number.isSafeInteger(maxPendingBytes) || maxPendingBytes < 1)) {
            throw new ChatProtocolError("The pending byte limit is invalid.", "INVALID_OPTIONS");
        }
        this.maxFrameBytes = maxFrameBytes;
        this.maxPendingBytes = maxPendingBytes;
    }
    /** Total UTF-8 bytes decoded across completed lines (including LF delimiters). */
    get decodedBytes() {
        return this._decodedBytes;
    }
    /** Current bytes retained in the partial-line buffer plus unread pending chunks. */
    get bufferedBytes() {
        return this.bytes + this.pendingBytes;
    }
    /** UTF-8 byte length of the most recently emitted line (excluding LF). */
    get lastLineBytes() {
        return this._lastLineBytes;
    }
    /** Enqueue one chunk while enforcing chunk-count and opt-in pending byte budgets. */
    enqueue(chunk) {
        if (this.failed)
            throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
        const len = chunk.byteLength;
        if (len === 0)
            return;
        // Allow a previous unread tail and one new chunk, never an unbounded queue.
        if (this.headChunk !== undefined && this.nextChunk !== undefined) {
            throw new ChatProtocolError("Drain pending input before pushing another chunk.", "PENDING_CHUNK_LIMIT");
        }
        if (this.maxPendingBytes !== undefined && len > this.maxPendingBytes - this.pendingBytes) {
            throw new ChatProtocolError("Pending decoder input exceeds byte limit.", "PENDING_BYTE_LIMIT");
        }
        if (this.headChunk === undefined) {
            this.headChunk = chunk;
            this.headOffset = 0;
        }
        else {
            this.nextChunk = chunk;
        }
        this.pendingBytes += len;
    }
    push(chunk) {
        if (!this.failed)
            this.enqueue(chunk);
        return this.drain(false);
    }
    finish() {
        return this.drain(true);
    }
    /**
     * Non-generator hot path: synchronously emits every complete line in `chunk`
     * without allocating a generator or per-line iterator results.
     */
    pushEach(chunk, onLine) {
        this.enqueue(chunk);
        this.drainEach(false, onLine);
    }
    /** Non-generator hot path counterpart to `finish()`. */
    finishEach(onLine) {
        this.drainEach(true, onLine);
    }
    /**
     * Pull the next complete line without allocating a generator.
     * Returns `undefined` when no further complete lines are available.
     */
    nextLine(final = false) {
        while (true) {
            if (this.failed)
                throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
            if (this.batchText !== undefined) {
                return this.consumeBatchLine();
            }
            const chunk = this.headChunk;
            if (chunk === undefined)
                break;
            const offset = this.headOffset;
            const len = chunk.byteLength;
            const newline = chunk.indexOf(10, offset);
            if (newline < 0) {
                this.advanceHeadToNext();
                this.appendSlice(chunk, offset, len);
                continue;
            }
            // Optimistic batch UTF-8 decode only when bytes remain after the first newline.
            if (this.bytes === 0 && newline + 1 < len && this.tryStartBatch(chunk, offset, len, newline)) {
                return this.consumeBatchLine();
            }
            const lineLen = newline - offset;
            const nextOffset = newline + 1;
            if (nextOffset === len) {
                this.advanceHeadToNext();
            }
            else {
                this.headOffset = nextOffset;
                this.pendingBytes -= lineLen + 1;
            }
            if (this.bytes === 0) {
                if (lineLen > this.maxFrameBytes) {
                    this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT");
                }
                const line = lineLen === 0 ? "" : this.decodeView(chunk.subarray(offset, newline));
                this._lastLineBytes = lineLen;
                this._decodedBytes += lineLen + 1;
                return line;
            }
            if (lineLen > 0)
                this.appendSlice(chunk, offset, newline);
            const totalLineBytes = this.bytes;
            const line = this.take();
            this._lastLineBytes = totalLineBytes;
            this._decodedBytes += totalLineBytes + 1;
            return line;
        }
        if (final && this.bytes > 0) {
            const totalLineBytes = this.bytes;
            const line = this.take();
            this._lastLineBytes = totalLineBytes;
            this._decodedBytes += totalLineBytes;
            return line;
        }
        return undefined;
    }
    *drain(final) {
        while (true) {
            const line = this.nextLine(final);
            if (line === undefined)
                return;
            yield line;
        }
    }
    drainEach(final, onLine) {
        while (true) {
            if (this.failed)
                throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
            if (this.batchText !== undefined) {
                this.drainBatch(onLine);
                continue;
            }
            const chunk = this.headChunk;
            if (chunk === undefined)
                break;
            const offset = this.headOffset;
            const len = chunk.byteLength;
            const newline = chunk.indexOf(10, offset);
            if (newline < 0) {
                this.advanceHeadToNext();
                this.appendSlice(chunk, offset, len);
                continue;
            }
            if (this.bytes === 0 && newline + 1 < len && this.tryStartBatch(chunk, offset, len, newline)) {
                this.drainBatch(onLine);
                continue;
            }
            const lineLen = newline - offset;
            const nextOffset = newline + 1;
            if (nextOffset === len) {
                this.advanceHeadToNext();
            }
            else {
                this.headOffset = nextOffset;
                this.pendingBytes -= lineLen + 1;
            }
            if (this.bytes === 0) {
                if (lineLen > this.maxFrameBytes) {
                    this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT");
                }
                const line = lineLen === 0 ? "" : this.decodeView(chunk.subarray(offset, newline));
                this._lastLineBytes = lineLen;
                this._decodedBytes += lineLen + 1;
                onLine(line);
            }
            else {
                if (lineLen > 0)
                    this.appendSlice(chunk, offset, newline);
                const totalLineBytes = this.bytes;
                const line = this.take();
                this._lastLineBytes = totalLineBytes;
                this._decodedBytes += totalLineBytes + 1;
                onLine(line);
            }
        }
        if (final && this.bytes > 0) {
            const totalLineBytes = this.bytes;
            const line = this.take();
            this._lastLineBytes = totalLineBytes;
            this._decodedBytes += totalLineBytes;
            onLine(line);
        }
    }
    /**
     * When >= 2 complete lines reside inside `chunk` within a window of `maxFrameBytes`,
     * decode the entire slice in a single TextDecoder call. On invalid UTF-8 anywhere in
     * the slice, return false to fall back to exact line-by-line decoding.
     */
    tryStartBatch(chunk, offset, len, firstNewline) {
        const searchLimit = offset + this.maxFrameBytes;
        const windowEnd = chunk.lastIndexOf(10, searchLimit < len ? searchLimit : len - 1);
        if (windowEnd <= firstNewline)
            return false;
        const span = windowEnd - offset;
        let text;
        try {
            text = UTF8_DECODER.decode(chunk.subarray(offset, windowEnd));
        }
        catch {
            return false;
        }
        const isAscii = text.length === span;
        this.batchText = text;
        this.batchCharPos = 0;
        this.batchIsAscii = isAscii;
        this.batchHasBom = !isAscii && text.indexOf("\uFEFF") >= 0;
        this.batchByteEnd = windowEnd;
        return true;
    }
    drainBatch(onLine) {
        const text = this.batchText;
        const chunk = this.headChunk;
        const isAscii = this.batchIsAscii;
        const hasBom = this.batchHasBom;
        const byteEnd = this.batchByteEnd;
        const textLen = text.length;
        let startChar = this.batchCharPos;
        let offset = this.headOffset;
        let pending = this.pendingBytes;
        let decoded = this._decodedBytes;
        while (true) {
            const nlChar = text.indexOf("\n", startChar);
            if (nlChar >= 0) {
                const bomSkip = hasBom && startChar > 0 && startChar < nlChar && text.charCodeAt(startChar) === 0xfeff
                    ? 1
                    : 0;
                const lineStart = startChar + bomSkip;
                const line = lineStart === nlChar ? "" : text.slice(lineStart, nlChar);
                const lineBytes = isAscii
                    ? nlChar - startChar
                    : chunk.indexOf(10, offset) - offset;
                startChar = nlChar + 1;
                offset += lineBytes + 1;
                pending -= lineBytes + 1;
                decoded += lineBytes + 1;
                this.batchCharPos = startChar;
                this.headOffset = offset;
                this.pendingBytes = pending;
                this._lastLineBytes = lineBytes;
                this._decodedBytes = decoded;
                onLine(line);
                if (this.failed)
                    throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
                if (this.batchText !== text)
                    return;
            }
            else {
                const bomSkip = hasBom && startChar > 0 && startChar < textLen && text.charCodeAt(startChar) === 0xfeff
                    ? 1
                    : 0;
                const lineStart = startChar + bomSkip;
                const line = lineStart === textLen ? "" : text.slice(lineStart);
                const lineBytes = byteEnd - offset;
                const nextOffset = byteEnd + 1;
                this.batchText = undefined;
                this.batchHasBom = false;
                if (nextOffset === chunk.byteLength) {
                    this.pendingBytes = pending - (chunk.byteLength - offset);
                    this.headChunk = this.nextChunk;
                    this.headOffset = 0;
                    this.nextChunk = undefined;
                }
                else {
                    this.headOffset = nextOffset;
                    this.pendingBytes = pending - (lineBytes + 1);
                }
                this._lastLineBytes = lineBytes;
                this._decodedBytes = decoded + lineBytes + 1;
                onLine(line);
                if (this.failed)
                    throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
                return;
            }
        }
    }
    consumeBatchLine() {
        const text = this.batchText;
        const chunk = this.headChunk;
        const startChar = this.batchCharPos;
        const nlChar = text.indexOf("\n", startChar);
        const offset = this.headOffset;
        if (nlChar >= 0) {
            // TextDecoder already stripped at most one BOM at startChar === 0; match per-line BOM stripping on subsequent lines.
            const bomSkip = this.batchHasBom && startChar > 0 && startChar < nlChar && text.charCodeAt(startChar) === 0xfeff
                ? 1
                : 0;
            const lineStart = startChar + bomSkip;
            const line = lineStart === nlChar ? "" : text.slice(lineStart, nlChar);
            const lineBytes = this.batchIsAscii
                ? nlChar - startChar
                : chunk.indexOf(10, offset) - offset;
            this.batchCharPos = nlChar + 1;
            this.headOffset = offset + lineBytes + 1;
            this.pendingBytes -= lineBytes + 1;
            this._lastLineBytes = lineBytes;
            this._decodedBytes += lineBytes + 1;
            return line;
        }
        // Final line in the batch window, terminated at batchByteEnd.
        const bomSkip = this.batchHasBom && startChar > 0 && startChar < text.length && text.charCodeAt(startChar) === 0xfeff
            ? 1
            : 0;
        const lineStart = startChar + bomSkip;
        const line = lineStart === text.length ? "" : text.slice(lineStart);
        const lineBytes = this.batchByteEnd - offset;
        const nextOffset = this.batchByteEnd + 1;
        this.batchText = undefined;
        this.batchHasBom = false;
        if (nextOffset === chunk.byteLength) {
            this.advanceHeadToNext();
        }
        else {
            this.headOffset = nextOffset;
            this.pendingBytes -= lineBytes + 1;
        }
        this._lastLineBytes = lineBytes;
        this._decodedBytes += lineBytes + 1;
        return line;
    }
    advanceHeadToNext() {
        this.batchText = undefined;
        this.batchHasBom = false;
        if (this.headChunk !== undefined) {
            this.pendingBytes -= this.headChunk.byteLength - this.headOffset;
        }
        this.headChunk = this.nextChunk;
        this.headOffset = 0;
        this.nextChunk = undefined;
    }
    fail(message, code) {
        this.failed = true;
        this.batchText = undefined;
        this.batchHasBom = false;
        this.headChunk = undefined;
        this.headOffset = 0;
        this.nextChunk = undefined;
        this.pendingBytes = 0;
        this.bytes = 0;
        this.buffer = undefined;
        throw new ChatProtocolError(message, code);
    }
    appendSlice(chunk, start, end) {
        const len = end - start;
        if (this.bytes + len > this.maxFrameBytes) {
            this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT");
        }
        const required = this.bytes + len;
        let buf = this.buffer;
        if (buf === undefined) {
            buf = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, INITIAL_PARTIAL_BUFFER_BYTES)));
            this.buffer = buf;
        }
        else if (required > buf.byteLength) {
            const next = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, buf.byteLength * 2)));
            next.set(buf.subarray(0, this.bytes));
            buf = next;
            this.buffer = buf;
        }
        buf.set(start === 0 && end === chunk.byteLength ? chunk : chunk.subarray(start, end), this.bytes);
        this.bytes = required;
    }
    decodeView(view) {
        try {
            return UTF8_DECODER.decode(view);
        }
        catch {
            this.fail("The chat stream returned invalid UTF-8.", "INVALID_UTF8");
        }
    }
    take() {
        const buf = this.buffer;
        const len = this.bytes;
        this.bytes = 0;
        return this.decodeView(buf.subarray(0, len));
    }
}
