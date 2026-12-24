import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js";
import { decodeWireLine, isBlankLine } from "./wire.js";
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const INITIAL_PARTIAL_BUFFER_BYTES = 512;
const BATCH_WINDOW_BYTES = 8192;
const MAX_CACHED_STREAMS = 2048;
const MAX_CACHED_STREAM_CHARS = 256;
const HAS_JSON_ESCAPE_OR_CTRL_RE = /[\x00-\x1f"\\]/;
const WINDOW_HAS_ESCAPE_OR_CTRL_RE = /[\\\x00-\x09\x0b-\x1f]/;
const PARSE_FAILED = Symbol("parse_failed");
const EPOCH_CHAR = new Uint8Array(128);
for (let c = 48; c <= 57; c++)
    EPOCH_CHAR[c] = 1;
for (let c = 65; c <= 90; c++)
    EPOCH_CHAR[c] = 1;
for (let c = 97; c <= 122; c++)
    EPOCH_CHAR[c] = 1;
EPOCH_CHAR[45] = 1; // -
EPOCH_CHAR[46] = 1; // .
EPOCH_CHAR[58] = 1; // :
EPOCH_CHAR[95] = 1; // _
function describeValueType(value) {
    if (value === null)
        return "null";
    if (value === undefined)
        return "undefined";
    const t = typeof value;
    if (t !== "object")
        return t;
    if (Array.isArray(value))
        return "Array";
    const tag = Object.prototype.toString.call(value).slice(8, -1);
    return tag === "Object" ? "object" : tag;
}
function isByteChunk(value) {
    return (value instanceof Uint8Array ||
        (ArrayBuffer.isView(value) && value.BYTES_PER_ELEMENT === 1));
}
function copyBytes(chunk, offset = 0) {
    const view = offset === 0 ? chunk : chunk.subarray(offset);
    const copy = new Uint8Array(view.byteLength);
    copy.set(view);
    return copy;
}
/** Break V8 SlicedString parent pointers so retained names never pin a decoded window. */
function detachString(str) {
    if (str.length < 13)
        return str;
    return JSON.parse(JSON.stringify(str));
}
/** Keep try/catch out of the hot scanner loop so TurboFan optimizes the fast path cleanly. */
function tryParseJson(text) {
    try {
        return JSON.parse(text);
    }
    catch {
        return PARSE_FAILED;
    }
}
/**
 * Check whether UTF-8 bytes in `chunk[start..end)` contain any JSON control character (< 0x20)
 * other than LF (0x0a). Uses 32-bit SWAR with zero false negatives.
 */
function hasCtrlBytes(chunk, start, end) {
    let i = start;
    const ab = chunk.buffer;
    const base = chunk.byteOffset;
    while (i < end && ((base + i) & 3) !== 0) {
        const b = chunk[i++];
        if (b < 32 && b !== 10)
            return true;
    }
    const count = (end - i) >>> 2;
    if (count > 0) {
        const u32 = new Uint32Array(ab, base + i, count);
        let j = 0;
        const unrolled = count - 3;
        for (; j < unrolled; j += 4) {
            const w0 = u32[j];
            const w1 = u32[j + 1];
            const w2 = u32[j + 2];
            const w3 = u32[j + 3];
            if (((((w0 - 0x20202020) & ~w0) |
                ((w1 - 0x20202020) & ~w1) |
                ((w2 - 0x20202020) & ~w2) |
                ((w3 - 0x20202020) & ~w3)) &
                0x80808080) !==
                0) {
                for (let k = j; k < j + 4; k++) {
                    const w = u32[k];
                    if (((w - 0x20202020) & ~w & 0x80808080) !== 0) {
                        const b0 = w & 0xff;
                        const b1 = (w >>> 8) & 0xff;
                        const b2 = (w >>> 16) & 0xff;
                        const b3 = w >>> 24;
                        if ((b0 < 32 && b0 !== 10) ||
                            (b1 < 32 && b1 !== 10) ||
                            (b2 < 32 && b2 !== 10) ||
                            (b3 < 32 && b3 !== 10)) {
                            return true;
                        }
                    }
                }
            }
        }
        for (; j < count; j++) {
            const w = u32[j];
            if (((w - 0x20202020) & ~w & 0x80808080) !== 0) {
                const b0 = w & 0xff;
                const b1 = (w >>> 8) & 0xff;
                const b2 = (w >>> 16) & 0xff;
                const b3 = w >>> 24;
                if ((b0 < 32 && b0 !== 10) ||
                    (b1 < 32 && b1 !== 10) ||
                    (b2 < 32 && b2 !== 10) ||
                    (b3 < 32 && b3 !== 10)) {
                    return true;
                }
            }
        }
        i += count << 2;
    }
    while (i < end) {
        const b = chunk[i++];
        if (b < 32 && b !== 10)
            return true;
    }
    return false;
}
/**
 * Bytes to frames. After `next()` returns true, this object holds the current frame, so no
 * object is allocated per frame. Copy what you keep before the next call.
 */
export class FrameScanner {
    stream = "";
    sequence = 0;
    cursor;
    epoch;
    end;
    part;
    parts;
    notice;
    data;
    /** UTF-8 length of the current line, excluding LF. */
    bytes = 0;
    /** After INVALID_UTF8: the line has no bad byte, it only stops inside a character. */
    cut = false;
    maxFrameBytes;
    maxPendingBytes;
    // Partial-line accumulator across chunk boundaries.
    buffer;
    partialBytes = 0;
    // Two-slot unread chunk queue.
    headChunk;
    headOffset = 0;
    headDetached = false;
    nextChunk;
    nextDetached = false;
    pendingBytes = 0;
    // Active 8 KiB decoded window.
    winText;
    /** The chunk that `winByteStart` counts in. The head moves on before the last line of a window is checked. */
    winChunk;
    winPos = 0;
    winIsAscii = false;
    // Lazy plain check per window: 0 = unchecked, 1 = plain (no backslash/ctrl), -1 = has escape/ctrl.
    winPlain = 0;
    winByteStart = 0;
    winByteEnd = 0;
    badBatchEnd = -1;
    // Bounded stream name table and next-stream predictor.
    names = new Map();
    lastEntry;
    lastEpoch = "";
    hasOptional = false;
    failed = false;
    _decodedBytes = 0;
    constructor(maxFrameBytes = CHAT_STREAM_MAX_FRAME_BYTES, maxPendingBytes) {
        if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
            throw new ChatProtocolError("The chat frame limit maxBytes is invalid.", "INVALID_OPTIONS");
        }
        if (maxPendingBytes !== undefined && (!Number.isSafeInteger(maxPendingBytes) || maxPendingBytes < 1)) {
            throw new ChatProtocolError("The pending byte limit maxPendingBytes is invalid.", "INVALID_OPTIONS");
        }
        this.maxFrameBytes = maxFrameBytes;
        this.maxPendingBytes = maxPendingBytes;
    }
    get decodedBytes() {
        return this.winText !== undefined && this.winIsAscii
            ? this._decodedBytes + this.winPos
            : this._decodedBytes;
    }
    get bufferedBytes() {
        return this.winText !== undefined && this.winIsAscii
            ? this.partialBytes + this.pendingBytes - this.winPos
            : this.partialBytes + this.pendingBytes;
    }
    enqueue(chunk) {
        if (this.failed)
            throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
        if (!isByteChunk(chunk)) {
            throw new ChatProtocolError(`Expected Uint8Array chunks but got ${describeValueType(chunk)}. Convert the source with fromMessages() or fromSse().`, "INVALID_CHUNK");
        }
        const len = chunk.byteLength;
        if (len === 0)
            return;
        if (this.headChunk !== undefined && this.nextChunk !== undefined) {
            throw new ChatProtocolError("Drain pending input before pushing another chunk.", "PENDING_CHUNK_LIMIT");
        }
        const livePending = this.winText !== undefined && this.winIsAscii
            ? this.pendingBytes - this.winPos
            : this.pendingBytes;
        if (this.maxPendingBytes !== undefined && len > this.maxPendingBytes - livePending) {
            throw new ChatProtocolError("Pending decoder input exceeds byte limit.", "PENDING_BYTE_LIMIT");
        }
        if (this.headChunk === undefined) {
            this.headChunk = chunk;
            this.headOffset = 0;
            this.headDetached = false;
            this.badBatchEnd = -1;
        }
        else {
            this.nextChunk = chunk;
            this.nextDetached = false;
        }
        this.pendingBytes += len;
    }
    /**
     * Read the next frame. Returns false when more input is needed. After INVALID_FRAME, `stream` holds
     * the name on the bad line, or "", and the next call continues with the line after it.
     */
    next(final = false) {
        // Ultra-hot fast path for predicted-stream canonical string lines inside an ASCII window.
        const wt = this.winText;
        if (wt !== undefined && this.winIsAscii) {
            const start = this.winPos;
            const last = this.lastEntry;
            const hint = last !== undefined ? last.next : undefined;
            if (hint !== undefined &&
                this.winPlain >= 0 &&
                wt.slice(start, start + hint.len) === hint.prefix) {
                let p = start + hint.len;
                const firstSeq = wt.charCodeAt(p);
                if (firstSeq >= 49 && firstSeq <= 57) {
                    const seqStart = p;
                    let sequence = firstSeq - 48;
                    p++;
                    let c;
                    while ((c = wt.charCodeAt(p)) >= 48 && c <= 57) {
                        sequence = sequence * 10 + (c - 48);
                        p++;
                    }
                    const seqDigits = p - seqStart;
                    if ((seqDigits < 16 || (seqDigits === 16 && Number.isSafeInteger(sequence))) &&
                        c === 44 &&
                        wt.charCodeAt(p + 1) === 34 &&
                        wt.charCodeAt(p + 2) === 100 &&
                        wt.charCodeAt(p + 3) === 97 &&
                        wt.charCodeAt(p + 4) === 116 &&
                        wt.charCodeAt(p + 5) === 97 &&
                        wt.charCodeAt(p + 6) === 34 &&
                        wt.charCodeAt(p + 7) === 58) {
                        const dataStart = p + 8;
                        if (wt.charCodeAt(dataStart) === 34 && (this.winPlain === 1 || this.isWindowPlain(wt))) {
                            const q = wt.indexOf('"', dataStart + 1);
                            if (q > dataStart && wt.charCodeAt(q + 1) === 125 && wt.charCodeAt(q + 2) === 10) {
                                const data = q === dataStart + 1 ? "" : wt.slice(dataStart + 1, q);
                                if (data.indexOf("\n") < 0) {
                                    this.winPos = q + 3;
                                    this.lastEntry = hint;
                                    this.stream = hint.name;
                                    this.sequence = sequence;
                                    this.data = data;
                                    this.bytes = q + 2 - start;
                                    if (this.hasOptional)
                                        this.clearOptional();
                                    return true;
                                }
                            }
                        }
                    }
                }
            }
            const nl = wt.indexOf("\n", start);
            if (nl >= 0) {
                const lineLen = nl - start;
                if (lineLen >= 37 &&
                    wt.charCodeAt(start) === 123 &&
                    wt.charCodeAt(nl - 1) === 125) {
                    this.winPos = nl + 1;
                    if (this.scanFastLine(wt, start, nl, lineLen))
                        return true;
                    this.decodeFallback(wt.slice(start, nl), lineLen);
                    return true;
                }
            }
        }
        return this.nextSlow(final);
    }
    clearOptional() {
        this.cursor = undefined;
        this.epoch = undefined;
        this.end = undefined;
        this.part = undefined;
        this.parts = undefined;
        this.notice = undefined;
        this.hasOptional = false;
    }
    nextSlow(final) {
        while (true) {
            if (this.failed)
                throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED");
            if (this.winText !== undefined) {
                const text = this.winText;
                const textLen = text.length;
                const isAscii = this.winIsAscii;
                let start = this.winPos;
                while (start <= textLen) {
                    const nl = text.indexOf("\n", start);
                    const isLast = nl < 0;
                    const end = isLast ? textLen : nl;
                    let lineBytes;
                    if (isAscii) {
                        if (isLast) {
                            lineBytes = textLen - start;
                            const totalWindowConsumed = textLen + 1;
                            this._decodedBytes += totalWindowConsumed;
                            const chunk = this.headChunk;
                            const nextOff = this.winByteEnd + 1;
                            this.winText = undefined;
                            this.winPos = 0;
                            if (nextOff === chunk.byteLength) {
                                this.advanceHeadToNext();
                            }
                            else {
                                this.headOffset = nextOff;
                                this.pendingBytes -= totalWindowConsumed;
                            }
                        }
                        else {
                            lineBytes = end - start;
                            this.winPos = end + 1;
                        }
                    }
                    else {
                        const chunk = this.headChunk;
                        const off = this.headOffset;
                        if (isLast) {
                            lineBytes = this.winByteEnd - off;
                            const nextOff = this.winByteEnd + 1;
                            this.winText = undefined;
                            this.winPos = 0;
                            if (nextOff === chunk.byteLength) {
                                this.advanceHeadToNext();
                            }
                            else {
                                this.headOffset = nextOff;
                                this.pendingBytes -= lineBytes + 1;
                            }
                        }
                        else {
                            lineBytes = chunk.indexOf(10, off) - off;
                            this.winPos = end + 1;
                            this.headOffset = off + lineBytes + 1;
                            this.pendingBytes -= lineBytes + 1;
                        }
                        this._decodedBytes += lineBytes + 1;
                    }
                    const lineStart = !isAscii && start > 0 && start < end && text.charCodeAt(start) === 0xfeff
                        ? start + 1
                        : start;
                    if (lineStart === end) {
                        if (isLast)
                            break;
                        start = end + 1;
                        continue;
                    }
                    if (end - lineStart >= 37 &&
                        text.charCodeAt(lineStart) === 123 &&
                        text.charCodeAt(end - 1) === 125 &&
                        this.scanFastLine(text, lineStart, end, lineBytes)) {
                        return true;
                    }
                    const line = text.slice(lineStart, end);
                    if (isBlankLine(line)) {
                        if (isLast)
                            break;
                        start = end + 1;
                        continue;
                    }
                    this.decodeFallback(line, lineBytes);
                    return true;
                }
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
            if (this.partialBytes === 0 &&
                offset >= this.badBatchEnd &&
                newline + 1 < len &&
                this.tryStartWindow(chunk, offset, len, newline)) {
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
            let line;
            let totalLineBytes;
            if (this.partialBytes === 0) {
                if (lineLen > this.maxFrameBytes) {
                    this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT");
                }
                line = lineLen === 0 ? "" : this.decodeView(chunk.subarray(offset, newline));
                totalLineBytes = lineLen;
            }
            else {
                if (lineLen > 0)
                    this.appendSlice(chunk, offset, newline);
                totalLineBytes = this.partialBytes;
                line = this.takePartial();
            }
            this._decodedBytes += totalLineBytes + 1;
            if (this.scanSingleLine(line, totalLineBytes))
                return true;
        }
        if (final && this.partialBytes > 0) {
            const totalLineBytes = this.partialBytes;
            const line = this.takePartial();
            this._decodedBytes += totalLineBytes;
            if (this.scanSingleLine(line, totalLineBytes))
                return true;
        }
        this.data = undefined;
        this.notice = undefined;
        this.winChunk = undefined;
        return false;
    }
    /** Copy unread input, so that the caller may reuse its buffer. */
    detach() {
        if (this.headChunk === undefined)
            return;
        if (this.winText !== undefined && this.winPlain === 0) {
            this.isWindowPlain(this.winText);
        }
        if (this.winText !== undefined && this.winIsAscii && this.winPos > 0) {
            const consumed = this.winPos;
            this.headOffset += consumed;
            this.pendingBytes -= consumed;
            this._decodedBytes += consumed;
            this.winText = this.winText.slice(consumed);
            this.winPos = 0;
            this.winByteStart = this.headOffset;
        }
        if (!this.headDetached) {
            const off = this.headOffset;
            this.headChunk = copyBytes(this.headChunk, off);
            this.headOffset = 0;
            if (this.winText !== undefined) {
                this.winByteStart -= off;
                this.winByteEnd -= off;
                this.winChunk = this.headChunk;
            }
            if (this.badBatchEnd >= 0) {
                this.badBatchEnd = this.badBatchEnd > off ? this.badBatchEnd - off : -1;
            }
            this.headDetached = true;
        }
        if (this.nextChunk !== undefined && !this.nextDetached) {
            this.nextChunk = copyBytes(this.nextChunk);
            this.nextDetached = true;
        }
    }
    tryStartWindow(chunk, offset, len, firstNewline) {
        const windowLimit = this.maxFrameBytes < BATCH_WINDOW_BYTES ? this.maxFrameBytes : BATCH_WINDOW_BYTES;
        const searchLimit = offset + windowLimit;
        if (firstNewline >= searchLimit)
            return false;
        const end = searchLimit < len ? searchLimit : len - 1;
        const windowEnd = chunk[end] === 10 ? end : chunk.lastIndexOf(10, end);
        if (windowEnd <= firstNewline)
            return false;
        const span = windowEnd - offset;
        let text;
        try {
            text = UTF8_DECODER.decode(chunk.subarray(offset, windowEnd));
        }
        catch {
            this.badBatchEnd = windowEnd + 1;
            return false;
        }
        this.winText = text;
        this.winChunk = chunk;
        this.winPos = 0;
        this.winIsAscii = text.length === span;
        this.winPlain = 0;
        this.winByteStart = offset;
        this.winByteEnd = windowEnd;
        return true;
    }
    isWindowPlain(text) {
        let p = this.winPlain;
        if (p !== 0)
            return p === 1;
        const chunk = this.winChunk;
        if (chunk !== undefined) {
            p = text.indexOf("\\") < 0 && !hasCtrlBytes(chunk, this.winByteStart, this.winByteEnd) ? 1 : -1;
        }
        else {
            p = !WINDOW_HAS_ESCAPE_OR_CTRL_RE.test(text) ? 1 : -1;
        }
        this.winPlain = p;
        return p === 1;
    }
    scanSingleLine(line, lineBytes) {
        const len = line.length;
        if (len === 0)
            return false;
        if (len >= 37 && line.charCodeAt(0) === 123 && line.charCodeAt(len - 1) === 125) {
            this.winPlain = !WINDOW_HAS_ESCAPE_OR_CTRL_RE.test(line) ? 1 : -1;
            const ok = this.scanFastLine(line, 0, len, lineBytes);
            this.winPlain = 0;
            if (ok)
                return true;
        }
        if (isBlankLine(line))
            return false;
        this.decodeFallback(line, lineBytes);
        return true;
    }
    scanFastLine(text, lineStart, end, lineBytes) {
        let stream;
        let p;
        const last = this.lastEntry;
        const hint = last !== undefined ? last.next : undefined;
        if (hint !== undefined && text.slice(lineStart, lineStart + hint.len) === hint.prefix) {
            stream = hint.name;
            p = lineStart + hint.len;
            this.lastEntry = hint;
        }
        else {
            if (text.slice(lineStart, lineStart + 11) !== '{"stream":"')
                return false;
            const nameStart = lineStart + 11;
            const se = text.indexOf('"', nameStart);
            if (se <= nameStart || se >= end || text.slice(se, se + 13) !== '","sequence":')
                return false;
            const rawName = text.slice(nameStart, se);
            if (this.winPlain !== 1 && HAS_JSON_ESCAPE_OR_CTRL_RE.test(rawName))
                return false;
            let entry = this.names.get(rawName);
            if (entry !== undefined) {
                stream = entry.name;
                if (last !== undefined)
                    last.next = entry;
                this.lastEntry = entry;
            }
            else {
                stream = detachString(rawName);
                if (stream.length <= MAX_CACHED_STREAM_CHARS) {
                    if (this.names.size >= MAX_CACHED_STREAMS) {
                        this.names.clear();
                        this.lastEntry = undefined;
                    }
                    const prefix = `{"stream":"${stream}","sequence":`;
                    entry = { name: stream, prefix, len: prefix.length, next: undefined };
                    this.names.set(stream, entry);
                    if (this.lastEntry !== undefined)
                        this.lastEntry.next = entry;
                    this.lastEntry = entry;
                }
                else {
                    this.lastEntry = undefined;
                }
            }
            p = se + 13;
        }
        if (p >= end)
            return false;
        const firstSeq = text.charCodeAt(p);
        if (firstSeq < 49 || firstSeq > 57)
            return false;
        const seqStart = p;
        let sequence = firstSeq - 48;
        p++;
        while (p < end) {
            const c = text.charCodeAt(p);
            if (c >= 48 && c <= 57) {
                sequence = sequence * 10 + (c - 48);
                p++;
            }
            else
                break;
        }
        const seqDigits = p - seqStart;
        if (seqDigits > 16 || (seqDigits === 16 && !Number.isSafeInteger(sequence)))
            return false;
        let cursor;
        let epoch;
        let streamEnd;
        if (p + 2 >= end)
            return false;
        const keyChar = text.charCodeAt(p + 2);
        if (keyChar !== 100) {
            if (keyChar === 99 && text.slice(p, p + 10) === ',"cursor":') {
                p += 10;
                if (p >= end)
                    return false;
                const firstCur = text.charCodeAt(p);
                if (firstCur < 49 || firstCur > 57)
                    return false;
                const curStart = p;
                let curVal = firstCur - 48;
                p++;
                while (p < end) {
                    const c = text.charCodeAt(p);
                    if (c >= 48 && c <= 57) {
                        curVal = curVal * 10 + (c - 48);
                        p++;
                    }
                    else
                        break;
                }
                const curDigits = p - curStart;
                if (curDigits > 16 || (curDigits === 16 && !Number.isSafeInteger(curVal)))
                    return false;
                cursor = curVal;
            }
            if (p + 3 < end &&
                text.charCodeAt(p + 2) === 101 &&
                text.charCodeAt(p + 3) === 112 &&
                text.slice(p, p + 10) === ',"epoch":"') {
                const epStart = p + 10;
                const epEnd = text.indexOf('"', epStart);
                const epLen = epEnd - epStart;
                if (epLen < 1 || epLen > 64 || epEnd >= end)
                    return false;
                const lastEp = this.lastEpoch;
                if (epLen === lastEp.length && text.slice(epStart, epEnd) === lastEp) {
                    epoch = lastEp;
                }
                else {
                    for (let k = epStart; k < epEnd; k++) {
                        const ch = text.charCodeAt(k);
                        if (ch >= 128 || EPOCH_CHAR[ch] === 0)
                            return false;
                    }
                    epoch = detachString(text.slice(epStart, epEnd));
                    this.lastEpoch = epoch;
                }
                p = epEnd + 1;
            }
            if (p + 3 < end &&
                text.charCodeAt(p + 2) === 101 &&
                text.charCodeAt(p + 3) === 110 &&
                text.slice(p, p + 8) === ',"end":"') {
                const endValStart = p + 8;
                const c0 = text.charCodeAt(endValStart);
                if (c0 === 99) {
                    if (text.slice(endValStart, endValStart + 10) === 'completed"') {
                        streamEnd = "completed";
                        p = endValStart + 10;
                    }
                    else if (text.slice(endValStart, endValStart + 10) === 'cancelled"') {
                        streamEnd = "cancelled";
                        p = endValStart + 10;
                    }
                    else {
                        return false;
                    }
                }
                else if (c0 === 102 && text.slice(endValStart, endValStart + 7) === 'failed"') {
                    streamEnd = "failed";
                    p = endValStart + 7;
                }
                else {
                    return false;
                }
            }
        }
        if (p + 8 >= end ||
            text.charCodeAt(p) !== 44 ||
            text.charCodeAt(p + 1) !== 34 ||
            text.charCodeAt(p + 2) !== 100 ||
            text.charCodeAt(p + 3) !== 97 ||
            text.charCodeAt(p + 4) !== 116 ||
            text.charCodeAt(p + 5) !== 97 ||
            text.charCodeAt(p + 6) !== 34 ||
            text.charCodeAt(p + 7) !== 58) {
            return false;
        }
        const dataStart = p + 8;
        const dataEnd = end - 1;
        let data;
        if (text.charCodeAt(dataStart) === 34 &&
            text.charCodeAt(dataEnd - 1) === 34 &&
            dataStart < dataEnd - 1 &&
            this.isWindowPlain(text)) {
            const closeQuote = text.indexOf('"', dataStart + 1);
            if (closeQuote !== dataEnd - 1)
                return false;
            data = closeQuote === dataStart + 1 ? "" : text.slice(dataStart + 1, closeQuote);
        }
        else {
            const parsed = tryParseJson(text.slice(dataStart, dataEnd));
            if (parsed === PARSE_FAILED)
                return false;
            data = parsed;
        }
        this.stream = stream;
        this.sequence = sequence;
        this.data = data;
        this.bytes = lineBytes;
        if (this.hasOptional) {
            this.cursor = cursor;
            this.epoch = epoch;
            this.end = streamEnd;
            this.part = undefined;
            this.parts = undefined;
            this.notice = undefined;
            this.hasOptional = cursor !== undefined || epoch !== undefined || streamEnd !== undefined;
        }
        else if (cursor !== undefined || epoch !== undefined || streamEnd !== undefined) {
            this.cursor = cursor;
            this.epoch = epoch;
            this.end = streamEnd;
            this.hasOptional = true;
        }
        return true;
    }
    decodeFallback(line, lineBytes) {
        let frame;
        try {
            frame = decodeWireLine(line);
        }
        catch (error) {
            let badStream = "";
            if (error instanceof ChatProtocolError && error.code === "INVALID_FRAME") {
                const named = JSON.parse(line);
                if (named && typeof named.stream === "string") {
                    badStream = detachString(named.stream);
                }
            }
            this.stream = badStream;
            this.data = undefined;
            this.notice = undefined;
            throw error;
        }
        this.stream = this.internStream(frame.stream);
        this.sequence = frame.sequence;
        this.cursor = frame.cursor;
        this.epoch = frame.epoch !== undefined ? this.internEpoch(frame.epoch) : undefined;
        this.end = frame.end;
        this.part = frame.part;
        this.parts = frame.parts;
        this.notice = frame.notice;
        this.data = frame.data;
        this.bytes = lineBytes;
        this.hasOptional =
            frame.cursor !== undefined ||
                frame.epoch !== undefined ||
                frame.end !== undefined ||
                frame.part !== undefined ||
                frame.parts !== undefined ||
                frame.notice !== undefined;
    }
    internStream(name) {
        const existing = this.names.get(name);
        if (existing !== undefined)
            return existing.name;
        const owned = detachString(name);
        if (owned.length <= MAX_CACHED_STREAM_CHARS && !HAS_JSON_ESCAPE_OR_CTRL_RE.test(owned)) {
            if (this.names.size >= MAX_CACHED_STREAMS) {
                this.names.clear();
                this.lastEntry = undefined;
            }
            const prefix = `{"stream":"${owned}","sequence":`;
            this.names.set(owned, { name: owned, prefix, len: prefix.length, next: undefined });
        }
        return owned;
    }
    internEpoch(epoch) {
        if (epoch === this.lastEpoch)
            return this.lastEpoch;
        const owned = detachString(epoch);
        this.lastEpoch = owned;
        return owned;
    }
    advanceHeadToNext() {
        this.winText = undefined;
        this.winPos = 0;
        this.badBatchEnd = -1;
        if (this.headChunk !== undefined) {
            this.pendingBytes -= this.headChunk.byteLength - this.headOffset;
        }
        this.headChunk = this.nextChunk;
        this.headOffset = 0;
        this.headDetached = this.nextDetached;
        this.nextChunk = undefined;
        this.nextDetached = false;
    }
    fail(message, code) {
        this.failed = true;
        this.winText = undefined;
        this.winPos = 0;
        this.badBatchEnd = -1;
        this.headChunk = undefined;
        this.headOffset = 0;
        this.headDetached = false;
        this.nextChunk = undefined;
        this.nextDetached = false;
        this.pendingBytes = 0;
        this.partialBytes = 0;
        this.buffer = undefined;
        this.data = undefined;
        this.notice = undefined;
        throw new ChatProtocolError(message, code);
    }
    appendSlice(chunk, start, end) {
        const len = end - start;
        if (this.partialBytes + len > this.maxFrameBytes) {
            this.fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT");
        }
        const required = this.partialBytes + len;
        let buf = this.buffer;
        if (buf === undefined) {
            buf = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, INITIAL_PARTIAL_BUFFER_BYTES)));
            this.buffer = buf;
        }
        else if (required > buf.byteLength) {
            const next = new Uint8Array(Math.min(this.maxFrameBytes, Math.max(required, buf.byteLength * 2)));
            next.set(buf.subarray(0, this.partialBytes));
            buf = next;
            this.buffer = buf;
        }
        buf.set(start === 0 && end === chunk.byteLength ? chunk : chunk.subarray(start, end), this.partialBytes);
        this.partialBytes = required;
    }
    decodeView(view) {
        try {
            return UTF8_DECODER.decode(view);
        }
        catch {
            try {
                new TextDecoder("utf-8", { fatal: true }).decode(view, { stream: true });
                this.cut = true;
            }
            catch { /* a bad byte */ }
            this.fail("The chat stream returned invalid UTF-8.", "INVALID_UTF8");
        }
    }
    takePartial() {
        const buf = this.buffer;
        const len = this.partialBytes;
        this.partialBytes = 0;
        return this.decodeView(buf.subarray(0, len));
    }
}
