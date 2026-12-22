import { ChatProtocolError } from "./decoder.js";
import { createSequenceState } from "./sequence.js";
const UTF8_ENCODER = new TextEncoder();
const ENCODE_SCRATCH = new Uint8Array(8192);
const ENCODE_SCRATCH_MAX_CHARS = Math.floor((ENCODE_SCRATCH.byteLength - 1) / 3);
const BATCH_CHAR_FLUSH_THRESHOLD = 4 * 1024 * 1024;
const gBuffer = globalThis.Buffer;
const FAST_BUFFER = gBuffer && typeof gBuffer.alloc === "function" ? gBuffer : undefined;
export function decodeFrameLine(line) {
    let value;
    try {
        value = JSON.parse(line);
    }
    catch {
        throw new ChatProtocolError("Invalid frame JSON", "INVALID_JSON");
    }
    if (!value ||
        typeof value !== "object" ||
        Array.isArray(value) ||
        typeof value.stream !== "string" ||
        !value.stream ||
        !Number.isSafeInteger(value.sequence) ||
        value.sequence < 1 ||
        (value.cursor !== undefined && (!Number.isSafeInteger(value.cursor) || value.cursor < 1)) ||
        !Object.hasOwn(value, "data")) {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    return value;
}
export function isBlankLine(line) {
    const len = line.length;
    if (len === 0)
        return true;
    // Fast path: valid JSON objects start with '{' (0x7b), never whitespace.
    if (line.charCodeAt(0) === 123)
        return false;
    return line.trim().length === 0;
}
export function checkpointCursor(initial) {
    if (!initial ||
        typeof initial !== "object" ||
        typeof initial.stream !== "string" ||
        !initial.stream ||
        !Number.isSafeInteger(initial.afterSequence) ||
        initial.afterSequence < 0) {
        throw new ChatProtocolError("Invalid cursor", "INVALID_CURSOR");
    }
    const { stream, afterSequence, cursor } = initial;
    createSequenceState({ lastSequence: afterSequence, lastCursor: cursor });
    return cursor === undefined ? { stream, afterSequence } : { stream, afterSequence, cursor };
}
export function serializeFrameLine(frame) {
    if (!frame || typeof frame !== "object" || Array.isArray(frame)) {
        throw new ChatProtocolError("Invalid stream frame");
    }
    const proto = Object.getPrototypeOf(frame);
    const isPlain = (proto === Object.prototype || proto === null) &&
        typeof frame.toJSON !== "function";
    if (isPlain) {
        let mask = 0;
        let hasExtra = false;
        for (const k in frame) {
            if (k === "stream")
                mask |= 1;
            else if (k === "sequence")
                mask |= 2;
            else if (k === "data")
                mask |= 4;
            else if (k === "cursor")
                mask |= 8;
            else {
                hasExtra = true;
                break;
            }
        }
        if (!hasExtra &&
            (mask & 7) === 7 &&
            Object.hasOwn(frame, "stream") &&
            Object.hasOwn(frame, "sequence") &&
            Object.hasOwn(frame, "data") &&
            ((mask & 8) === 0 || Object.hasOwn(frame, "cursor"))) {
            // Read each property exactly once so mutating getters cannot bypass validation.
            const stream = frame.stream;
            const sequence = frame.sequence;
            const cursor = (mask & 8) !== 0 ? frame.cursor : undefined;
            const data = frame.data;
            if (typeof stream !== "string" ||
                !stream ||
                !Number.isSafeInteger(sequence) ||
                sequence < 1 ||
                (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) ||
                data === undefined ||
                typeof data === "function" ||
                typeof data === "symbol") {
                throw new ChatProtocolError("Invalid stream frame");
            }
            const streamJson = JSON.stringify(stream);
            const prefix = cursor === undefined
                ? `{"stream":${streamJson},"sequence":${sequence}`
                : `{"stream":${streamJson},"sequence":${sequence},"cursor":${cursor}`;
            // Primitive data cannot define custom toJSON(key), so serialize directly without envelope allocation.
            if (data === null || typeof data !== "object") {
                let dataJson;
                try {
                    dataJson = JSON.stringify(data);
                }
                catch {
                    throw new ChatProtocolError("Invalid stream frame");
                }
                if (dataJson === undefined) {
                    throw new ChatProtocolError("Invalid stream frame");
                }
                return `${prefix},"data":${dataJson}}`;
            }
            // Object data may define toJSON(key) expecting key === "data".
            // Serialize a fresh validated envelope once and verify "data" was not omitted.
            const envelope = cursor === undefined
                ? { stream, sequence, data }
                : { stream, sequence, cursor, data };
            let json;
            try {
                json = JSON.stringify(envelope);
            }
            catch {
                throw new ChatProtocolError("Invalid stream frame");
            }
            if (json.length <= prefix.length + 1 || !json.startsWith(',"data":', prefix.length)) {
                throw new ChatProtocolError("Invalid stream frame");
            }
            return json;
        }
    }
    // Fallback for non-plain objects, custom frame.toJSON(), extra keys, or prototype properties:
    // serialize once and validate the exact serialized JSON.
    let json;
    try {
        json = JSON.stringify(frame);
    }
    catch {
        throw new ChatProtocolError("Invalid stream frame");
    }
    if (typeof json !== "string")
        throw new ChatProtocolError("Invalid stream frame");
    decodeFrameLine(json);
    return json;
}
export function encodeLineUtf8(json) {
    if (json.length <= ENCODE_SCRATCH_MAX_CHARS) {
        const { written } = UTF8_ENCODER.encodeInto(json, ENCODE_SCRATCH);
        ENCODE_SCRATCH[written] = 10;
        return ENCODE_SCRATCH.slice(0, written + 1);
    }
    return UTF8_ENCODER.encode(json + "\n");
}
export function encode(frame) {
    return encodeLineUtf8(serializeFrameLine(frame));
}
/** Encode multiple frames into a single contiguous standalone NDJSON wire buffer. */
export function encodeBatch(frames) {
    if (FAST_BUFFER !== undefined) {
        let buf;
        let pos = 0;
        for (const frame of frames) {
            const line = serializeFrameLine(frame);
            const maxBytes = line.length * 3 + 1;
            if (buf === undefined) {
                buf = FAST_BUFFER.alloc(Math.max(4096, maxBytes));
            }
            else if (pos + maxBytes > buf.byteLength) {
                let nextCap = buf.byteLength * 2;
                while (nextCap < pos + maxBytes)
                    nextCap *= 2;
                const next = FAST_BUFFER.alloc(nextCap);
                next.set(buf.subarray(0, pos));
                buf = next;
            }
            pos += buf.write(line, pos, "utf8");
            buf[pos++] = 10;
        }
        if (buf === undefined)
            return new Uint8Array(0);
        if (buf.byteOffset === 0 && pos === buf.byteLength) {
            return new Uint8Array(buf.buffer, 0, pos);
        }
        const exact = new Uint8Array(pos);
        exact.set(buf.subarray(0, pos));
        return exact;
    }
    let lines = [];
    let chars = 0;
    let chunks;
    const flush = () => {
        if (lines.length === 0)
            return;
        const encoded = UTF8_ENCODER.encode(lines.join("\n") + "\n");
        lines = [];
        chars = 0;
        if (chunks === undefined)
            chunks = [encoded];
        else
            chunks.push(encoded);
    };
    for (const frame of frames) {
        const line = serializeFrameLine(frame);
        lines.push(line);
        chars += line.length + 1;
        if (chars >= BATCH_CHAR_FLUSH_THRESHOLD)
            flush();
    }
    if (lines.length === 0 && chunks === undefined)
        return new Uint8Array(0);
    if (chunks === undefined) {
        return UTF8_ENCODER.encode(lines.join("\n") + "\n");
    }
    flush();
    if (chunks.length === 1)
        return chunks[0];
    let total = 0;
    for (let i = 0; i < chunks.length; i++)
        total += chunks[i].byteLength;
    const out = new Uint8Array(total);
    let offset = 0;
    for (let i = 0; i < chunks.length; i++) {
        out.set(chunks[i], offset);
        offset += chunks[i].byteLength;
    }
    return out;
}
