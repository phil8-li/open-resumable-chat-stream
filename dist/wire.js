import { ChatProtocolError } from "./decoder.js";
import { createSequenceState } from "./sequence.js";
const UTF8_ENCODER = new TextEncoder();
const ENCODE_SCRATCH = new Uint8Array(16384);
const ENCODE_SCRATCH_MAX_CHARS = Math.floor((ENCODE_SCRATCH.byteLength - 1) / 3);
const DIRECT_STRING_MAX_CHARS = 2048;
const MAX_CACHED_STREAM_CHARS = 256;
const BATCH_SLAB_SIZE = 65536;
const gBuffer = globalThis.Buffer;
const rawFastBuffer = gBuffer && typeof gBuffer.from === "function" && typeof gBuffer.byteLength === "function"
    ? gBuffer
    : undefined;
const rawScratchBuf = rawFastBuffer
    ? rawFastBuffer.from(ENCODE_SCRATCH.buffer, 0, ENCODE_SCRATCH.byteLength)
    : undefined;
const FAST_BUFFER = rawScratchBuf && typeof rawScratchBuf.write === "function" ? rawFastBuffer : undefined;
const ENCODE_SCRATCH_BUF = FAST_BUFFER ? rawScratchBuf : undefined;
const HAS_AB_TRANSFER = typeof ArrayBuffer.prototype.transfer === "function";
// Lowercase hex ASCII codes for \u00xx / \udxxx JSON escapes.
const HEX_ASCII = new Uint8Array(16);
for (let i = 0; i < 16; i++)
    HEX_ASCII[i] = i < 10 ? 48 + i : 87 + i;
const BYTES_STREAM_OPEN = UTF8_ENCODER.encode('{"stream":');
const BYTES_SEQ_KEY = UTF8_ENCODER.encode(',"sequence":');
// Tiny bounded 1-slot caches for repeated stream names (common in single-stream traffic).
let cachedStreamStrKey = "";
let cachedStreamPrefixStr = '{"stream":"","sequence":';
let cachedStreamBytesKey = "";
let cachedStreamPrefixBytes = UTF8_ENCODER.encode('{"stream":"","sequence":');
let cachedDecodeStream = "";
let cachedDecodePrefix = "";
let cachedDecodeFirstChar = -1;
let prevDecodeStream = "";
// SIMD boolean check (zero RegExpExecArray allocation) for characters requiring JSON escaping.
const HAS_JSON_ESCAPE_OR_CTRL_RE = /[\x00-\x1f"\\]/;
// Zero-allocation canonical fast path helper for decodeFrameLine:
// {"stream":"<plain>","sequence":<safeInt>[,"cursor":<safeInt>],"data":"<plain>"}
function tryDecodeCanonicalStringFrame(line, len) {
    // Minimum valid: {"stream":"a","sequence":1,"data":""} (len 37)
    let stream;
    let i;
    const prefix = cachedDecodePrefix;
    if (prefix.length > 0 &&
        line.charCodeAt(11) === cachedDecodeFirstChar &&
        line.startsWith(prefix)) {
        stream = cachedDecodeStream;
        i = prefix.length;
    }
    else {
        if (!line.startsWith('{"stream":"'))
            return undefined;
        const streamEnd = line.indexOf('","sequence":', 11);
        if (streamEnd <= 11)
            return undefined;
        stream = line.slice(11, streamEnd);
        if (HAS_JSON_ESCAPE_OR_CTRL_RE.test(stream))
            return undefined;
        if (stream.length <= MAX_CACHED_STREAM_CHARS) {
            if (stream === prevDecodeStream) {
                cachedDecodeStream = stream;
                cachedDecodeFirstChar = stream.charCodeAt(0);
                cachedDecodePrefix = `{"stream":"${stream}","sequence":`;
            }
            else {
                prevDecodeStream = stream;
            }
        }
        i = streamEnd + 13;
    }
    const seqStart = i;
    if (i >= len)
        return undefined;
    const firstSeq = line.charCodeAt(i);
    if (firstSeq < 49 || firstSeq > 57)
        return undefined; // must be '1'..'9'
    let sequence = firstSeq - 48;
    i++;
    while (i < len) {
        const c = line.charCodeAt(i);
        if (c >= 48 && c <= 57) {
            sequence = sequence * 10 + (c - 48);
            i++;
        }
        else
            break;
    }
    const seqDigits = i - seqStart;
    if (seqDigits > 16 || (seqDigits === 16 && !Number.isSafeInteger(sequence)))
        return undefined;
    let cursor;
    if (line.charCodeAt(i + 2) === 99 && line.startsWith(',"cursor":', i)) {
        i += 10;
        if (i >= len)
            return undefined;
        const curStart = i;
        const firstCur = line.charCodeAt(i);
        if (firstCur < 49 || firstCur > 57)
            return undefined;
        let curVal = firstCur - 48;
        i++;
        while (i < len) {
            const c = line.charCodeAt(i);
            if (c >= 48 && c <= 57) {
                curVal = curVal * 10 + (c - 48);
                i++;
            }
            else
                break;
        }
        const curDigits = i - curStart;
        if (curDigits > 16 || (curDigits === 16 && !Number.isSafeInteger(curVal)))
            return undefined;
        cursor = curVal;
    }
    if (!line.startsWith(',"data":"', i))
        return undefined;
    const dataStart = i + 9;
    const dataEnd = len - 2;
    if (dataStart > dataEnd)
        return undefined;
    const data = dataStart === dataEnd ? "" : line.slice(dataStart, dataEnd);
    if (data.length > 0 && HAS_JSON_ESCAPE_OR_CTRL_RE.test(data))
        return undefined;
    return cursor === undefined ? { stream, sequence, data } : { stream, sequence, cursor, data };
}
const EPOCH_CHAR = new Uint8Array(128);
for (let c = 48; c <= 57; c++)
    EPOCH_CHAR[c] = 1; // 0-9
for (let c = 65; c <= 90; c++)
    EPOCH_CHAR[c] = 1; // A-Z
for (let c = 97; c <= 122; c++)
    EPOCH_CHAR[c] = 1; // a-z
EPOCH_CHAR[45] = 1; // -
EPOCH_CHAR[46] = 1; // .
EPOCH_CHAR[58] = 1; // :
EPOCH_CHAR[95] = 1; // _
let cachedValidEpoch = "";
export function isEpoch(value) {
    if (typeof value !== "string")
        return false;
    const len = value.length;
    if (len === 0 || len > 64)
        return false;
    if (value === cachedValidEpoch)
        return true;
    for (let i = 0; i < len; i++) {
        const c = value.charCodeAt(i);
        if (c >= 128 || EPOCH_CHAR[c] === 0)
            return false;
    }
    cachedValidEpoch = len < 13 ? value : JSON.parse(`"${value}"`);
    return true;
}
export function isStreamEnd(value) {
    return value === "completed" || value === "failed" || value === "cancelled";
}
function hasPrototypeEnumerableKeys() {
    for (const _ in Object.prototype)
        return true;
    return false;
}
function countPositiveIntDigits(n) {
    if (n < 10)
        return 1;
    if (n < 100)
        return 2;
    if (n < 1000)
        return 3;
    if (n < 10000)
        return 4;
    if (n < 100000)
        return 5;
    if (n < 1000000)
        return 6;
    if (n < 10000000)
        return 7;
    if (n < 100000000)
        return 8;
    if (n < 1000000000)
        return 9;
    return String(n).length;
}
/**
 * Quote a JS string identically to ECMA-262 well-formed JSON.stringify(str),
 * taking a zero-allocation fast path when no character requires escaping.
 */
function quoteJsonString(str) {
    const len = str.length;
    for (let i = 0; i < len; i++) {
        const c = str.charCodeAt(i);
        if (c < 0x20 || c === 0x22 || c === 0x5c) {
            return JSON.stringify(str);
        }
        if (c >= 0xd800 && c <= 0xdfff) {
            if (c <= 0xdbff && i + 1 < len) {
                const c2 = str.charCodeAt(i + 1);
                if (c2 >= 0xdc00 && c2 <= 0xdfff) {
                    i++;
                    continue;
                }
            }
            return JSON.stringify(str);
        }
    }
    return `"${str}"`;
}
function getStreamPrefixStr(stream) {
    if (stream === cachedStreamStrKey && cachedStreamStrKey.length > 0) {
        return cachedStreamPrefixStr;
    }
    const prefix = `{"stream":${quoteJsonString(stream)},"sequence":`;
    if (stream.length <= MAX_CACHED_STREAM_CHARS) {
        cachedStreamStrKey = stream;
        cachedStreamPrefixStr = prefix;
    }
    return prefix;
}
function writeUintAscii(buf, pos, n) {
    if (n < 10) {
        buf[pos++] = 48 + n;
        return pos;
    }
    if (n < 100) {
        const q = (n / 10) | 0;
        buf[pos++] = 48 + q;
        buf[pos++] = 48 + (n - q * 10);
        return pos;
    }
    const start = pos;
    let v = n;
    if (v <= 0x7fffffff) {
        while (v > 0) {
            const q = (v / 10) | 0;
            buf[pos++] = 48 + (v - q * 10);
            v = q;
        }
    }
    else {
        while (v > 0) {
            const q = Math.floor(v / 10);
            buf[pos++] = 48 + (v - q * 10);
            v = q;
        }
    }
    let l = start;
    let r = pos - 1;
    while (l < r) {
        const t = buf[l];
        buf[l] = buf[r];
        buf[r] = t;
        l++;
        r--;
    }
    return pos;
}
function writeAsciiString(buf, pos, str) {
    for (let i = 0; i < str.length; i++) {
        buf[pos++] = str.charCodeAt(i);
    }
    return pos;
}
/**
 * Write a JSON-quoted string directly as UTF-8 bytes, byte-for-byte identical to
 * `new TextEncoder().encode(JSON.stringify(str))` (including control chars and lone surrogates).
 * Caller must ensure at least `str.length * 6 + 2` free bytes in `buf` starting at `pos`.
 */
function writeJsonStringUtf8(buf, pos, str) {
    buf[pos++] = 34; // '"'
    const len = str.length;
    for (let i = 0; i < len; i++) {
        const c = str.charCodeAt(i);
        if (c < 0x80) {
            if (c >= 0x20 && c !== 0x22 && c !== 0x5c) {
                buf[pos++] = c;
            }
            else if (c === 0x22 || c === 0x5c) {
                buf[pos++] = 92;
                buf[pos++] = c;
            }
            else if (c === 0x0a) {
                buf[pos++] = 92;
                buf[pos++] = 110;
            }
            else if (c === 0x0d) {
                buf[pos++] = 92;
                buf[pos++] = 114;
            }
            else if (c === 0x09) {
                buf[pos++] = 92;
                buf[pos++] = 116;
            }
            else if (c === 0x08) {
                buf[pos++] = 92;
                buf[pos++] = 98;
            }
            else if (c === 0x0c) {
                buf[pos++] = 92;
                buf[pos++] = 102;
            }
            else {
                buf[pos++] = 92;
                buf[pos++] = 117;
                buf[pos++] = 48;
                buf[pos++] = 48;
                buf[pos++] = HEX_ASCII[c >> 4];
                buf[pos++] = HEX_ASCII[c & 15];
            }
        }
        else if (c < 0x800) {
            buf[pos++] = 0xc0 | (c >> 6);
            buf[pos++] = 0x80 | (c & 0x3f);
        }
        else if (c < 0xd800 || c > 0xdfff) {
            buf[pos++] = 0xe0 | (c >> 12);
            buf[pos++] = 0x80 | ((c >> 6) & 0x3f);
            buf[pos++] = 0x80 | (c & 0x3f);
        }
        else if (c <= 0xdbff && i + 1 < len) {
            const c2 = str.charCodeAt(i + 1);
            if (c2 >= 0xdc00 && c2 <= 0xdfff) {
                i++;
                const cp = 0x10000 + ((c - 0xd800) << 10) + (c2 - 0xdc00);
                buf[pos++] = 0xf0 | (cp >> 18);
                buf[pos++] = 0x80 | ((cp >> 12) & 0x3f);
                buf[pos++] = 0x80 | ((cp >> 6) & 0x3f);
                buf[pos++] = 0x80 | (cp & 0x3f);
            }
            else {
                buf[pos++] = 92;
                buf[pos++] = 117;
                buf[pos++] = HEX_ASCII[(c >> 12) & 15];
                buf[pos++] = HEX_ASCII[(c >> 8) & 15];
                buf[pos++] = HEX_ASCII[(c >> 4) & 15];
                buf[pos++] = HEX_ASCII[c & 15];
            }
        }
        else {
            buf[pos++] = 92;
            buf[pos++] = 117;
            buf[pos++] = HEX_ASCII[(c >> 12) & 15];
            buf[pos++] = HEX_ASCII[(c >> 8) & 15];
            buf[pos++] = HEX_ASCII[(c >> 4) & 15];
            buf[pos++] = HEX_ASCII[c & 15];
        }
    }
    buf[pos++] = 34; // '"'
    return pos;
}
function getStreamPrefixBytes(stream) {
    if (stream === cachedStreamBytesKey && cachedStreamBytesKey.length > 0) {
        return cachedStreamPrefixBytes;
    }
    const tmp = new Uint8Array(BYTES_STREAM_OPEN.byteLength + stream.length * 6 + 2 + BYTES_SEQ_KEY.byteLength);
    let p = 0;
    tmp.set(BYTES_STREAM_OPEN, 0);
    p += BYTES_STREAM_OPEN.byteLength;
    p = writeJsonStringUtf8(tmp, p, stream);
    tmp.set(BYTES_SEQ_KEY, p);
    p += BYTES_SEQ_KEY.byteLength;
    const exact = tmp.slice(0, p);
    if (stream.length <= MAX_CACHED_STREAM_CHARS) {
        cachedStreamBytesKey = stream;
        cachedStreamPrefixBytes = exact;
    }
    return exact;
}
function writePrimitiveFrameInto(buf, pos, prefixBytes, sequence, cursor, data, epoch, end) {
    buf.set(prefixBytes, pos);
    pos += prefixBytes.byteLength;
    pos = writeUintAscii(buf, pos, sequence);
    if (cursor !== undefined) {
        // ,"cursor":
        buf[pos++] = 44;
        buf[pos++] = 34;
        buf[pos++] = 99;
        buf[pos++] = 117;
        buf[pos++] = 114;
        buf[pos++] = 115;
        buf[pos++] = 111;
        buf[pos++] = 114;
        buf[pos++] = 34;
        buf[pos++] = 58;
        pos = writeUintAscii(buf, pos, cursor);
    }
    if (epoch !== undefined) {
        // ,"epoch":"
        buf[pos++] = 44;
        buf[pos++] = 34;
        buf[pos++] = 101;
        buf[pos++] = 112;
        buf[pos++] = 111;
        buf[pos++] = 99;
        buf[pos++] = 104;
        buf[pos++] = 34;
        buf[pos++] = 58;
        buf[pos++] = 34;
        pos = writeAsciiString(buf, pos, epoch);
        buf[pos++] = 34;
    }
    if (end !== undefined) {
        // ,"end":"
        buf[pos++] = 44;
        buf[pos++] = 34;
        buf[pos++] = 101;
        buf[pos++] = 110;
        buf[pos++] = 100;
        buf[pos++] = 34;
        buf[pos++] = 58;
        buf[pos++] = 34;
        pos = writeAsciiString(buf, pos, end);
        buf[pos++] = 34;
    }
    // ,"data":
    buf[pos++] = 44;
    buf[pos++] = 34;
    buf[pos++] = 100;
    buf[pos++] = 97;
    buf[pos++] = 116;
    buf[pos++] = 97;
    buf[pos++] = 34;
    buf[pos++] = 58;
    if (typeof data === "string") {
        pos = writeJsonStringUtf8(buf, pos, data);
    }
    else if (typeof data === "number") {
        if (!Number.isFinite(data)) {
            buf[pos++] = 110;
            buf[pos++] = 117;
            buf[pos++] = 108;
            buf[pos++] = 108;
        }
        else if (data === 0) {
            buf[pos++] = 48;
        }
        else if (Number.isSafeInteger(data)) {
            if (data < 0) {
                buf[pos++] = 45;
                pos = writeUintAscii(buf, pos, -data);
            }
            else {
                pos = writeUintAscii(buf, pos, data);
            }
        }
        else {
            pos = writeAsciiString(buf, pos, String(data));
        }
    }
    else if (data === true) {
        buf[pos++] = 116;
        buf[pos++] = 114;
        buf[pos++] = 117;
        buf[pos++] = 101;
    }
    else if (data === false) {
        buf[pos++] = 102;
        buf[pos++] = 97;
        buf[pos++] = 108;
        buf[pos++] = 115;
        buf[pos++] = 101;
    }
    else {
        // null
        buf[pos++] = 110;
        buf[pos++] = 117;
        buf[pos++] = 108;
        buf[pos++] = 108;
    }
    buf[pos++] = 125; // '}'
    buf[pos++] = 10; // '\n'
    return pos;
}
/**
 * Inspect whether `frame` is a plain object with only own enumerable keys from
 * `{ stream, sequence, data, cursor?, epoch?, end? }`. Returns a bitmask with bits
 * 1=stream, 2=sequence, 4=data, 8=cursor, 16=epoch, 32=end, or 0 when fallback to
 * JSON.stringify is required. Never invokes getters.
 */
function inspectPlainFrameShape(frame) {
    const proto = Object.getPrototypeOf(frame);
    if ((proto !== Object.prototype && proto !== null) ||
        typeof frame.toJSON === "function") {
        return 0;
    }
    const checkOwn = proto === Object.prototype && hasPrototypeEnumerableKeys();
    let mask = 0;
    for (const k in frame) {
        if (k === "stream")
            mask |= 1;
        else if (k === "sequence")
            mask |= 2;
        else if (k === "data")
            mask |= 4;
        else if (k === "cursor")
            mask |= 8;
        else if (k === "epoch")
            mask |= 16;
        else if (k === "end")
            mask |= 32;
        else
            return 0;
    }
    if ((mask & 7) !== 7)
        return 0;
    if (checkOwn) {
        if (!Object.hasOwn(frame, "stream") ||
            !Object.hasOwn(frame, "sequence") ||
            !Object.hasOwn(frame, "data") ||
            ((mask & 8) !== 0 && !Object.hasOwn(frame, "cursor")) ||
            ((mask & 16) !== 0 && !Object.hasOwn(frame, "epoch")) ||
            ((mask & 32) !== 0 && !Object.hasOwn(frame, "end"))) {
            return 0;
        }
    }
    return mask;
}
function serializePrimitiveFields(stream, sequence, cursor, data, epoch, end) {
    const streamPrefix = getStreamPrefixStr(stream);
    const dataJson = typeof data === "string"
        ? quoteJsonString(data)
        : typeof data === "number"
            ? Number.isFinite(data)
                ? data === 0
                    ? "0"
                    : String(data)
                : "null"
            : data === true
                ? "true"
                : data === false
                    ? "false"
                    : "null";
    if (epoch === undefined && end === undefined) {
        return cursor === undefined
            ? `${streamPrefix}${sequence},"data":${dataJson}}`
            : `${streamPrefix}${sequence},"cursor":${cursor},"data":${dataJson}}`;
    }
    const curPart = cursor === undefined ? "" : `,"cursor":${cursor}`;
    const epPart = epoch === undefined ? "" : `,"epoch":"${epoch}"`;
    const endPart = end === undefined ? "" : `,"end":"${end}"`;
    return `${streamPrefix}${sequence}${curPart}${epPart}${endPart},"data":${dataJson}}`;
}
function serializeObjectDataEnvelope(stream, sequence, cursor, data, epoch, end) {
    const prefixLen = getStreamPrefixStr(stream).length +
        countPositiveIntDigits(sequence) +
        (cursor !== undefined ? 10 + countPositiveIntDigits(cursor) : 0) +
        (epoch !== undefined ? 11 + epoch.length : 0) +
        (end !== undefined ? 9 + end.length : 0);
    let envelope;
    if (epoch === undefined && end === undefined) {
        envelope = cursor === undefined ? { stream, sequence, data } : { stream, sequence, cursor, data };
    }
    else {
        const obj = { stream, sequence };
        if (cursor !== undefined)
            obj.cursor = cursor;
        if (epoch !== undefined)
            obj.epoch = epoch;
        if (end !== undefined)
            obj.end = end;
        obj.data = data;
        envelope = obj;
    }
    let json;
    try {
        json = JSON.stringify(envelope);
    }
    catch {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    if (json.length <= prefixLen + 1 || !json.startsWith(',"data":', prefixLen)) {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    return json;
}
/**
 * Internal fast path for pre-validated plain frames with object payloads
 * (used by `createReplayBuffer` to skip shape inspection while preserving `data.toJSON('data')`).
 */
export function serializeValidatedObjectFrame(stream, sequence, cursor, data, epoch, end) {
    return serializeObjectDataEnvelope(stream, sequence, cursor, data, epoch, end);
}
function serializeFallbackFrame(frame) {
    let json;
    try {
        json = JSON.stringify(frame);
    }
    catch {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    if (typeof json !== "string")
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    const decoded = decodeFrameLine(json);
    if ((decoded.epoch !== undefined && !isEpoch(decoded.epoch)) ||
        (decoded.end !== undefined && !isStreamEnd(decoded.end))) {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    return json;
}
export function decodeFrameLine(line) {
    const len = line.length;
    // Fast path for canonical wire frames with unescaped string payloads.
    // Checking charCodeAt(len - 2) === 34 ('"') skips object/array/numeric frames in O(1).
    if (len >= 37 &&
        line.charCodeAt(len - 1) === 125 &&
        line.charCodeAt(len - 2) === 34 &&
        line.charCodeAt(0) === 123) {
        const fast = tryDecodeCanonicalStringFrame(line, len);
        if (fast !== undefined)
            return fast;
    }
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
/**
 * Decode any line of the wire. A line with `data` follows `decodeFrameLine` exactly; an `epoch` or
 * `end` of another shape is an unknown field and is ignored, as it always was.
 */
export function decodeWireLine(line) {
    try {
        const { stream, sequence, cursor, epoch, end, data } = decodeFrameLine(line);
        return {
            stream, sequence, data,
            ...(cursor !== undefined && { cursor }),
            ...(isEpoch(epoch) && { epoch }),
            ...(isStreamEnd(end) && { end }),
        };
    }
    catch (error) {
        if (!(error instanceof ChatProtocolError) || error.code !== "INVALID_FRAME")
            throw error;
        const value = JSON.parse(line);
        if (value && typeof value.stream === "string" && value.stream && !Object.hasOwn(value, "data")) {
            const { stream, sequence, cursor, epoch, end, part, parts, text, notice, reason, requested, earliest, latest } = value;
            const position = (n, min) => Number.isSafeInteger(n) && n >= min;
            if (position(sequence, 1) && position(part, 1) && position(parts, 2) && part <= parts && typeof text === "string" &&
                (part === parts || (cursor === undefined && end === undefined)) && (cursor === undefined || position(cursor, 1))) {
                return {
                    stream, sequence, data: text, part, parts,
                    ...(cursor !== undefined && { cursor }),
                    ...(isEpoch(epoch) && { epoch }),
                    ...(isStreamEnd(end) && { end }),
                };
            }
            if ((notice === "expired" || notice === "refused") && [requested, earliest, latest].every(n => position(n, 0))) {
                return {
                    stream, sequence: 0, data: undefined,
                    notice: {
                        kind: notice, requested, earliest, latest,
                        ...((reason === "evicted" || reason === "ahead" || reason === "epoch") && { reason }),
                        ...(isEpoch(epoch) && { epoch }),
                    },
                };
            }
        }
        throw error;
    }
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
        initial.afterSequence < 0 ||
        (initial.epoch !== undefined && !isEpoch(initial.epoch))) {
        throw new ChatProtocolError("Invalid cursor", "INVALID_CURSOR");
    }
    const { stream, afterSequence, cursor, epoch } = initial;
    createSequenceState({ lastSequence: afterSequence, lastCursor: cursor });
    return {
        stream, afterSequence,
        ...(cursor !== undefined && { cursor }),
        ...(epoch !== undefined && { epoch }),
    };
}
export function serializeFrameLine(frame) {
    if (!frame || typeof frame !== "object" || Array.isArray(frame)) {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    const shape = inspectPlainFrameShape(frame);
    if (shape !== 0) {
        // Read each property exactly once so mutating getters cannot bypass validation.
        const stream = frame.stream;
        const sequence = frame.sequence;
        const cursor = (shape & 8) !== 0 ? frame.cursor : undefined;
        const epoch = (shape & 16) !== 0 ? frame.epoch : undefined;
        const end = (shape & 32) !== 0 ? frame.end : undefined;
        const data = frame.data;
        if (typeof stream !== "string" ||
            !stream ||
            !Number.isSafeInteger(sequence) ||
            sequence < 1 ||
            (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) ||
            (epoch !== undefined && !isEpoch(epoch)) ||
            (end !== undefined && !isStreamEnd(end)) ||
            data === undefined ||
            typeof data === "function" ||
            typeof data === "symbol" ||
            typeof data === "bigint") {
            throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
        }
        if (data === null || typeof data !== "object") {
            return serializePrimitiveFields(stream, sequence, cursor, data, epoch, end);
        }
        // Object data may define toJSON(key) expecting key === "data".
        return serializeObjectDataEnvelope(stream, sequence, cursor, data, epoch, end);
    }
    return serializeFallbackFrame(frame);
}
export function encodeLineUtf8(json) {
    if (json.length <= ENCODE_SCRATCH_MAX_CHARS) {
        let written;
        if (ENCODE_SCRATCH_BUF !== undefined) {
            written = ENCODE_SCRATCH_BUF.write(json, 0, "utf8");
        }
        else {
            written = UTF8_ENCODER.encodeInto(json, ENCODE_SCRATCH).written;
        }
        ENCODE_SCRATCH[written] = 10;
        return ENCODE_SCRATCH.slice(0, written + 1);
    }
    if (FAST_BUFFER !== undefined) {
        const byteLen = FAST_BUFFER.byteLength(json, "utf8");
        const out = new Uint8Array(byteLen + 1);
        FAST_BUFFER.from(out.buffer, 0, byteLen).write(json, 0, "utf8");
        out[byteLen] = 10;
        return out;
    }
    return UTF8_ENCODER.encode(json + "\n");
}
/**
 * Internal fast path for pre-validated plain frames with JSON primitive payloads
 * (used by `createReplayBuffer` to avoid temporary frame objects and shape inspection).
 */
export function encodeValidatedPrimitiveFrame(stream, sequence, cursor, data, epoch, end) {
    if (stream.length <= DIRECT_STRING_MAX_CHARS &&
        (typeof data !== "string" || data.length <= DIRECT_STRING_MAX_CHARS)) {
        const prefixBytes = getStreamPrefixBytes(stream);
        const extra = (epoch !== undefined ? 11 + epoch.length : 0) + (end !== undefined ? 9 + end.length : 0);
        const worst = prefixBytes.byteLength + 64 + extra + (typeof data === "string" ? data.length * 6 : 32);
        if (worst <= ENCODE_SCRATCH.byteLength) {
            const pos = writePrimitiveFrameInto(ENCODE_SCRATCH, 0, prefixBytes, sequence, cursor, data, epoch, end);
            return ENCODE_SCRATCH.slice(0, pos);
        }
    }
    return encodeLineUtf8(serializePrimitiveFields(stream, sequence, cursor, data, epoch, end));
}
export function encode(frame) {
    if (!frame || typeof frame !== "object" || Array.isArray(frame)) {
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    const shape = inspectPlainFrameShape(frame);
    if (shape !== 0) {
        // Read each property exactly once so mutating getters cannot bypass validation.
        const stream = frame.stream;
        const sequence = frame.sequence;
        const cursor = (shape & 8) !== 0 ? frame.cursor : undefined;
        const epoch = (shape & 16) !== 0 ? frame.epoch : undefined;
        const end = (shape & 32) !== 0 ? frame.end : undefined;
        const data = frame.data;
        if (typeof stream !== "string" ||
            !stream ||
            !Number.isSafeInteger(sequence) ||
            sequence < 1 ||
            (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) ||
            (epoch !== undefined && !isEpoch(epoch)) ||
            (end !== undefined && !isStreamEnd(end)) ||
            data === undefined ||
            typeof data === "function" ||
            typeof data === "symbol" ||
            typeof data === "bigint") {
            throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
        }
        if (data === null || typeof data !== "object") {
            return encodeValidatedPrimitiveFrame(stream, sequence, cursor, data, epoch, end);
        }
        return encodeLineUtf8(serializeObjectDataEnvelope(stream, sequence, cursor, data, epoch, end));
    }
    return encodeLineUtf8(serializeFallbackFrame(frame));
}
/** Encode multiple frames into a single contiguous standalone NDJSON wire buffer. */
export function encodeBatch(frames) {
    const isArr = Array.isArray(frames);
    if (isArr && frames.length === 0)
        return new Uint8Array(0);
    let cap = HAS_AB_TRANSFER
        ? isArr
            ? Math.max(4096, Math.min(frames.length * 96, 262144))
            : 4096
        : BATCH_SLAB_SIZE;
    let ab = new ArrayBuffer(cap);
    let buf = new Uint8Array(ab);
    let bufView = FAST_BUFFER ? FAST_BUFFER.from(ab, 0, cap) : undefined;
    let pos = 0;
    let slabs;
    let slabTotal = 0;
    const ensureCapacity = (extra) => {
        if (pos + extra <= cap)
            return;
        if (HAS_AB_TRANSFER) {
            let nextCap = cap * 2;
            while (nextCap < pos + extra)
                nextCap *= 2;
            ab = ab.transfer(nextCap);
            buf = new Uint8Array(ab);
            bufView = FAST_BUFFER ? FAST_BUFFER.from(ab, 0, nextCap) : undefined;
            cap = nextCap;
        }
        else {
            if (pos > 0) {
                const used = buf.subarray(0, pos);
                if (slabs === undefined)
                    slabs = [used];
                else
                    slabs.push(used);
                slabTotal += pos;
            }
            cap = Math.max(BATCH_SLAB_SIZE, extra);
            ab = new ArrayBuffer(cap);
            buf = new Uint8Array(ab);
            bufView = FAST_BUFFER ? FAST_BUFFER.from(ab, 0, cap) : undefined;
            pos = 0;
        }
    };
    const writeJsonLine = (json) => {
        const worst = json.length * 3 + 1;
        ensureCapacity(worst);
        if (bufView !== undefined) {
            pos += bufView.write(json, pos, "utf8");
        }
        else {
            pos += UTF8_ENCODER.encodeInto(json, buf.subarray(pos)).written;
        }
        buf[pos++] = 10;
    };
    const appendFrame = (frame) => {
        if (!frame || typeof frame !== "object" || Array.isArray(frame)) {
            throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
        }
        const shape = inspectPlainFrameShape(frame);
        if (shape !== 0) {
            const stream = frame.stream;
            const sequence = frame.sequence;
            const cursor = (shape & 8) !== 0 ? frame.cursor : undefined;
            const epoch = (shape & 16) !== 0 ? frame.epoch : undefined;
            const end = (shape & 32) !== 0 ? frame.end : undefined;
            const data = frame.data;
            if (typeof stream !== "string" ||
                !stream ||
                !Number.isSafeInteger(sequence) ||
                sequence < 1 ||
                (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) ||
                (epoch !== undefined && !isEpoch(epoch)) ||
                (end !== undefined && !isStreamEnd(end)) ||
                data === undefined ||
                typeof data === "function" ||
                typeof data === "symbol" ||
                typeof data === "bigint") {
                throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
            }
            if (data === null || typeof data !== "object") {
                if (stream.length <= DIRECT_STRING_MAX_CHARS &&
                    (typeof data !== "string" || data.length <= DIRECT_STRING_MAX_CHARS)) {
                    const prefixBytes = getStreamPrefixBytes(stream);
                    const extra = (epoch !== undefined ? 11 + epoch.length : 0) +
                        (end !== undefined ? 9 + end.length : 0);
                    const worst = prefixBytes.byteLength + 64 + extra + (typeof data === "string" ? data.length * 6 : 32);
                    ensureCapacity(worst);
                    pos = writePrimitiveFrameInto(buf, pos, prefixBytes, sequence, cursor, data, epoch, end);
                    return;
                }
                writeJsonLine(serializePrimitiveFields(stream, sequence, cursor, data, epoch, end));
                return;
            }
            writeJsonLine(serializeObjectDataEnvelope(stream, sequence, cursor, data, epoch, end));
            return;
        }
        writeJsonLine(serializeFallbackFrame(frame));
    };
    if (isArr) {
        for (let i = 0; i < frames.length; i++)
            appendFrame(frames[i]);
    }
    else {
        for (const frame of frames)
            appendFrame(frame);
    }
    if (HAS_AB_TRANSFER) {
        if (pos === 0)
            return new Uint8Array(0);
        return new Uint8Array(ab.transfer(pos));
    }
    if (slabs === undefined) {
        return pos === 0 ? new Uint8Array(0) : buf.slice(0, pos);
    }
    slabTotal += pos;
    const out = new Uint8Array(slabTotal);
    let off = 0;
    for (let i = 0; i < slabs.length; i++) {
        out.set(slabs[i], off);
        off += slabs[i].byteLength;
    }
    if (pos > 0)
        out.set(buf.subarray(0, pos), off);
    return out;
}
