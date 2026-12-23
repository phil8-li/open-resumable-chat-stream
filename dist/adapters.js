import { CHAT_STREAM_MAX_FRAME_BYTES, ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
import { ReplayWindowExpiredError, StreamInterruptedError, } from "./sequence.js";
import { decodeWireLine, encode, isBlankLine, isEpoch, } from "./wire.js";
const UTF8_ENCODER = new TextEncoder();
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const NOTICE_BODY_LIMIT_BYTES = 4096;
const INITIAL_SSE_LINE_BUFFER = 512;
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
function isNonNegSafeInt(value) {
    return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}
function parseRetryAfterMs(header) {
    if (!header)
        return undefined;
    const trimmed = header.trim();
    if (trimmed.length === 0)
        return undefined;
    if (/^\d+$/.test(trimmed)) {
        const seconds = Number(trimmed);
        return Number.isFinite(seconds) ? seconds * 1000 : undefined;
    }
    const timestamp = Date.parse(trimmed);
    if (Number.isNaN(timestamp))
        return undefined;
    return Math.max(0, timestamp - Date.now());
}
async function cancelBody(response) {
    try {
        await response.body?.cancel();
    }
    catch {
        // Ignore body cancellation failures on refused responses.
    }
}
async function readBodyPrefix(response, limit) {
    const body = response.body;
    if (!body)
        return undefined;
    const reader = body.getReader();
    const chunks = [];
    let total = 0;
    let finished = false;
    try {
        while (total < limit) {
            const { done, value } = await reader.read();
            if (done) {
                finished = true;
                break;
            }
            if (!value || value.byteLength === 0)
                continue;
            const remaining = limit - total;
            if (value.byteLength > remaining) {
                chunks.push(value.subarray(0, remaining));
                total += remaining;
                break;
            }
            chunks.push(value);
            total += value.byteLength;
        }
    }
    catch {
        return undefined;
    }
    finally {
        if (!finished) {
            await reader.cancel().catch(() => { });
        }
        reader.releaseLock();
    }
    if (total === 0)
        return undefined;
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
        merged.set(chunk, offset);
        offset += chunk.byteLength;
    }
    try {
        return UTF8_DECODER.decode(merged);
    }
    catch {
        return undefined;
    }
}
async function* emptySource() { }
function createAbortError(signal) {
    if (signal?.reason !== undefined)
        return signal.reason;
    if (typeof DOMException === "function") {
        return new DOMException("The operation was aborted.", "AbortError");
    }
    const err = new Error("The operation was aborted.");
    err.name = "AbortError";
    return err;
}
function combineSignals(a, b) {
    if (!a)
        return { signal: b, cleanup: () => { } };
    if (!b)
        return { signal: a, cleanup: () => { } };
    if (a === b)
        return { signal: a, cleanup: () => { } };
    const anyFn = AbortSignal.any;
    if (typeof anyFn === "function") {
        return { signal: anyFn([a, b]), cleanup: () => { } };
    }
    const controller = new AbortController();
    const abortA = () => controller.abort(a.reason);
    const abortB = () => controller.abort(b.reason);
    if (a.aborted) {
        controller.abort(a.reason);
        return { signal: controller.signal, cleanup: () => { } };
    }
    if (b.aborted) {
        controller.abort(b.reason);
        return { signal: controller.signal, cleanup: () => { } };
    }
    a.addEventListener("abort", abortA, { once: true });
    b.addEventListener("abort", abortB, { once: true });
    return {
        signal: controller.signal,
        cleanup: () => {
            a.removeEventListener("abort", abortA);
            b.removeEventListener("abort", abortB);
        },
    };
}
/**
 * Create a `connect` function for `readResumableFrames` backed by `fetch`.
 * Classifies HTTP status codes and Content-Type so transient outages retry,
 * expired replay windows trigger resync, and bad requests fail immediately.
 */
export function fetchFrames(options) {
    if (!options || typeof options.request !== "function") {
        throw new ChatProtocolError("fetchFrames requires a request function.", "INVALID_OPTIONS");
    }
    const fetchFn = options.fetch ?? globalThis.fetch;
    if (typeof fetchFn !== "function") {
        throw new ChatProtocolError("fetchFrames requires a fetch implementation.", "INVALID_OPTIONS");
    }
    if (options.maxBytes !== undefined &&
        (!Number.isSafeInteger(options.maxBytes) || options.maxBytes < 1)) {
        throw new ChatProtocolError("The chat frame limit is invalid.", "INVALID_OPTIONS");
    }
    return async (cursor, signal) => {
        const req = await options.request(cursor, signal);
        const { signal: mergedSignal, cleanup } = combineSignals(req.init?.signal, signal);
        const init = mergedSignal !== undefined ? { ...req.init, signal: mergedSignal } : req.init;
        let response;
        try {
            response = await fetchFn(req.url, init);
        }
        finally {
            cleanup();
        }
        const status = response.status;
        if (status === 204) {
            await cancelBody(response);
            return emptySource();
        }
        if (status >= 200 && status < 300) {
            const contentType = response.headers.get("content-type") ?? "";
            const mediaType = contentType.split(";")[0].trim().toLowerCase();
            if (mediaType === "text/html") {
                const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
                await cancelBody(response);
                throw new StreamInterruptedError(`HTTP ${status} returned text/html.`, "HTTP_STATUS", retryAfterMs);
            }
            if (response.body === null) {
                return emptySource();
            }
            const bytes = fromReadableStream(response.body);
            if (mediaType === "text/event-stream") {
                return fromSse(bytes, options.maxBytes !== undefined ? { maxBytes: options.maxBytes } : undefined);
            }
            return bytes;
        }
        if (status === 409 || status === 410) {
            const prefix = await readBodyPrefix(response, NOTICE_BODY_LIMIT_BYTES);
            let requested = cursor.afterSequence;
            let earliest = 0;
            let latest = 0;
            let reason;
            let epoch;
            if (prefix !== undefined) {
                try {
                    const parsed = JSON.parse(prefix);
                    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
                        if (isNonNegSafeInt(parsed.requested))
                            requested = parsed.requested;
                        else if (isNonNegSafeInt(parsed.requestedAfterSequence)) {
                            requested = parsed.requestedAfterSequence;
                        }
                        if (isNonNegSafeInt(parsed.earliest))
                            earliest = parsed.earliest;
                        else if (isNonNegSafeInt(parsed.earliestSequence))
                            earliest = parsed.earliestSequence;
                        if (isNonNegSafeInt(parsed.latest))
                            latest = parsed.latest;
                        else if (isNonNegSafeInt(parsed.latestSequence))
                            latest = parsed.latestSequence;
                        if (parsed.reason === "evicted" ||
                            parsed.reason === "ahead" ||
                            parsed.reason === "epoch") {
                            reason = parsed.reason;
                        }
                        if (isEpoch(parsed.epoch))
                            epoch = parsed.epoch;
                    }
                }
                catch {
                    // Ignore unparseable notice body; fall back to cursor and zeros.
                }
            }
            throw new ReplayWindowExpiredError({
                stream: cursor.stream,
                requestedAfterSequence: requested,
                earliestSequence: earliest,
                latestSequence: latest,
                message: `HTTP ${status}: replay window expired.`,
                ...(reason !== undefined && { reason }),
                ...(epoch !== undefined && { epoch }),
            });
        }
        if (status === 408 || status === 425 || status === 429 || (status >= 500 && status < 600)) {
            const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
            await cancelBody(response);
            throw new StreamInterruptedError(`HTTP ${status} response.`, "HTTP_STATUS", retryAfterMs);
        }
        await cancelBody(response);
        throw new ChatProtocolError(`HTTP ${status} request rejected.`, "REQUEST_REJECTED");
    };
}
/**
 * Adapt a Web `ReadableStream<Uint8Array>` using an explicit reader loop.
 * Works in engines that do not implement `Symbol.asyncIterator` on `ReadableStream`.
 */
export async function* fromReadableStream(stream) {
    const reader = stream.getReader();
    let finished = false;
    try {
        while (true) {
            const { done, value } = await reader.read();
            if (done) {
                finished = true;
                return;
            }
            if (value !== undefined)
                yield value;
        }
    }
    finally {
        if (!finished) {
            await reader.cancel().catch(() => { });
        }
        reader.releaseLock();
    }
}
function ensureTrailingLf(bytes, copy) {
    const len = bytes.byteLength;
    if (len > 0 && bytes[len - 1] === 10) {
        return copy ? bytes.slice() : bytes;
    }
    const out = new Uint8Array(len + 1);
    if (len > 0)
        out.set(bytes);
    out[len] = 10;
    return out;
}
function isBlobLike(value) {
    if (typeof Blob !== "undefined" && value instanceof Blob)
        return true;
    return (value !== null &&
        typeof value === "object" &&
        typeof value.size === "number" &&
        typeof value.arrayBuffer === "function");
}
/**
 * Adapt a push-based message source (`WebSocket`, `MessagePort`, `Worker`, or custom event target)
 * into a bounded `AsyncIterable<Uint8Array>`. Adds a trailing LF when a message lacks one.
 */
export function fromMessages(port, options = {}) {
    if (!port ||
        typeof port.addEventListener !== "function" ||
        typeof port.removeEventListener !== "function") {
        throw new ChatProtocolError("fromMessages requires an object with addEventListener and removeEventListener.", "INVALID_OPTIONS");
    }
    const maxBufferedBytes = options.maxBufferedBytes ?? CHAT_STREAM_MAX_FRAME_BYTES;
    if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 1) {
        throw new ChatProtocolError("The message buffer limit is invalid.", "INVALID_OPTIONS");
    }
    const signal = options.signal;
    const queue = [];
    let queueHead = 0;
    let bufferedBytes = 0;
    let closed = false;
    let failure = undefined;
    let immediateFailure = false;
    let detached = false;
    let waiter;
    const wake = () => {
        const fn = waiter;
        if (fn !== undefined) {
            waiter = undefined;
            fn();
        }
    };
    const closePort = () => {
        if (typeof port.close === "function") {
            try {
                port.close();
            }
            catch {
                // Ignore close errors on already-closed ports or sockets.
            }
        }
    };
    const clearQueue = () => {
        queue.length = 0;
        queueHead = 0;
        bufferedBytes = 0;
    };
    const detachListeners = () => {
        if (detached)
            return;
        detached = true;
        port.removeEventListener("message", onMessage);
        port.removeEventListener("close", onClose);
        port.removeEventListener("error", onError);
        signal?.removeEventListener("abort", onAbort);
    };
    const failImmediate = (err) => {
        if (failure !== undefined)
            return;
        failure = err;
        immediateFailure = true;
        clearQueue();
        detachListeners();
        closePort();
        wake();
    };
    const onMessage = (event) => {
        if (closed || failure !== undefined)
            return;
        const data = event?.data;
        if (typeof data === "string") {
            const text = data.endsWith("\n") ? data : `${data}\n`;
            const bytes = UTF8_ENCODER.encode(text);
            if (bytes.byteLength > maxBufferedBytes - bufferedBytes) {
                failImmediate(new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"));
                return;
            }
            bufferedBytes += bytes.byteLength;
            queue.push({ kind: "bytes", bytes, charged: bytes.byteLength });
            wake();
            return;
        }
        if (data instanceof ArrayBuffer || Object.prototype.toString.call(data) === "[object ArrayBuffer]") {
            const view = new Uint8Array(data);
            const bytes = ensureTrailingLf(view, true);
            if (bytes.byteLength > maxBufferedBytes - bufferedBytes) {
                failImmediate(new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"));
                return;
            }
            bufferedBytes += bytes.byteLength;
            queue.push({ kind: "bytes", bytes, charged: bytes.byteLength });
            wake();
            return;
        }
        if (ArrayBuffer.isView(data)) {
            const view = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
            const bytes = ensureTrailingLf(view, true);
            if (bytes.byteLength > maxBufferedBytes - bufferedBytes) {
                failImmediate(new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"));
                return;
            }
            bufferedBytes += bytes.byteLength;
            queue.push({ kind: "bytes", bytes, charged: bytes.byteLength });
            wake();
            return;
        }
        if (isBlobLike(data)) {
            const charged = data.size + 1;
            if (charged > maxBufferedBytes - bufferedBytes) {
                failImmediate(new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"));
                return;
            }
            bufferedBytes += charged;
            const promise = data.arrayBuffer().then((ab) => ensureTrailingLf(new Uint8Array(ab), false));
            // Suppress unhandled rejections if consumer aborts or overflows before awaiting this item.
            promise.catch(() => { });
            queue.push({ kind: "blob", promise, charged });
            wake();
            return;
        }
        failImmediate(new ChatProtocolError(`Expected message data to be string, ArrayBuffer, view, or Blob but got ${describeValueType(data)}.`, "INVALID_CHUNK"));
    };
    const onClose = () => {
        closed = true;
        detachListeners();
        wake();
    };
    const onError = () => {
        if (failure === undefined) {
            failure = new StreamInterruptedError("Message source emitted an error.", "STREAM_INCOMPLETE");
        }
        detachListeners();
        closePort();
        wake();
    };
    const onAbort = () => {
        failImmediate(createAbortError(signal));
    };
    if (signal?.aborted) {
        failure = createAbortError(signal);
        immediateFailure = true;
        detached = true;
    }
    else {
        port.addEventListener("message", onMessage);
        port.addEventListener("close", onClose);
        port.addEventListener("error", onError);
        signal?.addEventListener("abort", onAbort, { once: true });
        if (typeof port.start === "function") {
            port.start();
        }
    }
    async function* iterate() {
        try {
            while (true) {
                if (immediateFailure && failure !== undefined) {
                    throw failure;
                }
                if (queueHead < queue.length) {
                    const item = queue[queueHead++];
                    if (queueHead >= 64 && queueHead * 2 >= queue.length) {
                        queue.splice(0, queueHead);
                        queueHead = 0;
                    }
                    if (item.kind === "bytes") {
                        bufferedBytes -= item.charged;
                        yield item.bytes;
                    }
                    else {
                        let bytes;
                        try {
                            bytes = await item.promise;
                        }
                        catch {
                            throw new StreamInterruptedError("Failed to read Blob message.", "STREAM_INCOMPLETE");
                        }
                        finally {
                            bufferedBytes -= item.charged;
                        }
                        if (immediateFailure && failure !== undefined) {
                            throw failure;
                        }
                        yield bytes;
                    }
                    continue;
                }
                if (failure !== undefined) {
                    throw failure;
                }
                if (closed) {
                    return;
                }
                await new Promise((resolve) => {
                    waiter = resolve;
                });
            }
        }
        finally {
            clearQueue();
            detachListeners();
            if (!closed) {
                closed = true;
                closePort();
            }
        }
    }
    return iterate();
}
/**
 * Convert a Server-Sent Events byte stream into NDJSON frames.
 * One frame per event. Comment lines become blank heartbeat lines (`\n`).
 * Handles CR, LF, CRLF, multi-line `data:` events, and a leading UTF-8 BOM.
 * Receivers take their position from the frame itself, never from SSE `id:`.
 */
export async function* fromSse(source, options = {}) {
    const maxBytes = options.maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES;
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) {
        throw new ChatProtocolError("The chat frame limit is invalid.", "INVALID_OPTIONS");
    }
    let lineBuf = new Uint8Array(Math.min(maxBytes, INITIAL_SSE_LINE_BUFFER));
    let lineLen = 0;
    let pendingCr = false;
    let sawFirstLine = false;
    const dataLines = [];
    let dataBytes = 0;
    const appendLineBytes = (chunk, start, end) => {
        const count = end - start;
        if (count === 0)
            return;
        const required = lineLen + count;
        if (required > maxBytes) {
            throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
        }
        if (required > lineBuf.byteLength) {
            const next = new Uint8Array(Math.min(maxBytes, Math.max(required, lineBuf.byteLength * 2)));
            next.set(lineBuf.subarray(0, lineLen));
            lineBuf = next;
        }
        lineBuf.set(chunk.subarray(start, end), lineLen);
        lineLen = required;
    };
    const decodeLine = (bytes) => {
        let text;
        try {
            text = UTF8_DECODER.decode(bytes);
        }
        catch {
            throw new ChatProtocolError("The SSE stream returned invalid UTF-8.", "INVALID_UTF8");
        }
        if (!sawFirstLine) {
            sawFirstLine = true;
            if (text.length > 0 && text.charCodeAt(0) === 0xfeff) {
                return text.slice(1);
            }
        }
        return text;
    };
    const handleLine = (line, rawByteLen) => {
        if (line.length === 0) {
            if (dataLines.length === 0)
                return undefined;
            const payload = dataLines.length === 1 ? dataLines[0] : dataLines.join(" ");
            dataLines.length = 0;
            dataBytes = 0;
            const out = UTF8_ENCODER.encode(`${payload}\n`);
            if (out.byteLength - 1 > maxBytes) {
                throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
            }
            return out;
        }
        if (line.charCodeAt(0) === 58) {
            // SSE comment line -> NDJSON blank heartbeat line.
            return Uint8Array.of(10);
        }
        const colon = line.indexOf(":");
        const field = colon < 0 ? line : line.slice(0, colon);
        if (field === "data") {
            const value = colon < 0
                ? ""
                : line.charCodeAt(colon + 1) === 32
                    ? line.slice(colon + 2)
                    : line.slice(colon + 1);
            const valueBytes = colon < 0 ? 0 : rawByteLen - (colon + (line.charCodeAt(colon + 1) === 32 ? 2 : 1));
            const added = (dataLines.length > 0 ? 1 : 0) + Math.max(0, valueBytes);
            if (dataBytes + added > maxBytes) {
                throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
            }
            dataBytes += added;
            dataLines.push(value);
        }
        return undefined;
    };
    const iter = source[Symbol.asyncIterator]();
    let done = false;
    try {
        while (true) {
            const step = await iter.next();
            if (step.done) {
                done = true;
                break;
            }
            const chunk = step.value;
            if (!isByteChunk(chunk)) {
                throw new ChatProtocolError(`Expected Uint8Array chunks but got ${describeValueType(chunk)}. Convert the source with fromMessages() or fromSse().`, "INVALID_CHUNK");
            }
            const len = chunk.byteLength;
            let i = 0;
            if (pendingCr) {
                pendingCr = false;
                if (len > 0 && chunk[0] === 10)
                    i = 1;
            }
            let segStart = i;
            while (i < len) {
                const b = chunk[i];
                if (b === 10 || b === 13) {
                    let line;
                    let rawLen;
                    if (lineLen === 0) {
                        rawLen = i - segStart;
                        if (rawLen > maxBytes) {
                            throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
                        }
                        line = rawLen === 0 ? "" : decodeLine(chunk.subarray(segStart, i));
                        if (!sawFirstLine)
                            sawFirstLine = true;
                    }
                    else {
                        appendLineBytes(chunk, segStart, i);
                        rawLen = lineLen;
                        lineLen = 0;
                        line = decodeLine(lineBuf.subarray(0, rawLen));
                    }
                    if (b === 13) {
                        if (i + 1 < len) {
                            if (chunk[i + 1] === 10)
                                i++;
                        }
                        else {
                            pendingCr = true;
                        }
                    }
                    segStart = i + 1;
                    const out = handleLine(line, rawLen);
                    if (out !== undefined)
                        yield out;
                }
                i++;
            }
            if (segStart < len) {
                appendLineBytes(chunk, segStart, len);
            }
        }
        if (lineLen > 0) {
            // Validate trailing bytes are well-formed UTF-8; per WHATWG SSE, unterminated events are not dispatched.
            decodeLine(lineBuf.subarray(0, lineLen));
            lineLen = 0;
        }
    }
    finally {
        if (!done) {
            await iter.return?.().catch(() => { });
        }
    }
}
function extractSequenceId(line) {
    try {
        const raw = decodeWireLine(line);
        return raw.sequence >= 1 ? raw.sequence : undefined;
    }
    catch {
        return undefined;
    }
}
/**
 * Convert an NDJSON byte stream into Server-Sent Events bytes.
 * Each frame becomes one SSE event with `id:` set to its `sequence` when present.
 * Blank heartbeat lines become SSE comment lines (`:\n\n`).
 */
export async function* toSse(source) {
    const decoder = new ChatNdjsonDecoder();
    const iter = source[Symbol.asyncIterator]();
    let done = false;
    const formatLine = (line) => {
        if (isBlankLine(line)) {
            return UTF8_ENCODER.encode(":\n\n");
        }
        const clean = line.endsWith("\r") ? line.slice(0, -1) : line;
        const seq = extractSequenceId(clean);
        const sse = seq !== undefined ? `id: ${seq}\ndata: ${clean}\n\n` : `data: ${clean}\n\n`;
        return UTF8_ENCODER.encode(sse);
    };
    try {
        while (true) {
            const step = await iter.next();
            if (step.done) {
                done = true;
                break;
            }
            for (const line of decoder.push(step.value)) {
                yield formatLine(line);
            }
        }
        for (const line of decoder.finish()) {
            yield formatLine(line);
        }
    }
    finally {
        if (!done) {
            await iter.return?.().catch(() => { });
        }
    }
}
/**
 * Convert an in-process sync or async iterable of frames into NDJSON bytes via `encode()`.
 * Useful for local agents, in-memory pipelines, and tests.
 */
export async function* fromFrames(frames) {
    for await (const frame of frames) {
        yield encode(frame);
    }
}
