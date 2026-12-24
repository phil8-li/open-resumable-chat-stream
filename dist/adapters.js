import { CHAT_STREAM_MAX_FRAME_BYTES, ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
import { ReplayWindowExpiredError, StreamInterruptedError, } from "./sequence.js";
import { decodeWireLine, encode, isBlankLine, isEpoch, } from "./wire.js";
const UTF8_ENCODER = new TextEncoder();
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const NOTICE_BODY_LIMIT_BYTES = 4096;
const NOTICE_BODY_TIMEOUT_MS = 1000;
const MAX_RETRY_AFTER_MS = 0x7fffffff;
const INITIAL_SSE_LINE_BUFFER = 512;
// Allow leading UTF-8 BOM (3 bytes) plus "data: " prefix (6 bytes) on top of maxBytes.
const SSE_LINE_PREFIX_ALLOWANCE = 9;
const MESSAGE_SLAB_BYTES = 8192;
const BLOB_OVERHEAD_BYTES = 256;
const LF_BYTE = Uint8Array.of(10);
const CLOSED = Symbol("closed");
/**
 * Lets `close()` end every open wait at once. Each wait has a promise of its own. A race against one promise
 * that lives as long as the connection would keep the result of every race, so every chunk, until the end.
 */
function createGate() {
    const waiting = new Set();
    let closed = false;
    return {
        close() {
            closed = true;
            for (const wake of waiting)
                wake();
            waiting.clear();
        },
        /** The result of `operation`, or CLOSED. After a close, a late result or error is ignored. */
        wait(operation) {
            return new Promise((resolve, reject) => {
                const wake = () => resolve(CLOSED);
                if (closed)
                    wake();
                else
                    waiting.add(wake);
                Promise.resolve(operation).then((value) => {
                    waiting.delete(wake);
                    resolve(value);
                }, (error) => {
                    waiting.delete(wake);
                    reject(error);
                });
            });
        },
    };
}
function copyBytes(chunk, offset = 0) {
    const view = offset === 0 ? chunk : chunk.subarray(offset);
    const copy = new Uint8Array(view.byteLength);
    copy.set(view);
    return copy;
}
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
        if (!Number.isFinite(seconds))
            return MAX_RETRY_AFTER_MS;
        return Math.min(MAX_RETRY_AFTER_MS, seconds * 1000);
    }
    const timestamp = Date.parse(trimmed);
    if (Number.isNaN(timestamp))
        return undefined;
    return Math.min(MAX_RETRY_AFTER_MS, Math.max(0, timestamp - Date.now()));
}
async function cancelBody(response) {
    try {
        await response.body?.cancel();
    }
    catch {
        // Ignore body cancellation failures on refused responses.
    }
}
function mergeChunks(chunks, total) {
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
        merged.set(chunk, offset);
        offset += chunk.byteLength;
    }
    return merged;
}
function isCompleteLineOrNonJson(text) {
    const trimmed = text.replace(/^\uFEFF/, "").trimStart();
    if (!trimmed.startsWith("{"))
        return true;
    try {
        const parsed = JSON.parse(trimmed);
        return parsed !== null && typeof parsed === "object" && !Array.isArray(parsed);
    }
    catch {
        return false;
    }
}
async function readBodyPrefix(response, limit, signal) {
    const body = response.body;
    if (!body)
        return undefined;
    if (signal?.aborted)
        throw createAbortError(signal);
    const reader = body.getReader();
    const chunks = [];
    let total = 0;
    let finished = false;
    let stopped = false;
    const gate = createGate();
    const stop = () => {
        if (stopped)
            return;
        stopped = true;
        gate.close();
        void reader.cancel().catch(() => { });
    };
    const timer = setTimeout(stop, NOTICE_BODY_TIMEOUT_MS);
    signal?.addEventListener("abort", stop, { once: true });
    try {
        while (total < limit && !stopped) {
            const step = await gate.wait(reader.read());
            if (step === CLOSED)
                break;
            if (step.done) {
                finished = true;
                break;
            }
            const value = step.value;
            if (!value || value.byteLength === 0)
                continue;
            const remaining = limit - total;
            const slice = value.byteLength > remaining ? value.subarray(0, remaining) : value;
            const lf = slice.indexOf(10);
            if (lf >= 0) {
                const upToLf = slice.subarray(0, lf);
                if (upToLf.byteLength > 0) {
                    chunks.push(copyBytes(upToLf));
                    total += upToLf.byteLength;
                }
                try {
                    const decoded = UTF8_DECODER.decode(mergeChunks(chunks, total));
                    if (isCompleteLineOrNonJson(decoded)) {
                        return decoded;
                    }
                }
                catch {
                    return undefined;
                }
                // Keep the LF and any bytes after it in case the server sent multi-line JSON.
                const rest = slice.subarray(lf);
                chunks.push(copyBytes(rest));
                total += rest.byteLength;
                if (value.byteLength > remaining)
                    break;
                continue;
            }
            chunks.push(copyBytes(slice));
            total += slice.byteLength;
            if (value.byteLength > remaining)
                break;
        }
    }
    catch {
        if (signal?.aborted)
            throw createAbortError(signal);
        return undefined;
    }
    finally {
        clearTimeout(timer);
        signal?.removeEventListener("abort", stop);
        if (!finished) {
            await reader.cancel().catch(() => { });
        }
        try {
            reader.releaseLock();
        }
        catch {
            // Ignore lock release errors if already released.
        }
    }
    if (signal?.aborted)
        throw createAbortError(signal);
    if (total === 0)
        return undefined;
    try {
        return UTF8_DECODER.decode(mergeChunks(chunks, total));
    }
    catch {
        return undefined;
    }
}
function emptySource() {
    return {
        [Symbol.asyncIterator]() {
            return {
                async next() {
                    return { value: undefined, done: true };
                },
                async return() {
                    return { value: undefined, done: true };
                },
            };
        },
    };
}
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
    let cleaned = false;
    const cleanup = () => {
        if (cleaned)
            return;
        cleaned = true;
        a.removeEventListener("abort", abortA);
        b.removeEventListener("abort", abortB);
    };
    const abortA = () => {
        cleanup();
        controller.abort(a.reason);
    };
    const abortB = () => {
        cleanup();
        controller.abort(b.reason);
    };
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
    return { signal: controller.signal, cleanup };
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
        throw new ChatProtocolError("The chat frame limit maxBytes is invalid.", "INVALID_OPTIONS");
    }
    return async (cursor, signal) => {
        const req = await options.request(cursor, signal);
        const { signal: mergedSignal, cleanup } = combineSignals(req.init?.signal, signal);
        const init = mergedSignal !== undefined ? { ...req.init, signal: mergedSignal } : req.init;
        let response;
        try {
            response = await fetchFn(req.url, init);
        }
        catch (err) {
            cleanup();
            throw err;
        }
        const status = response.status;
        if (status === 204) {
            await cancelBody(response);
            cleanup();
            return emptySource();
        }
        if (status >= 200 && status < 300) {
            const contentType = response.headers.get("content-type") ?? "";
            const mediaType = contentType.split(";")[0].trim().toLowerCase();
            if (mediaType === "text/html") {
                const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
                await cancelBody(response);
                cleanup();
                throw new StreamInterruptedError(`HTTP ${status} returned text/html.`, "HTTP_STATUS", retryAfterMs);
            }
            if (response.body === null) {
                cleanup();
                return emptySource();
            }
            const bytes = createReadableStreamIterable(response.body, cleanup);
            if (mediaType === "text/event-stream") {
                return fromSse(bytes, options.maxBytes !== undefined ? { maxBytes: options.maxBytes } : undefined);
            }
            return bytes;
        }
        if (status === 409 || status === 410) {
            let prefix;
            try {
                prefix = await readBodyPrefix(response, NOTICE_BODY_LIMIT_BYTES, mergedSignal);
            }
            finally {
                cleanup();
            }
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
            cleanup();
            throw new StreamInterruptedError(`HTTP ${status} response.`, "HTTP_STATUS", retryAfterMs);
        }
        await cancelBody(response);
        cleanup();
        throw new ChatProtocolError(`HTTP ${status} request rejected.`, "REQUEST_REJECTED");
    };
}
function createReadableStreamIterable(stream, onCleanup) {
    return {
        [Symbol.asyncIterator]() {
            const reader = stream.getReader();
            let closed = false;
            let finished = false;
            let closePromise;
            const gate = createGate();
            const runCleanup = () => {
                if (onCleanup !== undefined) {
                    const fn = onCleanup;
                    onCleanup = undefined;
                    fn();
                }
            };
            const close = () => {
                if (closePromise !== undefined)
                    return closePromise;
                closed = true;
                gate.close();
                closePromise = (async () => {
                    try {
                        if (!finished) {
                            await reader.cancel().catch(() => { });
                        }
                    }
                    finally {
                        try {
                            reader.releaseLock();
                        }
                        catch {
                            // Ignore lock release errors if already released.
                        }
                        runCleanup();
                    }
                })();
                return closePromise;
            };
            return {
                async next() {
                    while (!closed) {
                        let step;
                        try {
                            step = await gate.wait(reader.read());
                        }
                        catch (err) {
                            finished = true;
                            await close();
                            throw err;
                        }
                        if (step === CLOSED)
                            return { value: undefined, done: true };
                        if (step.done) {
                            finished = true;
                            await close();
                            return { value: undefined, done: true };
                        }
                        if (closed) {
                            return { value: undefined, done: true };
                        }
                        if (step.value !== undefined) {
                            return { value: step.value, done: false };
                        }
                    }
                    return { value: undefined, done: true };
                },
                async return() {
                    await close();
                    return { value: undefined, done: true };
                },
                async throw(err) {
                    await close();
                    throw err;
                },
            };
        },
    };
}
/**
 * Adapt a Web `ReadableStream<Uint8Array>` using an explicit reader loop.
 * Works in engines that do not implement `Symbol.asyncIterator` on `ReadableStream`.
 */
export function fromReadableStream(stream) {
    return createReadableStreamIterable(stream);
}
function ensureTrailingLf(bytes, copy) {
    const len = bytes.byteLength;
    if (len > 0 && bytes[len - 1] === 10) {
        return copy ? copyBytes(bytes) : bytes;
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
        throw new ChatProtocolError("The message buffer limit maxBufferedBytes is invalid.", "INVALID_OPTIONS");
    }
    const signal = options.signal;
    const queue = [];
    let queueHead = 0;
    let bufferedBytes = 0;
    let closed = false;
    let iteratorClosed = false;
    let failure = undefined;
    let immediateFailure = false;
    /** Calls of `next()` that wait for a message, oldest first. */
    let waiters = [];
    /** Ends the wait for a Blob, whose bytes may never arrive. */
    const gate = createGate();
    const wake = () => {
        const woken = waiters;
        waiters = [];
        for (const resume of woken)
            resume();
    };
    /** Takes nothing more from the port. What it already sent stays in the queue. */
    const closePort = () => {
        port.removeEventListener("message", onMessage);
        port.removeEventListener("close", onClose);
        port.removeEventListener("error", onError);
        if (closed)
            return;
        closed = true;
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
    const closeIterator = () => {
        if (iteratorClosed)
            return;
        iteratorClosed = true;
        clearQueue();
        closePort();
        // Not when the port closes: an abort must also end the wait for what the port left behind.
        signal?.removeEventListener("abort", onAbort);
        gate.close();
        wake();
    };
    const failImmediate = (err) => {
        // A failure of the port comes after its messages, so this one goes before it.
        if (immediateFailure)
            return;
        failure = err;
        immediateFailure = true;
        clearQueue();
        closePort();
        signal?.removeEventListener("abort", onAbort);
        gate.close();
        wake();
    };
    const pushBytes = (bytes) => {
        const len = bytes.byteLength;
        if (len > maxBufferedBytes - bufferedBytes) {
            failImmediate(new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"));
            return;
        }
        bufferedBytes += len;
        if (queueHead < queue.length && len <= MESSAGE_SLAB_BYTES) {
            const tail = queue[queue.length - 1];
            if (tail.kind === "slab" && tail.len + len <= tail.buf.byteLength) {
                tail.buf.set(bytes, tail.len);
                tail.len += len;
                tail.charged += len;
                wake();
                return;
            }
            if (tail.kind === "bytes" && tail.bytes.byteLength + len <= MESSAGE_SLAB_BYTES) {
                const cap = Math.min(MESSAGE_SLAB_BYTES, maxBufferedBytes);
                if (tail.bytes.byteLength + len <= cap) {
                    const buf = new Uint8Array(cap);
                    buf.set(tail.bytes, 0);
                    buf.set(bytes, tail.bytes.byteLength);
                    queue[queue.length - 1] = {
                        kind: "slab",
                        buf,
                        len: tail.bytes.byteLength + len,
                        charged: tail.charged + len,
                    };
                    wake();
                    return;
                }
            }
        }
        queue.push({ kind: "bytes", bytes, charged: len });
        wake();
    };
    const onMessage = (event) => {
        if (closed || iteratorClosed || failure !== undefined)
            return;
        const data = event?.data;
        if (typeof data === "string") {
            if (data.length === 0) {
                pushBytes(LF_BYTE);
                return;
            }
            const text = data.endsWith("\n") ? data : `${data}\n`;
            pushBytes(UTF8_ENCODER.encode(text));
            return;
        }
        if (data instanceof ArrayBuffer || Object.prototype.toString.call(data) === "[object ArrayBuffer]") {
            const view = new Uint8Array(data);
            pushBytes(ensureTrailingLf(view, true));
            return;
        }
        if (ArrayBuffer.isView(data)) {
            const view = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
            pushBytes(ensureTrailingLf(view, true));
            return;
        }
        if (isBlobLike(data)) {
            const overhead = queueHead < queue.length ? BLOB_OVERHEAD_BYTES : 0;
            const charged = data.size + 1 + overhead;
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
    const onClose = (event) => {
        closed = true;
        const wasClean = event?.wasClean;
        const code = event?.code;
        if (failure === undefined &&
            (wasClean === false || (typeof code === "number" && code !== 1000 && code !== 1005))) {
            const detail = typeof code === "number" ? ` (code ${code})` : "";
            failure = new StreamInterruptedError(`Message source closed before completion${detail}.`, "STREAM_INCOMPLETE");
        }
        closePort();
        wake();
    };
    const onError = () => {
        if (failure === undefined) {
            failure = new StreamInterruptedError("Message source emitted an error.", "STREAM_INCOMPLETE");
        }
        closePort();
        wake();
    };
    const onAbort = () => {
        failImmediate(createAbortError(signal));
    };
    if (signal?.aborted) {
        failure = createAbortError(signal);
        immediateFailure = true;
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
    return {
        [Symbol.asyncIterator]() {
            return {
                async next() {
                    while (!iteratorClosed) {
                        if (immediateFailure && failure !== undefined) {
                            const err = failure;
                            closeIterator();
                            throw err;
                        }
                        if (queueHead < queue.length) {
                            const item = queue[queueHead++];
                            if (queueHead >= 64 && queueHead * 2 >= queue.length) {
                                queue.splice(0, queueHead);
                                queueHead = 0;
                            }
                            if (item.kind === "bytes") {
                                bufferedBytes -= item.charged;
                                return { value: item.bytes, done: false };
                            }
                            if (item.kind === "slab") {
                                bufferedBytes -= item.charged;
                                return { value: item.buf.subarray(0, item.len), done: false };
                            }
                            let resolved;
                            try {
                                resolved = await gate.wait(item.promise);
                            }
                            catch {
                                bufferedBytes = Math.max(0, bufferedBytes - item.charged);
                                closeIterator();
                                throw new StreamInterruptedError("Failed to read Blob message.", "STREAM_INCOMPLETE");
                            }
                            bufferedBytes = Math.max(0, bufferedBytes - item.charged);
                            // Closed by the consumer, or failed. The loop knows which.
                            if (resolved === CLOSED || iteratorClosed || immediateFailure)
                                continue;
                            return { value: resolved, done: false };
                        }
                        if (failure !== undefined) {
                            const err = failure;
                            closeIterator();
                            throw err;
                        }
                        if (closed) {
                            closeIterator();
                            return { value: undefined, done: true };
                        }
                        await new Promise((resolve) => {
                            waiters.push(resolve);
                        });
                    }
                    return { value: undefined, done: true };
                },
                async return() {
                    closeIterator();
                    return { value: undefined, done: true };
                },
                async throw(err) {
                    closeIterator();
                    throw err;
                },
            };
        },
    };
}
/**
 * Convert a Server-Sent Events byte stream into NDJSON frames.
 * One frame per event. Comment lines become blank heartbeat lines (`\n`).
 * Handles CR, LF, CRLF, multi-line `data:` events, and a leading UTF-8 BOM.
 * Truncated lines or unterminated events at EOF raise `StreamInterruptedError` (`STREAM_INCOMPLETE`).
 * Receivers take their position from the frame itself, never from SSE `id:`.
 */
export function fromSse(source, options = {}) {
    const maxBytes = options.maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES;
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) {
        throw new ChatProtocolError("The chat frame limit maxBytes is invalid.", "INVALID_OPTIONS");
    }
    const maxLineBytes = Math.min(Number.MAX_SAFE_INTEGER, maxBytes + SSE_LINE_PREFIX_ALLOWANCE);
    return {
        [Symbol.asyncIterator]() {
            const iter = source[Symbol.asyncIterator]();
            let closed = false;
            let innerDone = false;
            let closePromise;
            const gate = createGate();
            let lineBuf = new Uint8Array(Math.min(maxLineBytes, INITIAL_SSE_LINE_BUFFER));
            let lineLen = 0;
            let pendingCr = false;
            let sawFirstLine = false;
            let lastBomBytes = 0;
            const dataLines = [];
            let dataBytes = 0;
            const outQueue = [];
            let outHead = 0;
            /** Bad data. What came before it in the same chunk goes out first. */
            let failure;
            const close = () => {
                if (closePromise !== undefined)
                    return closePromise;
                closed = true;
                failure = undefined;
                outQueue.length = 0;
                outHead = 0;
                gate.close();
                closePromise = (async () => {
                    if (!innerDone) {
                        await iter.return?.().catch(() => { });
                    }
                })();
                return closePromise;
            };
            const appendLineBytes = (chunk, start, end) => {
                const count = end - start;
                if (count === 0)
                    return;
                const required = lineLen + count;
                if (required > maxLineBytes) {
                    throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
                }
                if (required > lineBuf.byteLength) {
                    const next = new Uint8Array(Math.min(maxLineBytes, Math.max(required, lineBuf.byteLength * 2)));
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
                lastBomBytes = 0;
                if (!sawFirstLine) {
                    sawFirstLine = true;
                    if (bytes.byteLength >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf) {
                        lastBomBytes = 3;
                        if (text.length > 0 && text.charCodeAt(0) === 0xfeff) {
                            return text.slice(1);
                        }
                    }
                }
                return text;
            };
            const handleLine = (line, contentByteLen) => {
                if (line.length === 0) {
                    if (dataLines.length === 0)
                        return;
                    const payload = dataLines.length === 1 ? dataLines[0] : dataLines.join(" ");
                    dataLines.length = 0;
                    dataBytes = 0;
                    const out = UTF8_ENCODER.encode(`${payload}\n`);
                    if (out.byteLength - 1 > maxBytes) {
                        throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
                    }
                    outQueue.push(out);
                    return;
                }
                if (line.charCodeAt(0) === 58) {
                    // SSE comment line -> NDJSON blank heartbeat line.
                    outQueue.push(LF_BYTE);
                    return;
                }
                const colon = line.indexOf(":");
                const field = colon < 0 ? line : line.slice(0, colon);
                if (field === "data") {
                    const hasSpace = colon >= 0 && line.charCodeAt(colon + 1) === 32;
                    const value = colon < 0 ? "" : hasSpace ? line.slice(colon + 2) : line.slice(colon + 1);
                    const valueBytes = colon < 0 ? 0 : contentByteLen - (colon + (hasSpace ? 2 : 1));
                    const added = (dataLines.length > 0 ? 1 : 0) + Math.max(0, valueBytes);
                    if (dataBytes + added > maxBytes) {
                        throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
                    }
                    dataBytes += added;
                    dataLines.push(value);
                }
            };
            const processChunk = (chunk) => {
                if (!isByteChunk(chunk)) {
                    throw new ChatProtocolError(`Expected Uint8Array chunks but got ${describeValueType(chunk)}. Convert the source with fromMessages() or fromSse().`, "INVALID_CHUNK");
                }
                const len = chunk.byteLength;
                if (len === 0)
                    return;
                let i = 0;
                if (pendingCr) {
                    pendingCr = false;
                    if (chunk[0] === 10)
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
                            if (rawLen > maxLineBytes) {
                                throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT");
                            }
                            lastBomBytes = 0;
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
                        handleLine(line, rawLen - lastBomBytes);
                    }
                    i++;
                }
                if (segStart < len) {
                    appendLineBytes(chunk, segStart, len);
                }
            };
            return {
                async next() {
                    while (true) {
                        if (outHead < outQueue.length) {
                            const value = outQueue[outHead++];
                            if (outHead === outQueue.length) {
                                outQueue.length = 0;
                                outHead = 0;
                            }
                            return { value, done: false };
                        }
                        if (failure !== undefined) {
                            const { error } = failure;
                            failure = undefined;
                            await close();
                            throw error;
                        }
                        if (closed)
                            return { value: undefined, done: true };
                        let step;
                        try {
                            step = await gate.wait(iter.next());
                        }
                        catch (err) {
                            innerDone = true;
                            await close();
                            throw err;
                        }
                        if (step === CLOSED || closed)
                            return { value: undefined, done: true };
                        if (step.done) {
                            innerDone = true;
                            closed = true;
                            if (lineLen > 0) {
                                const len = lineLen;
                                lineLen = 0;
                                // Bad bytes keep their own error. A cut inside a character is only a cut.
                                try {
                                    new TextDecoder("utf-8", { fatal: true }).decode(lineBuf.subarray(0, len), { stream: true });
                                }
                                catch {
                                    throw new ChatProtocolError("The SSE stream returned invalid UTF-8.", "INVALID_UTF8");
                                }
                                throw new StreamInterruptedError("SSE stream ended mid-line.", "STREAM_INCOMPLETE");
                            }
                            if (dataLines.length > 0) {
                                dataLines.length = 0;
                                dataBytes = 0;
                                throw new StreamInterruptedError("SSE stream ended with an unterminated event.", "STREAM_INCOMPLETE");
                            }
                            return { value: undefined, done: true };
                        }
                        try {
                            processChunk(step.value);
                        }
                        catch (error) {
                            failure = { error };
                        }
                    }
                },
                async return() {
                    await close();
                    return { value: undefined, done: true };
                },
                async throw(err) {
                    await close();
                    throw err;
                },
            };
        },
    };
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
 * A source that ends inside a frame raises `StreamInterruptedError` (`STREAM_INCOMPLETE`). Bad bytes raise
 * `INVALID_UTF8`, also in a last line without LF.
 */
export function toSse(source) {
    return {
        [Symbol.asyncIterator]() {
            const decoder = new ChatNdjsonDecoder();
            const iter = source[Symbol.asyncIterator]();
            let closed = false;
            let innerDone = false;
            let closePromise;
            const gate = createGate();
            const outQueue = [];
            let outHead = 0;
            /** Bad data. What came before it in the same chunk goes out first. */
            let failure;
            /** Reads the characters of a line that has no LF yet. */
            let openLine;
            const close = () => {
                if (closePromise !== undefined)
                    return closePromise;
                closed = true;
                failure = undefined;
                outQueue.length = 0;
                outHead = 0;
                gate.close();
                closePromise = (async () => {
                    if (!innerDone) {
                        await iter.return?.().catch(() => { });
                    }
                })();
                return closePromise;
            };
            /** Finds bad bytes in an open line, so that at the end of the source only a cut character is left. */
            const checkOpenLine = (chunk) => {
                const start = chunk.lastIndexOf(10) + 1;
                if (start > 0)
                    openLine = undefined;
                if (start === chunk.byteLength)
                    return;
                openLine ??= new TextDecoder("utf-8", { fatal: true });
                try {
                    openLine.decode(chunk.subarray(start), { stream: true });
                }
                catch {
                    throw new ChatProtocolError("The chat stream returned invalid UTF-8.", "INVALID_UTF8");
                }
            };
            const formatLine = (line) => {
                if (isBlankLine(line)) {
                    return UTF8_ENCODER.encode(":\n\n");
                }
                let clean = line.endsWith("\r") ? line.slice(0, -1) : line;
                if (clean.indexOf("\r") >= 0) {
                    clean = clean.replaceAll("\r", " ");
                }
                const seq = extractSequenceId(clean);
                const sse = seq !== undefined ? `id: ${seq}\ndata: ${clean}\n\n` : `data: ${clean}\n\n`;
                return UTF8_ENCODER.encode(sse);
            };
            return {
                async next() {
                    while (true) {
                        if (outHead < outQueue.length) {
                            const value = outQueue[outHead++];
                            if (outHead === outQueue.length) {
                                outQueue.length = 0;
                                outHead = 0;
                            }
                            return { value, done: false };
                        }
                        if (failure !== undefined) {
                            const { error } = failure;
                            failure = undefined;
                            await close();
                            throw error;
                        }
                        if (closed || innerDone)
                            return { value: undefined, done: true };
                        let step;
                        try {
                            step = await gate.wait(iter.next());
                        }
                        catch (err) {
                            innerDone = true;
                            await close();
                            throw err;
                        }
                        if (step === CLOSED || closed)
                            return { value: undefined, done: true };
                        try {
                            if (step.done) {
                                innerDone = true;
                                // Only a line without its LF is left. If it is cut, it must not become a whole event: the
                                // reader would take it for a protocol error and not reconnect.
                                try {
                                    decoder.finishEach((line) => {
                                        if (!isBlankLine(line))
                                            JSON.parse(line);
                                        outQueue.push(formatLine(line));
                                    });
                                }
                                catch {
                                    throw new StreamInterruptedError("The source ended inside a frame.", "STREAM_INCOMPLETE");
                                }
                                if (outHead < outQueue.length)
                                    continue;
                                closed = true;
                                return { value: undefined, done: true };
                            }
                            decoder.pushEach(step.value, (line) => {
                                outQueue.push(formatLine(line));
                            });
                            checkOpenLine(step.value);
                        }
                        catch (error) {
                            failure = { error };
                        }
                    }
                },
                async return() {
                    await close();
                    return { value: undefined, done: true };
                },
                async throw(err) {
                    await close();
                    throw err;
                },
            };
        },
    };
}
/**
 * Convert an in-process sync or async iterable of frames into NDJSON bytes via `encode()`.
 * Useful for local agents, in-memory pipelines, and tests.
 */
export function fromFrames(frames) {
    return {
        [Symbol.asyncIterator]() {
            const isAsync = Symbol.asyncIterator in frames;
            const iter = isAsync
                ? frames[Symbol.asyncIterator]()
                : frames[Symbol.iterator]();
            let closed = false;
            let innerDone = false;
            let closePromise;
            const gate = createGate();
            const close = () => {
                if (closePromise !== undefined)
                    return closePromise;
                closed = true;
                gate.close();
                closePromise = (async () => {
                    if (!innerDone) {
                        try {
                            await iter.return?.();
                        }
                        catch {
                            // Ignore inner iterator close errors.
                        }
                    }
                })();
                return closePromise;
            };
            return {
                async next() {
                    if (closed)
                        return { value: undefined, done: true };
                    let step;
                    try {
                        if (isAsync) {
                            step = await gate.wait(iter.next());
                            if (step === CLOSED || closed)
                                return { value: undefined, done: true };
                        }
                        else {
                            step = iter.next();
                        }
                    }
                    catch (err) {
                        innerDone = true;
                        await close();
                        throw err;
                    }
                    if (step.done) {
                        innerDone = true;
                        closed = true;
                        return { value: undefined, done: true };
                    }
                    try {
                        return { value: encode(step.value), done: false };
                    }
                    catch (err) {
                        await close();
                        throw err;
                    }
                },
                async return() {
                    await close();
                    return { value: undefined, done: true };
                },
                async throw(err) {
                    await close();
                    throw err;
                },
            };
        },
    };
}
