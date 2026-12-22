import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
import { checkNextSequence } from "./sequence.js";
import { checkpointCursor, decodeFrameLine, isBlankLine, } from "./wire.js";
export * from "./decoder.js";
export * from "./sequence.js";
export { encode, encodeBatch } from "./wire.js";
export * from "./replay.js";
export * from "./multiplexer.js";
/** Start one reader per connection. Commit only after successful synchronous delivery. */
export function reader(initial, parse, maxBytes, signal) {
    signal?.throwIfAborted();
    const decoder = new ChatNdjsonDecoder(maxBytes);
    const start = checkpointCursor(initial);
    const stream = start.stream;
    let afterSequence = start.afterSequence;
    let lastCursor = start.cursor;
    let closed = false;
    let framesDelivered = 0;
    let duplicatesSuppressed = 0;
    function deliver(final, accept, bytes) {
        signal?.throwIfAborted();
        if (closed)
            throw new ChatProtocolError("Reader closed");
        closed = true;
        const handleLine = (line) => {
            if (isBlankLine(line))
                return;
            const raw = decodeFrameLine(line);
            if (raw.stream !== stream)
                throw new ChatProtocolError("Wrong stream");
            const effectiveCursor = checkNextSequence(raw.sequence, raw.cursor, afterSequence, lastCursor);
            if (effectiveCursor === -1) {
                duplicatesSuppressed++;
                return;
            }
            const parsed = parse(raw.data);
            const frame = raw.cursor !== undefined
                ? { stream, sequence: raw.sequence, cursor: raw.cursor, data: parsed }
                : { stream, sequence: raw.sequence, data: parsed };
            signal?.throwIfAborted();
            if (accept(frame) !== undefined) {
                throw new ChatProtocolError("Expected synchronous callback returning undefined");
            }
            signal?.throwIfAborted();
            afterSequence = raw.sequence;
            // Preserve the legacy cursorless wire shape; afterSequence is its implicit cursor.
            if (raw.cursor !== undefined || lastCursor !== undefined) {
                lastCursor = effectiveCursor;
            }
            framesDelivered++;
        };
        if (bytes !== undefined)
            decoder.pushEach(bytes, handleLine);
        else
            decoder.finishEach(handleLine);
        closed = final;
    }
    return {
        cursor: () => lastCursor === undefined
            ? { stream, afterSequence }
            : { stream, afterSequence, cursor: lastCursor },
        push: (bytes, accept) => deliver(false, accept, bytes),
        finish: (accept) => deliver(true, accept),
        stats: () => ({
            framesDelivered,
            duplicatesSuppressed,
            bytesDecoded: decoder.decodedBytes,
            bufferedBytes: decoder.bufferedBytes,
            queuedFrames: 0,
            queuedBytes: 0,
            peakQueuedFrames: 0,
            peakQueuedBytes: 0,
            reconnects: 0,
        }),
    };
}
// Cancel a pending pull even if the underlying transport ignores cancellation.
async function pull(input, signal) {
    if (!signal)
        return input.next();
    signal.throwIfAborted();
    let abort;
    const cancelled = new Promise((_, reject) => {
        abort = () => reject(signal.reason);
        signal.addEventListener("abort", abort, { once: true });
    });
    try {
        return await Promise.race([input.next(), cancelled]);
    }
    finally {
        signal.removeEventListener("abort", abort);
    }
}
async function sleepAbortable(ms, signal) {
    if (ms <= 0) {
        signal?.throwIfAborted();
        return;
    }
    signal?.throwIfAborted();
    await new Promise((resolve, reject) => {
        let onAbort;
        const timer = setTimeout(() => {
            if (onAbort && signal)
                signal.removeEventListener("abort", onAbort);
            resolve();
        }, ms);
        if (signal) {
            onAbort = () => {
                clearTimeout(timer);
                reject(signal.reason);
            };
            signal.addEventListener("abort", onAbort, { once: true });
        }
    });
}
/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export function readFrames(source, options) {
    let decoder;
    let finalBytesDecoded = 0;
    let framesDelivered = 0;
    let duplicatesSuppressed = 0;
    let queuedFrames = 0;
    let queuedBytes = 0;
    let peakQueuedFrames = 0;
    let peakQueuedBytes = 0;
    async function* generate() {
        const { signal, parse, maxQueuedFrames = 1, maxQueuedBytes } = options;
        signal?.throwIfAborted();
        if (!Number.isSafeInteger(maxQueuedFrames) || maxQueuedFrames < 1) {
            throw new ChatProtocolError("Invalid frame queue limit");
        }
        if (maxQueuedBytes !== undefined && (!Number.isSafeInteger(maxQueuedBytes) || maxQueuedBytes < 1)) {
            throw new ChatProtocolError("Invalid frame queue byte limit");
        }
        decoder = new ChatNdjsonDecoder(options.maxBytes);
        const start = checkpointCursor(options.cursor);
        const stream = start.stream;
        let committedSeq = start.afterSequence;
        let deliveredSeq = start.afterSequence;
        let deliveredCursor = start.cursor;
        const input = source[Symbol.asyncIterator]();
        let ended = false;
        let closed = false;
        let failed = false;
        try {
            while (!ended) {
                const result = await pull(input, signal);
                signal?.throwIfAborted();
                ended = !!result.done;
                if (!ended)
                    decoder.enqueue(result.value);
                let line;
                while ((line = decoder.nextLine(ended)) !== undefined) {
                    if (isBlankLine(line))
                        continue;
                    const lineBytes = decoder.lastLineBytes;
                    const raw = decodeFrameLine(line);
                    if (raw.stream !== stream)
                        throw new ChatProtocolError("Wrong stream");
                    const effectiveCursor = checkNextSequence(raw.sequence, raw.cursor, deliveredSeq, deliveredCursor);
                    if (effectiveCursor === -1) {
                        duplicatesSuppressed++;
                        continue;
                    }
                    if (deliveredSeq - committedSeq >= maxQueuedFrames) {
                        throw new ChatProtocolError("Too many unacknowledged frames");
                    }
                    if (maxQueuedBytes !== undefined && queuedBytes + lineBytes > maxQueuedBytes) {
                        throw new ChatProtocolError("Too many unacknowledged bytes");
                    }
                    const parsed = parse(raw.data);
                    const frameSeq = raw.sequence;
                    const frameCursor = raw.cursor !== undefined || deliveredCursor !== undefined
                        ? effectiveCursor
                        : undefined;
                    const frame = raw.cursor !== undefined
                        ? { stream, sequence: frameSeq, cursor: raw.cursor, data: parsed }
                        : { stream, sequence: frameSeq, data: parsed };
                    deliveredSeq = frameSeq;
                    deliveredCursor = frameCursor;
                    framesDelivered++;
                    queuedFrames = deliveredSeq - committedSeq;
                    queuedBytes += lineBytes;
                    if (queuedFrames > peakQueuedFrames)
                        peakQueuedFrames = queuedFrames;
                    if (queuedBytes > peakQueuedBytes)
                        peakQueuedBytes = queuedBytes;
                    signal?.throwIfAborted();
                    yield {
                        frame,
                        ack() {
                            if (frameSeq > committedSeq) {
                                signal?.throwIfAborted();
                                if (closed || frameSeq !== committedSeq + 1) {
                                    throw new ChatProtocolError("Expected in-order acknowledgement on an open reader");
                                }
                                committedSeq = frameSeq;
                                queuedFrames = deliveredSeq - committedSeq;
                                queuedBytes -= lineBytes;
                            }
                            return frameCursor === undefined
                                ? { stream, afterSequence: frameSeq }
                                : { stream, afterSequence: frameSeq, cursor: frameCursor };
                        },
                    };
                    signal?.throwIfAborted();
                }
            }
        }
        catch (error) {
            failed = true;
            throw error;
        }
        finally {
            closed = true;
            if (decoder !== undefined) {
                finalBytesDecoded = decoder.decodedBytes;
                decoder = undefined;
            }
            queuedFrames = 0;
            queuedBytes = 0;
            if (!ended) {
                const cleanup = Promise.resolve().then(() => input.return?.());
                // A generator blocked in next() may never resolve return() after abort.
                if (signal?.aborted)
                    void cleanup.catch(() => { });
                else if (failed)
                    await cleanup.catch(() => { }); // preserve the original failure
                else
                    await cleanup;
            }
        }
    }
    const gen = generate();
    gen.stats = () => ({
        framesDelivered,
        duplicatesSuppressed,
        bytesDecoded: decoder ? decoder.decodedBytes : finalBytesDecoded,
        bufferedBytes: decoder ? decoder.bufferedBytes : 0,
        queuedFrames,
        queuedBytes,
        peakQueuedFrames,
        peakQueuedBytes,
        reconnects: 0,
    });
    return gen;
}
/**
 * Host-pluggable resumable stream driver. The host supplies `connect(cursor, signal)`
 * and retains full ownership of authorization, replay storage, and transport lifecycle.
 * Automatically resumes from the last acknowledged cursor on transient errors.
 */
export function readResumableFrames(connect, options) {
    let activeStream;
    let priorFramesDelivered = 0;
    let priorDuplicatesSuppressed = 0;
    let priorBytesDecoded = 0;
    let peakQueuedFrames = 0;
    let peakQueuedBytes = 0;
    let reconnects = 0;
    function capturePriorStats() {
        if (!activeStream)
            return;
        const s = activeStream.stats();
        priorFramesDelivered += s.framesDelivered;
        priorDuplicatesSuppressed += s.duplicatesSuppressed;
        priorBytesDecoded += s.bytesDecoded;
        if (s.peakQueuedFrames > peakQueuedFrames)
            peakQueuedFrames = s.peakQueuedFrames;
        if (s.peakQueuedBytes > peakQueuedBytes)
            peakQueuedBytes = s.peakQueuedBytes;
        activeStream = undefined;
    }
    async function* generate() {
        if (typeof connect !== "function") {
            throw new ChatProtocolError("Invalid connect function");
        }
        if (!options || typeof options !== "object" || typeof options.parse !== "function") {
            throw new ChatProtocolError("Invalid resumable stream options");
        }
        const { parse, maxBytes, maxQueuedFrames = 1, maxQueuedBytes, maxReconnects = 3, shouldReconnect, backoffMs = 0, onReconnect, signal, } = options;
        signal?.throwIfAborted();
        if (!Number.isSafeInteger(maxReconnects) || maxReconnects < 0) {
            throw new ChatProtocolError("Invalid maxReconnects limit");
        }
        if (!Number.isSafeInteger(maxQueuedFrames) || maxQueuedFrames < 1) {
            throw new ChatProtocolError("Invalid frame queue limit");
        }
        if (maxQueuedBytes !== undefined && (!Number.isSafeInteger(maxQueuedBytes) || maxQueuedBytes < 1)) {
            throw new ChatProtocolError("Invalid frame queue byte limit");
        }
        if (typeof backoffMs === "number" && (!Number.isFinite(backoffMs) || backoffMs < 0)) {
            throw new ChatProtocolError("Invalid reconnect backoff");
        }
        let committed = checkpointCursor(options.cursor);
        const maybeRetry = async (error, parseFailed) => {
            if (signal?.aborted)
                throw error;
            const canRetry = reconnects < maxReconnects &&
                (shouldReconnect
                    ? shouldReconnect(error, reconnects + 1, { ...committed })
                    : !parseFailed && !(error instanceof ChatProtocolError));
            if (!canRetry)
                throw error;
            reconnects++;
            const delayMs = typeof backoffMs === "function" ? backoffMs(reconnects, error) : backoffMs;
            if (typeof delayMs !== "number" || !Number.isFinite(delayMs) || delayMs < 0) {
                throw new ChatProtocolError("Invalid reconnect backoff");
            }
            onReconnect?.({
                attempt: reconnects,
                cursor: { ...committed },
                error,
                delayMs,
            });
            await sleepAbortable(delayMs, signal);
        };
        try {
            while (true) {
                signal?.throwIfAborted();
                let parseFailed = false;
                const safeParse = (value) => {
                    try {
                        return parse(value);
                    }
                    catch (err) {
                        parseFailed = true;
                        throw err;
                    }
                };
                let inner;
                try {
                    const source = await connect({ ...committed }, signal);
                    signal?.throwIfAborted();
                    inner = readFrames(source, {
                        cursor: committed,
                        parse: safeParse,
                        maxBytes,
                        maxQueuedFrames,
                        maxQueuedBytes,
                        signal,
                    });
                    activeStream = inner;
                }
                catch (error) {
                    capturePriorStats();
                    await maybeRetry(error, parseFailed);
                    continue;
                }
                let innerFinished = false;
                let consumerThrew = false;
                try {
                    while (true) {
                        let step;
                        let transportError;
                        let failedPull = false;
                        try {
                            step = await inner.next();
                        }
                        catch (error) {
                            transportError = error;
                            failedPull = true;
                        }
                        if (failedPull) {
                            innerFinished = true;
                            capturePriorStats();
                            await maybeRetry(transportError, parseFailed);
                            break;
                        }
                        if (step.done) {
                            innerFinished = true;
                            capturePriorStats();
                            return;
                        }
                        const item = step.value;
                        let acked = false;
                        // Isolate yield from transport retry catch so consumer .throw()/.return() never triggers reconnect.
                        try {
                            yield {
                                frame: item.frame,
                                ack() {
                                    const next = item.ack();
                                    if (!acked) {
                                        acked = true;
                                        committed = next;
                                    }
                                    return { ...next };
                                },
                            };
                        }
                        catch (err) {
                            consumerThrew = true;
                            throw err;
                        }
                    }
                }
                finally {
                    if (!innerFinished) {
                        const cleanup = Promise.resolve().then(() => inner.return());
                        if (signal?.aborted)
                            void cleanup.catch(() => { });
                        else if (consumerThrew)
                            await cleanup.catch(() => { });
                        else
                            await cleanup;
                    }
                    capturePriorStats();
                }
            }
        }
        finally {
            capturePriorStats();
        }
    }
    const gen = generate();
    gen.stats = () => {
        const cur = activeStream?.stats();
        return {
            framesDelivered: priorFramesDelivered + (cur ? cur.framesDelivered : 0),
            duplicatesSuppressed: priorDuplicatesSuppressed + (cur ? cur.duplicatesSuppressed : 0),
            bytesDecoded: priorBytesDecoded + (cur ? cur.bytesDecoded : 0),
            bufferedBytes: cur ? cur.bufferedBytes : 0,
            queuedFrames: cur ? cur.queuedFrames : 0,
            queuedBytes: cur ? cur.queuedBytes : 0,
            peakQueuedFrames: Math.max(peakQueuedFrames, cur ? cur.peakQueuedFrames : 0),
            peakQueuedBytes: Math.max(peakQueuedBytes, cur ? cur.peakQueuedBytes : 0),
            reconnects,
        };
    };
    return gen;
}
