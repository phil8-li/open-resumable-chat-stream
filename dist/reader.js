import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js";
import { advance, checkFrame, createLane, dropHeld, HELD, laneCheckpoint, laneCursor, noticeError, payloadOf, } from "./lane.js";
import { drained, snapshotRevision } from "./protocol.js";
import { FrameScanner } from "./scanner.js";
import { classifyStreamError, StreamInterruptedError } from "./sequence.js";
import { checkpointCursor } from "./wire.js";
/** A longer timer fires at once. */
const MAX_TIMER_MS = 2 ** 31 - 1;
/** A connection that is open for this long was accepted. A refusal comes at once. */
const ACCEPTED_AFTER_MS = 500;
const initialMetrics = {
    backpressureWaits: 0,
    backpressureWaitMs: 0,
    recoverableErrors: 0,
    protocolErrors: 0,
    resyncRequired: 0,
    lastRecoveryMs: 0,
    maxRecoveryMs: 0,
    totalRecoveryMs: 0,
};
function cursorAt(stream, afterSequence, cursor, epoch) {
    if (epoch === undefined)
        return cursor === undefined ? { stream, afterSequence } : { stream, afterSequence, cursor };
    return cursor === undefined ? { stream, afterSequence, epoch } : { stream, afterSequence, cursor, epoch };
}
/** Fields that the wire does not have stay absent. `end` occurs once per stream. */
function frameOf({ sequence, cursor, epoch, end }, stream, data) {
    if (end !== undefined)
        return { stream, sequence, ...(cursor !== undefined && { cursor }), ...(epoch !== undefined && { epoch }), end, data };
    if (epoch === undefined)
        return cursor === undefined ? { stream, sequence, data } : { stream, sequence, cursor, data };
    return cursor === undefined ? { stream, sequence, epoch, data } : { stream, sequence, cursor, epoch, data };
}
/** Start one reader per connection. Commit only after successful synchronous delivery. */
export function reader(initial, parse, maxBytes, signal) {
    signal?.throwIfAborted();
    const scanner = new FrameScanner(maxBytes);
    const lane = createLane(initial);
    const { stream } = lane;
    let closed = false;
    let framesDelivered = 0;
    let duplicatesSuppressed = 0;
    function deliver(final, accept, bytes) {
        signal?.throwIfAborted();
        if (closed)
            throw new ChatProtocolError("Reader closed", "READER_CLOSED");
        closed = true;
        if (bytes !== undefined)
            scanner.enqueue(bytes);
        while (scanner.next(final)) {
            if (scanner.stream !== stream)
                throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
            if (scanner.notice !== undefined)
                throw noticeError(stream, scanner.notice);
            const next = checkFrame(lane, scanner);
            if (next === -1) {
                duplicatesSuppressed++;
                continue;
            }
            const value = payloadOf(lane, scanner, scanner.bytes, maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES);
            if (value !== HELD) {
                const frame = frameOf(scanner, stream, parse(value));
                signal?.throwIfAborted();
                const result = accept(frame);
                if (result !== undefined) {
                    drained(result);
                    throw new ChatProtocolError("Expected synchronous callback returning undefined", "INVALID_CALLBACK");
                }
                signal?.throwIfAborted();
                framesDelivered++;
            }
            advance(lane, scanner, next);
        }
        if (final && lane.held !== undefined)
            throw incomplete();
        closed = final;
    }
    return {
        cursor: () => laneCheckpoint(lane),
        push: (bytes, accept) => deliver(false, accept, bytes),
        finish: (accept) => deliver(true, accept),
        stats: () => ({
            ...initialMetrics,
            framesDelivered,
            duplicatesSuppressed,
            bytesDecoded: scanner.decodedBytes,
            bufferedBytes: scanner.bufferedBytes + lane.heldBytes,
            queuedFrames: 0,
            queuedBytes: 0,
            peakQueuedFrames: 0,
            peakQueuedBytes: 0,
            reconnects: 0,
        }),
    };
}
/** Without a limit on attempts, a wrong return type would look like an outage that never ends. */
function notIterable() {
    return new ChatProtocolError("connect must return an AsyncIterable of bytes", "INVALID_OPTIONS");
}
function incomplete() {
    return new StreamInterruptedError("The connection closed before the stream ended.", "STREAM_INCOMPLETE");
}
/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export function readFrames(source, options) {
    return frameStream(() => source, options, false);
}
/** Retry transport interruptions from the last successfully acknowledged cursor. */
export function readResumableFrames(connect, options) {
    return frameStream(connect, options, true);
}
function validateOptions(options, maxReconnects) {
    if (!options || typeof options.parse !== "function") {
        throw new ChatProtocolError("A reader needs a parse function", "INVALID_OPTIONS");
    }
    if ((!Number.isSafeInteger(maxReconnects) && maxReconnects !== Infinity) || maxReconnects < 0) {
        throw new ChatProtocolError("Invalid maxReconnects limit", "INVALID_OPTIONS");
    }
    if (options.backpressure !== undefined && options.backpressure !== "wait" && options.backpressure !== "error") {
        throw new ChatProtocolError("Invalid backpressure strategy", "INVALID_OPTIONS");
    }
    for (const [limit, name] of [
        [options.maxQueuedFrames, "maxQueuedFrames limit"],
        [options.maxQueuedBytes, "maxQueuedBytes limit"],
        [options.highWaterMarkFrames, "highWaterMarkFrames"],
        [options.highWaterMarkBytes, "highWaterMarkBytes"],
    ]) {
        if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1)) {
            throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS");
        }
    }
    if (options.backoffMs !== undefined && typeof options.backoffMs !== "function") {
        validateDelay(options.backoffMs);
    }
    if (options.replay !== undefined && (typeof options.replay?.check !== "function" || typeof options.replay.reset !== "function")) {
        throw new ChatProtocolError("Invalid replay check", "INVALID_OPTIONS");
    }
    if (options.onReplayMismatch !== undefined && typeof options.onReplayMismatch !== "function") {
        throw new ChatProtocolError("Invalid onReplayMismatch", "INVALID_OPTIONS");
    }
    const { completion, retry, onResync, idleTimeoutMs, connectTimeoutMs, closeTimeoutMs } = options;
    if (completion !== undefined && completion !== "eof" && completion !== "end") {
        throw new ChatProtocolError("Invalid completion", "INVALID_OPTIONS");
    }
    if (retry !== undefined) {
        if (typeof retry?.next !== "function" || typeof retry.progress !== "function" ||
            (retry.wait !== undefined && typeof retry.wait !== "function")) {
            throw new ChatProtocolError("Invalid retry policy", "INVALID_OPTIONS");
        }
        if (options.maxReconnects !== undefined || options.backoffMs !== undefined) {
            throw new ChatProtocolError("Use either retry or maxReconnects and backoffMs, not both", "INVALID_OPTIONS");
        }
    }
    if (onResync !== undefined && typeof onResync !== "function") {
        throw new ChatProtocolError("Invalid onResync hook", "INVALID_OPTIONS");
    }
    for (const [name, limit, min] of [
        ["idleTimeoutMs", idleTimeoutMs, 1],
        ["connectTimeoutMs", connectTimeoutMs, 1],
        ["closeTimeoutMs", closeTimeoutMs, 0],
    ]) {
        if (limit !== undefined && !(typeof limit === "number" && limit >= min && limit <= MAX_TIMER_MS)) {
            throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS");
        }
    }
}
function validateDelay(ms) {
    if (!Number.isFinite(ms) || ms < 0) {
        throw new ChatProtocolError("Invalid reconnect backoff: backoffMs and retry.next must give milliseconds", "INVALID_OPTIONS");
    }
}
const PEEK = Symbol("peek");
const WAIT = Symbol("wait");
class Delivery {
    frame;
    ack;
    // V8 throws away compiled code when the last object of a shape that it knows is collected. When a reader ends,
    // or all its frames are used, that is the case for these. So one of each stays alive, without any data.
    static #shapes = [
        [undefined, undefined], [1, undefined], [undefined, "e"], [1, "e"],
    ].map(([cursor, epoch]) => new Delivery(frameOf({ sequence: 1, cursor, epoch, end: undefined }, "", ""), () => { throw new Error(); })).concat([createLane({ stream: "shape", afterSequence: 0 }), new FrameScanner()]);
    constructor(frame, ack) {
        this.frame = frame;
        this.ack = ack;
    }
    // A getter that asks the closure of `ack`, so a host that does not use it pays nothing.
    get cursor() {
        return this.ack(PEEK);
    }
}
// One flat generator owns every connection. Only one operation can be pending at a
// time; racing each pull against one long-lived abort promise would retain callbacks.
function frameStream(connect, options, resumable) {
    const stats = {
        ...initialMetrics,
        framesDelivered: 0, duplicatesSuppressed: 0, bytesDecoded: 0, bufferedBytes: 0,
        queuedFrames: 0, queuedBytes: 0, peakQueuedFrames: 0, peakQueuedBytes: 0, reconnects: 0,
    };
    let revision = 0;
    let committed;
    let lane;
    let scanner;
    let input;
    /** Ends the current connection, delay or snapshot. The host's signal never gets a listener per connection. */
    let link;
    let wake;
    let interrupt;
    let stopping = false;
    let cancelled = false;
    let takeNow;
    /** The generator is suspended at its yield. */
    let parked = false;
    /** A pull is starting. Host code inside it can pull again. */
    let pulling = false;
    /** Pulls from inside another pull, and the pulls after them. */
    const waiting = [];
    let pulls = 0;
    let thrown;
    const stop = Symbol("iterator closed");
    const signal = options?.signal;
    const diagnostic = options?.onDiagnostic;
    function emit(event) {
        // Observability must not alter delivery, retry policy or cursor advancement.
        try {
            diagnostic?.(event);
        }
        catch { /* observer only */ }
    }
    function reportCancellation() {
        if (cancelled)
            return;
        cancelled = true;
        emit({ type: "cancelled" });
    }
    function checkOpen() {
        signal?.throwIfAborted();
        if (stopping)
            throw stop;
    }
    async function pending(operation) {
        try {
            return await new Promise((resolve, reject) => {
                interrupt = reject;
                Promise.resolve(operation).then(resolve, reject);
                checkOpen();
            });
        }
        finally {
            interrupt = undefined;
        }
    }
    function closeScanner() {
        if (scanner)
            stats.bytesDecoded += scanner.decodedBytes;
        scanner = undefined;
    }
    function release() {
        closeScanner();
        if (lane)
            dropHeld(lane);
        stats.queuedFrames = stats.queuedBytes = 0;
    }
    async function closeInput() {
        const current = input;
        input = undefined;
        await current?.return?.();
    }
    function abort() {
        interrupt?.(signal.reason);
        link?.abort(signal.reason);
        release();
        // Blocked async generators may never settle return(); don't wait on abort.
        void closeInput().catch(() => { });
        reportCancellation();
    }
    function reportFailure(error, parser) {
        const failure = classifyStreamError(error, signal);
        if (failure.kind === "aborted") {
            reportCancellation();
        }
        else if (parser || failure.kind === "protocol") {
            stats.protocolErrors++;
            emit({ type: "protocol_error", code: parser ? "PARSE_ERROR" : failure.code });
        }
        else if (failure.resyncRequired) {
            stats.resyncRequired++;
            emit({ type: "resync_required", code: "REPLAY_WINDOW_EXPIRED" });
        }
        else {
            stats.recoverableErrors++;
            emit({ type: "recoverable_error" });
        }
        return failure;
    }
    async function* generate() {
        const maxReconnects = resumable ? options?.maxReconnects ?? 3 : 0;
        const { parse, maxQueuedFrames = 1, maxQueuedBytes = Infinity, backpressure = "error", highWaterMarkFrames = Infinity, highWaterMarkBytes = Infinity, completion = "eof", idleTimeoutMs, closeTimeoutMs = 500, maxBytes = CHAT_STREAM_MAX_FRAME_BYTES, replay, onReplayMismatch, } = options ?? {};
        const { shouldReconnect, backoffMs = 0, onReconnect, retry, connectTimeoutMs, keepDeliveries: keep = false, onResync, } = resumable && options ? options : {};
        const unlimited = retry !== undefined || maxReconnects === Infinity;
        const linked = resumable && (retry ?? idleTimeoutMs ?? connectTimeoutMs) !== undefined;
        /** Deliveries of an older generation cannot be acknowledged. */
        let generation = 0;
        let high = false;
        let recoveryStart;
        let resynced = false;
        let reported = false;
        let consumer = false;
        let completed = false;
        // State of the current connection.
        let parser = false;
        let fresh = true;
        let eof = false;
        /** The scanner holds a checked frame that is not delivered yet. */
        let ready = false;
        let next = -1;
        let lineBytes = 0;
        function recovered() {
            if (recoveryStart === undefined)
                return;
            const recoveryMs = performance.now() - recoveryStart;
            recoveryStart = undefined;
            stats.lastRecoveryMs = recoveryMs;
            stats.totalRecoveryMs += recoveryMs;
            stats.maxRecoveryMs = Math.max(stats.maxRecoveryMs, recoveryMs);
            emit({ type: "reconnect_succeeded", attempt: stats.reconnects, recoveryMs });
        }
        function progress(newFrame) {
            if (retry === undefined)
                return;
            // A failure of host code is not a transport failure, so nobody retries it.
            consumer = true;
            retry.progress(newFrame);
            consumer = false;
        }
        function full(bytes) {
            return stats.queuedFrames >= maxQueuedFrames || stats.queuedBytes + bytes > maxQueuedBytes;
        }
        async function waitForCapacity(bytes) {
            const start = performance.now();
            stats.backpressureWaits++;
            emit({ type: "backpressure_enter", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes });
            try {
                while (stats.queuedFrames > 0 && full(bytes)) {
                    checkOpen();
                    await pending(new Promise(resolve => { wake = resolve; }));
                }
            }
            finally {
                wake = undefined;
                const waitMs = performance.now() - start;
                stats.backpressureWaitMs += waitMs;
                emit({ type: "backpressure_exit", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes, waitMs });
            }
            checkOpen();
        }
        /**
         * A last line without LF counts when it is whole. With `completion: "end"`, a line that was cut is an
         * interruption: the next connection sends it again. A cut object is never valid JSON. A bad
         * byte is no cut.
         */
        function scanTail(current) {
            try {
                return current.next(true);
            }
            catch (error) {
                const cut = error instanceof ChatProtocolError && (error.code === "INVALID_JSON" || (error.code === "INVALID_UTF8" && current.cut));
                throw cut && completion === "end" ? incomplete() : error;
            }
        }
        /** A repeated value in parts has no frame: the reader never joins its text again. */
        function compare(current, frame, lastSequence) {
            const { stream, sequence, epoch } = current;
            // A failure of host code is not a transport failure, so nobody retries it.
            consumer = true;
            const outcome = frame === undefined ? "evicted" : replay.check(frame, lastSequence);
            if (outcome !== "new" && outcome !== "duplicate") {
                if (outcome !== "conflict" && outcome !== "evicted") {
                    drained(outcome);
                    throw new ChatProtocolError("Expected a synchronous replay.check outcome", "INVALID_CALLBACK");
                }
                const dropped = lastSequence > 0;
                const answer = onReplayMismatch?.({ outcome, dropped, stream, sequence, ...(epoch !== undefined && { epoch }) });
                if (!dropped || answer !== "continue") {
                    drained(answer);
                    const error = outcome === "conflict"
                        ? new ChatProtocolError("A repeated position has another event.", "REPLAY_CONFLICT")
                        : new ChatProtocolError("A repeated event cannot be compared.", "REPLAY_UNVERIFIED");
                    reportFailure(error, false);
                    throw error;
                }
            }
            consumer = false;
            checkOpen();
            return outcome;
        }
        function parsed(value) {
            parser = true;
            const data = parse(value);
            parser = false;
            checkOpen();
            return data;
        }
        /**
         * The next delivery from the bytes in memory. WAIT: the queue is full. Undefined: nothing left, or the
         * stream ended. Synchronous, so that a pull with a frame in memory does not pay for the generator.
         */
        function take() {
            const current = scanner, here = lane;
            const { stream } = here;
            while (!ready) {
                if (here.end !== undefined || !(eof ? scanTail(current) : current.next()))
                    return undefined;
                if (current.stream !== stream)
                    throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
                if (current.notice !== undefined)
                    throw noticeError(stream, current.notice);
                const prevEnd = here.end;
                next = checkFrame(here, current);
                if (next === -1) {
                    if (replay !== undefined && current.part === current.parts) {
                        // A continued evicted repeat can be the only end marker after restart. A conflict never is.
                        const nextEnd = here.end;
                        here.end = prevEnd;
                        const frame = current.part === undefined ? frameOf(current, stream, parsed(current.data)) : undefined;
                        const outcome = compare(current, frame, here.sequence);
                        if (outcome === "duplicate")
                            stats.duplicatesSuppressed++;
                        if (outcome !== "conflict")
                            here.end = nextEnd;
                    }
                    else
                        stats.duplicatesSuppressed++;
                    continue;
                }
                lineBytes = here.heldBytes + current.bytes;
                if (current.part === undefined || current.part === current.parts) {
                    ready = true;
                    break;
                }
                if (lineBytes > maxQueuedBytes) {
                    throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                }
                payloadOf(here, current, current.bytes, maxBytes);
                advance(here, current, next);
                // Without keepDeliveries the next connection starts this value again, so a part is no progress.
                if (keep && fresh) {
                    fresh = resynced = false;
                    progress(true);
                    recovered();
                    checkOpen();
                }
            }
            if (full(lineBytes)) {
                if (backpressure === "error" && stats.queuedFrames >= maxQueuedFrames) {
                    throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT");
                }
                if (lineBytes > maxQueuedBytes || backpressure === "error") {
                    throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                }
                return WAIT;
            }
            const value = payloadOf(here, current, current.bytes, maxBytes);
            const frame = frameOf(current, stream, parsed(value));
            if (current.parts !== undefined)
                frame.parts = current.parts;
            if (replay !== undefined)
                compare(current, frame, 0);
            const after = here.held === undefined ? here.sequence : here.heldAfter;
            const bytes = lineBytes;
            advance(here, current, next);
            ready = false;
            const { sequence, cursor, epoch } = here;
            if (fresh) {
                fresh = resynced = false;
                progress(true);
                recovered();
                checkOpen();
            }
            stats.framesDelivered++;
            stats.queuedFrames++;
            stats.queuedBytes += bytes;
            if (stats.queuedFrames > stats.peakQueuedFrames)
                stats.peakQueuedFrames = stats.queuedFrames;
            if (stats.queuedBytes > stats.peakQueuedBytes)
                stats.peakQueuedBytes = stats.queuedBytes;
            if (!high && (stats.queuedFrames >= highWaterMarkFrames || stats.queuedBytes >= highWaterMarkBytes)) {
                high = true;
                emit({ type: "high_water_mark", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes });
                checkOpen();
            }
            const issued = generation;
            let acked = false;
            return new Delivery(frame, peek => {
                if (!acked && peek !== PEEK) {
                    signal?.throwIfAborted();
                    if (issued !== generation || stopping || after !== committed.afterSequence) {
                        throw new ChatProtocolError("Expected in-order acknowledgement on an open reader", "INVALID_ACK");
                    }
                    committed.afterSequence = sequence;
                    if (cursor !== undefined)
                        committed.cursor = cursor;
                    if (epoch !== undefined)
                        committed.epoch = epoch;
                    acked = true;
                    stats.queuedFrames--;
                    stats.queuedBytes -= bytes;
                    high = stats.queuedFrames >= highWaterMarkFrames || stats.queuedBytes >= highWaterMarkBytes;
                    wake?.();
                }
                return cursorAt(stream, sequence, cursor, epoch);
            });
        }
        /** `take()` while the generator is suspended at its yield. An error waits there for the generator. */
        takeNow = () => {
            try {
                consumer = false;
                const delivery = take();
                if (delivery === undefined || delivery === WAIT)
                    return undefined;
                consumer = true;
                return delivery;
            }
            catch (error) {
                thrown = { error };
                return undefined;
            }
        };
        async function opening(source) {
            const timer = connectTimeoutMs === undefined ? undefined : setTimeout(() => {
                interrupt?.(new StreamInterruptedError("The connection did not open in time.", "CONNECT_TIMEOUT"));
            }, connectTimeoutMs);
            let taken = false;
            try {
                const opened = await pending(source);
                taken = true;
                return opened;
            }
            finally {
                clearTimeout(timer);
                // A connection that opens after nobody waits for it must not stay open.
                if (linked && !taken)
                    void Promise.resolve(source).then(late => late[Symbol.asyncIterator]().return?.()).catch(() => { });
            }
        }
        /**
         * Closes the source and waits at most `closeTimeoutMs`. A dead peer may never answer a close. An abort
         * ends the wait. So does `return()` or `throw()`, unless the consumer is `leaving` and waits for this close.
         */
        async function closed(leaving) {
            let timer;
            try {
                await Promise.race([closeInput(), new Promise(resolve => {
                        interrupt = reason => { if (!leaving || reason !== stop)
                            resolve(); };
                        timer = setTimeout(resolve, closeTimeoutMs);
                    })]);
            }
            finally {
                interrupt = undefined;
                clearTimeout(timer);
            }
        }
        // One timer per connection. It looks at the time of the last byte and arms again for the rest,
        // so a chunk costs one clock read. The time in which the consumer holds the reader does not count.
        let idleTimer;
        let quietSince;
        let reading = false;
        function watch() {
            idleTimer = undefined;
            if (!reading)
                return;
            const rest = quietSince + idleTimeoutMs - Date.now();
            if (rest > 0)
                idleTimer = setTimeout(watch, Math.min(rest, idleTimeoutMs));
            else
                interrupt?.(new StreamInterruptedError("The connection was silent for too long.", "IDLE_TIMEOUT"));
        }
        async function read(iterator) {
            quietSince ??= Date.now();
            reading = true;
            if (idleTimer === undefined)
                watch();
            try {
                const result = await pending(iterator.next());
                if (!result.done && result.value?.byteLength > 0)
                    quietSince = undefined;
                return result;
            }
            finally {
                reading = false;
            }
        }
        try {
            checkOpen();
            if (typeof connect !== "function")
                throw new ChatProtocolError("Invalid connect function", "INVALID_OPTIONS");
            validateOptions(options, maxReconnects);
            committed = checkpointCursor(options.cursor);
            lane = createLane(committed);
            const { stream } = committed;
            signal?.addEventListener("abort", abort, { once: true });
            while (true) {
                checkOpen();
                parser = eof = ready = false;
                fresh = true;
                let failed = false;
                let failedAt = 0;
                let openedAt = Infinity;
                let error;
                let silent = true;
                if (!keep)
                    high = false;
                quietSince = undefined;
                try {
                    const current = scanner = new FrameScanner(options.maxBytes, options.maxPendingBytes);
                    if (linked)
                        link = new AbortController();
                    const source = connect(laneCursor(lane), link?.signal ?? signal);
                    // "in" throws a TypeError for a primitive, which would look like a failed fetch.
                    if (unlimited && (source === null || (typeof source !== "object" && typeof source !== "function")))
                        throw notIterable();
                    const opened = Symbol.asyncIterator in source ? source : await opening(source);
                    checkOpen();
                    if (unlimited && typeof opened?.[Symbol.asyncIterator] !== "function")
                        throw notIterable();
                    const iterator = opened[Symbol.asyncIterator]();
                    if (unlimited && typeof iterator?.next !== "function")
                        throw notIterable();
                    input = iterator;
                    openedAt = performance.now();
                    while (!eof) {
                        // If even one more byte cannot fit, don't pull another chunk yet.
                        if (backpressure === "wait" && full(1))
                            await waitForCapacity(1);
                        checkOpen();
                        const result = await (idleTimeoutMs === undefined ? pending(iterator.next()) : read(iterator));
                        checkOpen();
                        eof = !!result.done;
                        if (eof)
                            input = undefined;
                        else {
                            current.enqueue(result.value);
                            if (silent && result.value?.byteLength > 0) {
                                silent = false;
                                progress(false);
                                if (retry !== undefined)
                                    emit({ type: "connected", attempt: stats.reconnects });
                                checkOpen();
                            }
                        }
                        for (let delivery; (delivery = take()) !== undefined;) {
                            if (delivery === WAIT) {
                                await waitForCapacity(lineBytes);
                                continue;
                            }
                            consumer = true;
                            parked = true;
                            yield delivery;
                            parked = false;
                            if (thrown !== undefined) {
                                const { error } = thrown;
                                thrown = undefined;
                                throw error;
                            }
                            consumer = false;
                            checkOpen();
                        }
                        if (lane.end !== undefined)
                            break;
                        if (eof && (completion === "end" || lane.held !== undefined))
                            throw incomplete();
                        // The server took the cursor of the last snapshot. If it starts again now, another one is due.
                        if (resynced && !silent && performance.now() - openedAt >= ACCEPTED_AFTER_MS)
                            resynced = false;
                    }
                    recovered(); // A clean EOF after replay-only input also confirms recovery.
                    checkOpen();
                    completed = true;
                    return;
                }
                catch (caught) {
                    failed = true;
                    failedAt = performance.now();
                    if (consumer || stopping || signal?.aborted)
                        throw caught;
                    error = caught;
                }
                finally {
                    parked = false;
                    clearTimeout(idleTimer);
                    idleTimer = undefined;
                    closeScanner();
                    if (!keep) {
                        generation++;
                        release();
                    }
                    const controller = link;
                    link = undefined;
                    // A blocked source closes only after its signal fires. A healthy one closes first, so that
                    // our own abort cannot turn its clean close into an error.
                    if (failed)
                        controller?.abort(error);
                    try {
                        if (input) {
                            const leaving = !failed && !completed;
                            if (signal?.aborted || (stopping && !leaving))
                                void closeInput().catch(() => { });
                            else if (leaving)
                                await closed(true);
                            else
                                await closed(false).catch(() => { });
                        }
                    }
                    finally {
                        controller?.abort();
                    }
                }
                checkOpen();
                reported = true;
                let failure = reportFailure(error, parser);
                // A quiet connection may break without a byte. A slow refusal is not a connection that lived.
                if (!failure.resyncRequired && failedAt - openedAt >= ACCEPTED_AFTER_MS)
                    resynced = false;
                if (!keep)
                    lane = createLane(committed);
                // Only a new frame, or a connection that lived, allows another snapshot. So a server that refuses each
                // snapshot at once does not get into a loop, and a dropped connection in between is no progress.
                if (failure.resyncRequired && !parser && onResync !== undefined && !resynced) {
                    // A snapshot that the server refuses at once is a mistake in the host, so that error is thrown.
                    const controller = link = new AbortController();
                    try {
                        const expired = error;
                        const start = checkpointCursor(await pending((async () => onResync(expired, controller.signal))()));
                        if (start.stream !== stream)
                            throw new ChatProtocolError("The snapshot belongs to another stream", "INVALID_CURSOR");
                        checkOpen();
                        lane = createLane(start);
                        committed = start;
                        revision++;
                        consumer = true;
                        if (drained(replay?.reset())) {
                            throw new ChatProtocolError("Expected a synchronous replay.reset", "INVALID_CALLBACK");
                        }
                        consumer = false;
                        generation++;
                        stats.queuedFrames = stats.queuedBytes = 0;
                        high = false;
                        resynced = true;
                        reported = false;
                        continue;
                    }
                    catch (caught) {
                        if (consumer)
                            throw caught;
                        checkOpen();
                        // The snapshot often fails for the same reason as the stream, so it follows the same retry policy.
                        error = caught;
                        failure = reportFailure(error, false);
                    }
                    finally {
                        link = undefined;
                        controller.abort();
                    }
                }
                if (!resumable || parser || failure.kind === "aborted" || (retry === undefined && stats.reconnects >= maxReconnects) ||
                    !(shouldReconnect?.(error, stats.reconnects + 1, laneCursor(lane)) ?? failure.recoverable)) {
                    throw error;
                }
                reported = false;
                recoveryStart ??= failedAt;
                const planned = retry?.next(error);
                if (retry !== undefined && planned === undefined) {
                    reported = true;
                    throw error;
                }
                const attempt = ++stats.reconnects;
                const delayMs = planned ?? (typeof backoffMs === "function" ? backoffMs(attempt, error) : backoffMs);
                validateDelay(delayMs);
                emit({ type: "reconnect_scheduled", attempt, delayMs });
                checkOpen();
                onReconnect?.({ attempt, cursor: laneCursor(lane), error, delayMs });
                checkOpen();
                // Without a limit and without progress, attempts must leave room for other work, also without a delay.
                if (delayMs > 0 || (fresh && unlimited)) {
                    let timer;
                    try {
                        if (retry?.wait) {
                            link = new AbortController();
                            await pending(retry.wait(delayMs, link.signal));
                        }
                        else {
                            await pending(new Promise(resolve => { timer = setTimeout(resolve, Math.min(delayMs, MAX_TIMER_MS)); }));
                        }
                    }
                    finally {
                        clearTimeout(timer);
                        link?.abort();
                        link = undefined;
                    }
                }
            }
        }
        catch (error) {
            if (error === stop)
                return;
            if (!consumer && !reported)
                reportFailure(error, false);
            throw error;
        }
        finally {
            signal?.removeEventListener("abort", abort);
            // After a normal end, open deliveries can still be acknowledged with keepDeliveries.
            if (!keep || !completed) {
                generation++;
                release();
            }
        }
    }
    const gen = generate();
    const pull = gen.next.bind(gen);
    const pulled = () => { pulls--; };
    function queuePull() {
        pulls++;
        const result = pull();
        result.then(pulled, pulled);
        return result;
    }
    function queueWaiting() {
        pulling = true;
        while (waiting.length > 0)
            waiting.shift()(queuePull());
        pulling = false;
    }
    gen.next = () => {
        // Host code can call this from inside `parse` or a hook. That pull starts after the current one, and
        // later pulls start after it, as in a native async generator.
        if (pulling || waiting.length > 0) {
            if (waiting.length === 0)
                queueMicrotask(queueWaiting);
            return new Promise(resolve => { waiting.push(resolve); });
        }
        pulling = true;
        try {
            // Only without an older pull, so that deliveries keep their order.
            const value = parked && pulls === 0 && !stopping && !signal?.aborted ? takeNow() : undefined;
            return value === undefined ? queuePull() : Promise.resolve({ value, done: false });
        }
        finally {
            pulling = false;
        }
    };
    // Native generator.return() queues behind next(). Wake a blocked next() first.
    const end = gen.return.bind(gen);
    const fail = gen.throw.bind(gen);
    function stopWaiting() {
        stopping = true;
        interrupt?.(stop);
    }
    gen.return = value => { stopWaiting(); return end(value); };
    gen.throw = reason => { stopWaiting(); return fail(reason); };
    gen.stats = () => ({
        ...stats,
        bytesDecoded: stats.bytesDecoded + (scanner?.decodedBytes ?? 0),
        bufferedBytes: (scanner?.bufferedBytes ?? 0) + (lane?.heldBytes ?? 0),
    });
    gen.ended = () => lane?.end;
    Object.defineProperty(gen, snapshotRevision, { get: () => revision });
    gen.committed = () => ({ ...(committed ?? checkpointCursor(options?.cursor)) });
    return gen;
}
