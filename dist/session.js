import { ChatProtocolError } from "./decoder.js";
import { createStreamMultiplexer, } from "./multiplexer.js";
import { classifyStreamError, StreamInterruptedError } from "./sequence.js";
import { checkpointCursor } from "./wire.js";
/** A longer timer would fire at once. */
const MAX_TIMER_MS = 2 ** 31 - 1;
const PRIORITIES = new Set(["interactive", "normal", "background"]);
/**
 * Many independent iterators over one connection. The session owns the connection: it opens it for the first
 * stream, repairs it, and closes it after the last one. A stream is done when its last event carries `end`.
 */
export function createStreamSession(options) {
    const { connect, parse, retry, onDiagnostic, signal, maxStreams, maxQueuedFramesPerStream, maxQueuedBytes, maxBytes, } = options ?? {};
    if (typeof connect !== "function" || typeof retry?.next !== "function" || typeof retry.progress !== "function" ||
        (retry.wait !== undefined && typeof retry.wait !== "function")) {
        throw new ChatProtocolError("A stream session needs connect and retry", "INVALID_OPTIONS");
    }
    const limit = (name, fallback) => {
        const value = options[name] ?? fallback;
        if (typeof value !== "number" || !(value > 0))
            throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS");
        return Math.min(value, MAX_TIMER_MS);
    };
    const idleTimeoutMs = limit("idleTimeoutMs", 45_000);
    const connectTimeoutMs = limit("connectTimeoutMs", 15_000);
    const closeTimeoutMs = limit("closeTimeoutMs", 500);
    signal?.throwIfAborted();
    /** Streams whose iterator is not finished. */
    const handles = new Map();
    /** Those of them that still wait for the connection. */
    let open = 0;
    /** Requests for the current connection, oldest first. */
    const outbox = [];
    /** Cancels that no connection has taken yet. The session stays connected for them. */
    const unsentCancels = new Set();
    let state = "off";
    let running = false;
    /** The link that a `sendAll()` serves. */
    let sending;
    let closed = false;
    let reconnects = 0;
    let recoveryStart;
    let link;
    let connection;
    /** `stats().endedStreams` as of the last look. */
    let endedStreams = 0;
    let interrupt;
    /** A failure that came while the loop was not waiting. */
    let broken;
    /** `retry.progress` threw. That is no failure of the connection, so nobody retries it. */
    let policyFailed = false;
    const IDLE = Symbol("no open stream");
    function emit(event) {
        try {
            onDiagnostic?.(event);
        }
        catch { /* observer only */ }
    }
    function report(error, parser = false) {
        const failure = classifyStreamError(error);
        if (failure.resyncRequired)
            emit({ type: "resync_required", code: "REPLAY_WINDOW_EXPIRED" });
        else if (failure.kind === "protocol")
            emit({ type: "protocol_error", code: failure.code });
        else if (parser)
            emit({ type: "protocol_error", code: "PARSE_ERROR" });
        else
            emit({ type: "recoverable_error" });
        return failure;
    }
    const mux = createStreamMultiplexer({
        parse,
        isolate: true,
        allowDynamicStreams: false,
        maxStreams, maxQueuedFramesPerStream, maxQueuedBytes, maxBytes,
        onRequest: post,
        onStreamError(stream, error) {
            const handle = handles.get(stream);
            if (!handle || handle.settled)
                return;
            report(error, true);
            // Events of the same chunk come before the error.
            for (const delivery of mux.drain(stream))
                handle.queue.push(delivery);
            settle(handle, { error });
        },
        onDiagnostic: emit,
    });
    /** Give waiting `next()` calls what is there. */
    function flush(handle) {
        const { waiters, queue } = handle;
        while (waiters.length > 0) {
            const delivery = queue.shift();
            if (delivery) {
                handle.ended = delivery.frame.end;
                waiters.shift().resolve({ done: false, value: delivery });
                continue;
            }
            if (!handle.settled)
                return;
            const waiter = waiters.shift();
            const { failure } = handle;
            if (failure) {
                handle.failure = undefined;
                // Until now, events taken before the failure could still be acknowledged.
                if (handles.get(handle.stream) === handle)
                    mux.unregister(handle.stream);
                waiter.reject(failure.error);
            }
            else {
                handle.ended ??= handle.end;
                waiter.resolve({ done: true, value: undefined });
            }
            if (handles.get(handle.stream) !== handle)
                continue;
            handles.delete(handle.stream);
            release(handle);
            if (!failure)
                finishAcks(handle.stream);
        }
    }
    function release(handle) {
        handle.release?.();
        handle.release = undefined;
    }
    /**
     * Whoever asks for more after the last event is done with all of them. Without this, one missing `ack()` keeps
     * the place and the bytes of a finished stream until the session closes. A late `ack()` still works.
     */
    function finishAcks(stream) {
        while ((mux.stats(stream)?.queuedFrames ?? 0) > 0)
            mux.ack(stream);
    }
    function settle(handle, failure) {
        if (handle.settled)
            return;
        handle.settled = true;
        handle.failure = failure;
        open--;
        flush(handle);
        checkWanted();
    }
    /** The host leaves the stream: nothing that waits is of use any more. */
    function leave(handle, failure) {
        handle.queue.length = 0;
        release(handle);
        if (handles.get(handle.stream) === handle)
            handles.delete(handle.stream);
        if (handle.settled) {
            handle.failure = failure;
            flush(handle);
        }
        else
            settle(handle, failure);
    }
    function wanted() {
        return !closed && (open > 0 || unsentCancels.size > 0);
    }
    function checkWanted() {
        if (!wanted())
            interrupt?.(IDLE);
    }
    function fail(error) {
        if (interrupt)
            interrupt(error);
        else
            broken ??= { error };
    }
    /** One operation at a time. Its late result or error is ignored. */
    async function pending(operation, limitMs = 0, message = "") {
        let timer;
        try {
            return await new Promise((resolve, reject) => {
                interrupt = reject;
                Promise.resolve(operation).then(resolve, reject);
                if (broken)
                    reject(broken.error);
                else if (!wanted())
                    reject(IDLE);
                else if (limitMs > 0) {
                    timer = setTimeout(() => reject(new StreamInterruptedError(message, "CONNECT_TIMEOUT")), limitMs);
                }
            });
        }
        finally {
            interrupt = undefined;
            clearTimeout(timer);
        }
    }
    function post(request) {
        if (request.type === "cancel")
            unsentCancels.add(request.stream);
        // Without a connection there is nobody to tell. reconnect() repeats every open and every cancel.
        if (state === "off")
            return;
        if ((request.type === "open" || request.type === "window") && handles.get(request.stream)?.settled)
            return;
        // Only the newest position and window of a stream count, so a slow link cannot collect requests.
        for (let i = outbox.length - 1; i >= 0; i--) {
            const old = outbox[i];
            if (old.stream === request.stream && old.type !== "cancel" && (request.type !== "window" || old.type === "window")) {
                outbox.splice(i, 1);
            }
        }
        outbox.push(request);
        if (state === "on")
            void sendAll();
    }
    /** Wait for one `send`. A stuck one ends with its connection, so nothing of it stays behind. */
    async function sendOne(sent, { signal: over }) {
        let timer;
        let stop;
        try {
            await new Promise((resolve, reject) => {
                stop = () => reject(IDLE);
                over.addEventListener("abort", stop, { once: true });
                timer = setTimeout(() => reject(new StreamInterruptedError("A request was not sent in time.", "CONNECT_TIMEOUT")), connectTimeoutMs);
                Promise.resolve(sent).then(resolve, reject);
            });
        }
        finally {
            clearTimeout(timer);
            over.removeEventListener("abort", stop);
        }
    }
    /** One at a time, because a late `open` after a newer `window` would close the window again. */
    async function sendAll() {
        const current = link, own = connection;
        if (sending === current)
            return;
        sending = current;
        try {
            while (link === current && outbox.length > 0) {
                const request = outbox.shift();
                const sent = current.send(request);
                if (sent)
                    await sendOne(sent, own);
                // The host can have opened and cancelled the name again meanwhile. Then the last cancel counts.
                if (request.type === "cancel" && link === current && !outbox.some(o => o.type === "cancel" && o.stream === request.stream)) {
                    unsentCancels.delete(request.stream);
                    checkWanted();
                }
            }
        }
        catch (error) {
            if (link === current)
                fail(error);
        }
        finally {
            if (sending === current)
                sending = undefined;
        }
    }
    function deliver() {
        for (const stream of mux.ready()) {
            const deliveries = mux.drain(stream);
            const handle = handles.get(stream);
            if (!handle || handle.settled)
                continue;
            for (const delivery of deliveries)
                handle.queue.push(delivery);
            handle.end = deliveries.at(-1)?.frame.end;
            if (handle.end !== undefined)
                settle(handle);
            else
                flush(handle);
        }
        // A stream that was at its end when it was opened finishes without an event, so look for it.
        const total = mux.stats().endedStreams;
        if (total === endedStreams)
            return;
        endedStreams = total;
        for (const handle of handles.values()) {
            if (handle.settled)
                continue;
            handle.end = mux.ended(handle.stream);
            if (handle.end !== undefined)
                settle(handle);
        }
    }
    function progress(newFrame) {
        policyFailed = true;
        retry.progress(newFrame);
        policyFailed = false;
    }
    /** One connection, from the first request to the failure that ends it. */
    async function runConnection() {
        broken = undefined;
        outbox.length = 0;
        // A stream that failed for its reader stays known until the reader sees the error, but needs no events.
        const requests = mux.reconnect().filter(({ type, stream }) => type !== "open" || !handles.get(stream)?.settled);
        // This list is complete. The host opened a missing name again, or it is one of too many to remember.
        unsentCancels.clear();
        for (const request of requests)
            if (request.type === "cancel")
                unsentCancels.add(request.stream);
        if (!wanted())
            return;
        const own = connection = new AbortController();
        let iterator;
        let opening;
        let idleTimer;
        let quietSince = 0;
        let reading = false;
        let first = true;
        let silent = true;
        let taken = false;
        // One timer per connection. It looks at the time of the last byte and arms again for the rest.
        function watch() {
            idleTimer = undefined;
            if (!reading)
                return;
            const rest = quietSince + idleTimeoutMs - Date.now();
            if (rest > 0)
                idleTimer = setTimeout(watch, Math.min(rest, idleTimeoutMs));
            else
                fail(new StreamInterruptedError("The connection was silent for too long.", "IDLE_TIMEOUT"));
        }
        try {
            state = "connecting";
            opening = Promise.resolve(connect(requests, own.signal));
            const opened = await pending(opening, connectTimeoutMs, "The connection did not open in time.");
            taken = true;
            if (typeof opened?.source?.[Symbol.asyncIterator] !== "function" || typeof opened.send !== "function") {
                // A wrong return type would look like an outage that never ends.
                throw new ChatProtocolError("connect must return { source, send }", "INVALID_OPTIONS");
            }
            iterator = opened.source[Symbol.asyncIterator]();
            link = opened;
            state = "on";
            for (const request of requests)
                if (request.type === "cancel")
                    unsentCancels.delete(request.stream);
            void sendAll();
            quietSince = Date.now();
            while (true) {
                reading = true;
                if (idleTimer === undefined)
                    watch();
                const result = await pending(iterator.next());
                reading = false;
                if (result.done) {
                    iterator = undefined;
                    throw new StreamInterruptedError("The connection closed before every stream ended.", "STREAM_INCOMPLETE");
                }
                if (result.value?.byteLength === 0)
                    continue;
                quietSince = Date.now();
                if (first)
                    progress(false);
                if (silent) {
                    silent = false;
                    emit({ type: "connected", attempt: reconnects });
                }
                const held = first ? mux.stats().heldBytes : 0;
                let accepted = 0;
                try {
                    accepted = mux.push(result.value);
                }
                finally {
                    // Events before a broken line still count.
                    deliver();
                }
                if (first && (accepted > 0 || mux.stats().heldBytes > held)) {
                    first = false;
                    progress(true);
                    if (recoveryStart !== undefined) {
                        emit({ type: "reconnect_succeeded", attempt: reconnects, recoveryMs: performance.now() - recoveryStart });
                        recoveryStart = undefined;
                    }
                }
            }
        }
        finally {
            state = "off";
            link = undefined;
            connection = undefined;
            reading = false;
            clearTimeout(idleTimer);
            own.abort();
            // The next connection waits for this one to close, but not for ever.
            const cleanup = async () => {
                if (iterator)
                    await iterator.return?.();
                else if (!taken)
                    await (await opening)?.source[Symbol.asyncIterator]().return?.();
            };
            let timer;
            await Promise.race([
                cleanup().catch(() => { }),
                new Promise(resolve => { timer = setTimeout(resolve, closeTimeoutMs); }),
            ]);
            clearTimeout(timer);
        }
    }
    async function run() {
        // Streams opened in the same turn share the first connection.
        await undefined;
        while (wanted()) {
            try {
                await runConnection();
            }
            catch (error) {
                const fatal = policyFailed;
                policyFailed = false;
                if (error === IDLE || !wanted())
                    continue;
                if (fatal) {
                    giveUp(error);
                    continue;
                }
                if (!report(error).recoverable) {
                    giveUp(error);
                    continue;
                }
                recoveryStart ??= performance.now();
                broken = undefined;
                let delayMs;
                try {
                    delayMs = retry.next(error);
                    if (delayMs === undefined) {
                        giveUp(error);
                        continue;
                    }
                    if (!Number.isFinite(delayMs) || delayMs < 0) {
                        throw new ChatProtocolError("Invalid reconnect backoff: retry.next must return milliseconds", "INVALID_OPTIONS");
                    }
                    emit({ type: "reconnect_scheduled", attempt: ++reconnects, delayMs });
                    await wait(delayMs);
                }
                catch (failure) {
                    // Host code of the retry policy failed.
                    if (failure !== IDLE)
                        giveUp(failure);
                }
            }
        }
        running = false;
    }
    async function wait(delayMs) {
        const stop = new AbortController();
        let timer;
        connection = stop;
        try {
            await pending(retry.wait
                ? retry.wait(delayMs, stop.signal)
                : new Promise(resolve => { timer = setTimeout(resolve, Math.min(delayMs, MAX_TIMER_MS)); }));
        }
        finally {
            clearTimeout(timer);
            stop.abort();
            connection = undefined;
        }
    }
    /** Every open stream rejects. A stream opened later starts with a fresh budget. */
    function giveUp(error) {
        unsentCancels.clear();
        recoveryStart = undefined;
        for (const handle of [...handles.values()])
            settle(handle, { error });
        try {
            retry.progress(true);
        }
        catch { /* the streams have their error */ }
    }
    function finish(failure) {
        if (closed)
            return;
        closed = true;
        signal?.removeEventListener("abort", onAbort);
        for (const handle of [...handles.values()]) {
            leave(handle, handle.settled && handle.queue.length === 0 ? handle.failure : failure);
        }
        unsentCancels.clear();
        mux.close();
        connection?.abort();
        interrupt?.(IDLE);
    }
    function onAbort() {
        finish({ error: signal.reason });
    }
    signal?.addEventListener("abort", onAbort, { once: true });
    function openStream(cursor, { priority, signal: local } = {}) {
        if (closed)
            throw new ChatProtocolError("Session closed", "READER_CLOSED");
        local?.throwIfAborted();
        const { stream } = checkpointCursor(cursor);
        if (priority !== undefined && !PRIORITIES.has(priority)) {
            throw new ChatProtocolError("Invalid stream priority", "INVALID_OPTIONS");
        }
        const prior = handles.get(stream);
        if (prior?.settled !== false) {
            // An earlier use of this name is over. Its open acknowledgements end here.
            if (prior)
                release(prior);
            mux.unregister(stream);
            handles.delete(stream);
        }
        const handle = {
            stream, queue: [], waiters: [], settled: false, end: undefined, ended: undefined, failure: undefined, release: undefined,
        };
        mux.register(cursor, { priority });
        handles.set(stream, handle);
        open++;
        if (local) {
            const abort = () => stop(local.reason, { error: local.reason });
            local.addEventListener("abort", abort, { once: true });
            handle.release = () => local.removeEventListener("abort", abort);
        }
        if (!running) {
            running = true;
            void run();
        }
        function stop(reason, failure) {
            if (handles.get(stream) !== handle || closed)
                return;
            if (handle.settled)
                mux.unregister(stream);
            else
                mux.cancel(stream, reason);
            leave(handle, failure);
        }
        return {
            stream,
            get ended() { return handle.ended; },
            next: () => new Promise((resolve, reject) => {
                handle.waiters.push({ resolve, reject });
                flush(handle);
            }),
            async return() {
                if (handles.get(stream) === handle) {
                    mux.unregister(stream);
                    leave(handle);
                }
                return { done: true, value: undefined };
            },
            cancel: reason => stop(reason),
            [Symbol.asyncIterator]() { return this; },
        };
    }
    return {
        open: openStream,
        stats: () => ({ ...mux.stats(), reconnects, connected: state === "on" }),
        close: () => finish(),
    };
}
