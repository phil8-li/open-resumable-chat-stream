import { ChatProtocolError } from "./decoder.js";
import { advance, checkFrame, createLane, laneCursor } from "./lane.js";
import { classifyStreamError } from "./sequence.js";
import { checkpointCursor, isEpoch, isStreamEnd } from "./wire.js";
function isIterable(value) {
    return typeof value === "object" && value !== null &&
        (typeof value[Symbol.asyncIterator] === "function" ||
            typeof value[Symbol.iterator] === "function");
}
function isDelivery(value) {
    const { frame, ack } = (value ?? {});
    return typeof ack === "function" && typeof frame === "object" && frame !== null;
}
/** The position after a delivery: what `ack()` returns. Deliveries of 0.1.0 do not show it, so it comes from the frame. */
function deliveredCursor({ frame, cursor: own }, last) {
    const { stream, sequence, cursor, epoch } = frame;
    const next = checkpointCursor(own ?? {
        ...last, afterSequence: sequence, ...(cursor !== undefined && { cursor }), ...(epoch !== undefined && { epoch }),
    });
    if (stream !== last.stream)
        throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
    if (next.afterSequence <= last.afterSequence || (last.epoch !== undefined && next.epoch !== last.epoch))
        throw notAtCursor();
    return next;
}
function notAtCursor() {
    return new ChatProtocolError("The source does not start at cursor", "INVALID_CURSOR");
}
function wait(delayMs, signal) {
    return new Promise((resolve, reject) => {
        const stop = () => { clearTimeout(timer); reject(signal.reason); };
        const timer = setTimeout(() => { signal?.removeEventListener("abort", stop); resolve(); }, delayMs);
        signal?.addEventListener("abort", stop, { once: true });
        if (signal?.aborted)
            stop();
    });
}
export async function consumeDisplayed(source, options) {
    const { cursor: start, display, save, retry, signal } = options ?? {};
    const open = typeof source === "function" ? source : undefined;
    if (open === undefined && !isIterable(source)) {
        throw new ChatProtocolError("Expected source to be an iterable or a function that returns one", "INVALID_OPTIONS");
    }
    for (const [name, hook] of Object.entries({ display, save })) {
        if (typeof hook !== "function")
            throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS");
    }
    if (retry !== undefined && (open === undefined || typeof retry?.next !== "function" || typeof retry.progress !== "function" ||
        (retry.wait !== undefined && typeof retry.wait !== "function"))) {
        throw new ChatProtocolError("Invalid retry: it needs a retry policy and a function source", "INVALID_OPTIONS");
    }
    if (signal !== undefined && typeof signal?.throwIfAborted !== "function")
        throw new ChatProtocolError("Invalid signal", "INVALID_OPTIONS");
    const known = open === undefined ? source.committed?.() : undefined;
    if (known === undefined && start === undefined)
        throw new ChatProtocolError("This source needs cursor", "INVALID_OPTIONS");
    /** The last saved position. */
    let last = checkpointCursor(known ?? start);
    let end;
    let failure;
    while (true) {
        const lane = createLane(last);
        let interruption;
        try {
            signal?.throwIfAborted();
            const events = open === undefined ? source : await open({ ...last }, signal);
            if (!isIterable(events))
                throw new ChatProtocolError("Expected source to return an iterable", "INVALID_OPTIONS");
            const from = events.committed?.();
            // A reader that starts on another stream, too early, or on another run would show wrong or old events.
            if (from !== undefined) {
                if (from.stream !== last.stream)
                    throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
                if (from.afterSequence < last.afterSequence || (last.epoch !== undefined && from.epoch !== last.epoch)) {
                    throw notAtCursor();
                }
            }
            for await (const item of events) {
                signal?.throwIfAborted();
                const delivery = isDelivery(item) ? item : undefined;
                let next;
                if (delivery) {
                    const synced = events.committed?.(); // a snapshot moves a reader between two events
                    if (synced !== undefined) {
                        if (synced.stream !== last.stream)
                            throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
                        last = synced;
                    }
                    next = deliveredCursor(delivery, last);
                }
                else {
                    const { stream, sequence, cursor, epoch, end: mark } = (item ?? {});
                    if (typeof stream === "string" && stream !== last.stream)
                        throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
                    const frame = {
                        stream: last.stream, sequence: sequence, data: undefined,
                        ...(cursor !== undefined && { cursor }), ...(isEpoch(epoch) && { epoch }), ...(isStreamEnd(mark) && { end: mark }),
                    };
                    const position = checkFrame(lane, frame);
                    if (position === -1) {
                        // A repeated last event only brings the end.
                        if ((end = lane.end) !== undefined)
                            break;
                        continue;
                    }
                    advance(lane, frame, position);
                    next = laneCursor(lane);
                }
                const event = delivery ? delivery.frame : item;
                try {
                    retry?.progress(true);
                    await display(event, { ...next });
                    await save({ ...next }, event);
                    delivery?.ack();
                }
                catch (error) {
                    // Set before the source closes, so that an error while it closes does not hide this one.
                    failure = { error };
                    break;
                }
                last = next;
                end = delivery ? (isStreamEnd(delivery.frame.end) ? delivery.frame.end : undefined) : lane.end;
                if (end !== undefined)
                    break;
                signal?.throwIfAborted();
            }
            if (failure === undefined) {
                // Read now, not before: a source that starts at its end learns it without an event.
                const ended = typeof events.ended === "function" ? events.ended() : events.ended;
                end ??= isStreamEnd(ended) ? ended : undefined;
                return { cursor: { ...(events.committed?.() ?? last) }, ...(end !== undefined && { end }) };
            }
        }
        catch (error) {
            interruption = error;
        }
        if (failure !== undefined)
            throw failure.error;
        // Nothing follows the last event, so a break after it changes nothing.
        if (end !== undefined)
            return { cursor: { ...last }, end };
        if (retry === undefined || !classifyStreamError(interruption, signal).recoverable)
            throw interruption;
        const delayMs = retry.next(interruption);
        if (delayMs === undefined)
            throw interruption;
        if (!(delayMs >= 0 && delayMs < 2 ** 31))
            throw new ChatProtocolError("Invalid retry: next must give milliseconds", "INVALID_OPTIONS");
        await (retry.wait ? retry.wait(delayMs, signal) : wait(delayMs, signal));
    }
}
