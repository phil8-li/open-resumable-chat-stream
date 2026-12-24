import { ChatProtocolError } from "./decoder.js";
import { readResumableFrames } from "./reader.js";
import { checkpointCursor, isStreamEnd } from "./wire.js";
function wrongStream() {
    return new ChatProtocolError("The checkpoint belongs to another stream", "INVALID_CURSOR");
}
/**
 * Follow one stream to its end and keep its state in a store. State and cursor are one write, so after a
 * crash the saved state has every event up to its cursor once, and the events after it arrive again.
 * Effects outside that state can repeat: use (stream, epoch, sequence) as their idempotency key.
 * Settles only after the last write settled, so a second call never races with an old one.
 */
export async function consumeDurable(options) {
    const { stream, connect, store, initial, apply, snapshot, saveEveryFrames = 64, saveEveryMs = 1000, onState, onDiagnostic, ...readerOptions } = options;
    if (typeof store?.load !== "function" || typeof store.save !== "function") {
        throw new ChatProtocolError("A durable consumer needs a store with load and save", "INVALID_OPTIONS");
    }
    for (const [name, hook] of Object.entries({ initial, apply })) {
        if (typeof hook !== "function")
            throw new ChatProtocolError(`A durable consumer needs the function ${name}`, "INVALID_OPTIONS");
    }
    if (!Number.isSafeInteger(saveEveryFrames) || saveEveryFrames < 1) {
        throw new ChatProtocolError("Invalid saveEveryFrames", "INVALID_OPTIONS");
    }
    if (!(typeof saveEveryMs === "number" && saveEveryMs >= 0 && saveEveryMs < 2 ** 31)) {
        throw new ChatProtocolError("Invalid saveEveryMs", "INVALID_OPTIONS");
    }
    const beginning = checkpointCursor({ stream, afterSequence: 0 });
    const { signal } = readerOptions;
    signal?.throwIfAborted();
    const stored = await store.load(stream);
    signal?.throwIfAborted();
    // Checked before `end` counts, so that a damaged or foreign checkpoint never looks like a finished stream.
    const cursor = stored == null ? beginning : checkpointCursor(stored.cursor);
    if (cursor.stream !== stream)
        throw wrongStream();
    if (stored?.end !== undefined) {
        if (!isStreamEnd(stored.end))
            throw new ChatProtocolError("The checkpoint has an invalid end", "INVALID_CURSOR");
        return stored;
    }
    let checkpoint = stored ?? { state: initial(), cursor };
    /** Acknowledgements of the frames that no finished save covers. */
    let open = [];
    let changed = false;
    /** The reader waits for room in its queue, which only a save makes. */
    let blocked = false;
    let saving;
    let failure;
    let timer;
    const frames = readResumableFrames(connect, {
        ...readerOptions,
        cursor,
        keepDeliveries: true,
        backpressure: "wait",
        maxQueuedFrames: saveEveryFrames * 2,
        onDiagnostic(event) {
            // This event comes once. If a save is running then, or frees too little, `schedule` saves the rest at once.
            if (event.type === "backpressure_enter") {
                blocked = true;
                save();
            }
            else if (event.type === "backpressure_exit")
                blocked = false;
            onDiagnostic?.(event);
        },
        ...(snapshot && {
            async onResync(error, signal) {
                const { state, cursor } = await snapshot(error, signal);
                if (cursor?.stream !== stream)
                    throw wrongStream();
                // An older save must not land after the snapshot, and a late snapshot must not land at all.
                while (saving)
                    await saving;
                signal?.throwIfAborted();
                clearTimeout(timer);
                timer = undefined;
                open = [];
                checkpoint = { state, cursor: checkpointCursor(cursor) };
                changed = true;
                save();
                await saving;
                return cursor;
            },
        }),
    });
    function fail(error) {
        failure ??= { error };
        // Wakes a pull that waits for the source.
        void frames.return().catch(() => { });
    }
    /** One write at a time. The frames that arrive during a write go into the next one. */
    function save() {
        if (saving || !changed || failure)
            return;
        clearTimeout(timer);
        timer = undefined;
        const saved = checkpoint, covered = open;
        open = [];
        changed = false;
        saving = Promise.resolve()
            .then(() => store.save(stream, saved))
            .then(() => {
            // They free the queue of the reader. If it stopped in the meantime, its own error is the one to report.
            try {
                for (const ack of covered)
                    ack();
            }
            catch { /* the reader is closed */ }
            onState?.(saved, "committed");
        })
            .catch(fail)
            .then(() => {
            saving = undefined;
            schedule();
        });
    }
    function schedule() {
        if (saving || !changed || failure)
            return;
        if (blocked || open.length >= saveEveryFrames || checkpoint.end !== undefined)
            save();
        else
            timer ??= setTimeout(save, saveEveryMs);
    }
    try {
        for await (const { frame, cursor, ack } of frames) {
            try {
                const state = apply(checkpoint.state, frame);
                if (typeof state?.then === "function") {
                    throw new ChatProtocolError("Expected apply to return the next state, not a promise", "INVALID_CALLBACK");
                }
                checkpoint = { state, cursor, ...(frame.end !== undefined && { end: frame.end }) };
                open.push(ack);
                changed = true;
                onState?.(checkpoint, "applied");
            }
            catch (error) {
                // Set before the source closes, so that nothing else is saved.
                failure ??= { error };
                break;
            }
            schedule();
        }
        const end = frames.ended();
        // A reader that resumed exactly at the end learns it without a new frame.
        if (end !== undefined && checkpoint.end === undefined) {
            checkpoint = { ...checkpoint, end };
            changed = true;
        }
        while (!failure && (saving || changed)) {
            save();
            await saving;
        }
    }
    catch (error) {
        failure ??= { error };
    }
    finally {
        clearTimeout(timer);
        while (saving)
            await saving;
    }
    if (failure)
        throw failure.error;
    return checkpoint;
}
