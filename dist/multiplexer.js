import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js";
import { advance, checkFrame, createLane, dropHeld, HELD, laneCursor, noticeError, payloadOf, } from "./lane.js";
import { FrameScanner } from "./scanner.js";
export const DEFAULT_MAX_STREAMS = 1024;
export const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64;
/** Limit for all queued and held bytes with `isolate`. */
export const DEFAULT_MAX_QUEUED_BYTES = 32 * 1024 * 1024;
function isTerminalMultiplexerError(err) {
    if (!(err instanceof ChatProtocolError))
        return false;
    switch (err.code) {
        case "DECODER_FAILED":
        case "FRAME_BYTE_LIMIT":
        case "INVALID_UTF8":
        case "INVALID_JSON":
        case "INVALID_FRAME":
        case "READER_CLOSED":
            return true;
        default:
            return false;
    }
}
const asError = (error) => (error instanceof Error ? error : new Error(String(error)));
/** A name from the wire can be a slice of a whole input chunk. Copy it before keeping it. */
const ownText = (text) => JSON.parse(JSON.stringify(text));
const WAITING = 0, DELIVERED = 1, ACKED = 2;
/** One delivery and its place in the queue. The bookkeeping is private, so a host never sees it. */
class Entry {
    stream;
    frame;
    ack;
    // V8 throws away compiled code when the last object of a shape that it knows is collected. Between two events
    // every entry can be gone, so this one stays. Without it, each full collection cost several times the CPU after it.
    static #shape = new Entry("", makeFrame("", 1, undefined, undefined, undefined, ""), () => { throw new Error(); }, createLane({ stream: "shape", afterSequence: 0 }), 0, 0);
    #sequence;
    #cursor;
    #epoch;
    #bytes;
    #state;
    // `ack` comes in as an argument on purpose. When a closure is stored into an entry that exists already, V8
    // keeps every entry alive until the next full collection, which tripled the peak heap.
    constructor(stream, frame, ack, lane, bytes, state) {
        this.stream = stream;
        this.frame = frame;
        this.ack = ack;
        this.#sequence = lane.sequence;
        this.#cursor = lane.cursor;
        this.#epoch = lane.epoch;
        this.#bytes = bytes;
        this.#state = state;
    }
    get cursor() {
        return formatCursor(this.stream, this.#sequence, this.#cursor, this.#epoch);
    }
    static sequence(entry) { return entry.#sequence; }
    static bytes(entry) { return entry.#bytes; }
    static state(entry) { return entry.#state; }
    static setState(entry, state) { entry.#state = state; }
    static commit(entry, slot) {
        entry.#state = ACKED;
        slot.committedSeq = entry.#sequence;
        slot.committedCursor = entry.#cursor;
        slot.committedEpoch = entry.#epoch;
    }
}
const PRIORITIES = ["interactive", "normal", "background"];
function formatCursor(stream, seq, cur, epoch) {
    if (epoch !== undefined) {
        return cur === undefined ? { stream, afterSequence: seq, epoch } : { stream, afterSequence: seq, cursor: cur, epoch };
    }
    return cur === undefined ? { stream, afterSequence: seq } : { stream, afterSequence: seq, cursor: cur };
}
function makeFrame(stream, sequence, cursor, epoch, end, data) {
    if (end !== undefined) {
        return {
            stream, sequence,
            ...(cursor !== undefined && { cursor }),
            ...(epoch !== undefined && { epoch }),
            end, data,
        };
    }
    if (epoch !== undefined) {
        return cursor !== undefined ? { stream, sequence, cursor, epoch, data } : { stream, sequence, epoch, data };
    }
    return cursor !== undefined ? { stream, sequence, cursor, data } : { stream, sequence, data };
}
/**
 * Demultiplex N concurrent independent resumable streams over a single NDJSON
 * byte transport with isolated cursors, bounded per-stream queues, and O(1)
 * stream routing.
 */
export function createStreamMultiplexer(options) {
    if (!options || typeof options !== "object" || typeof options.parse !== "function") {
        throw new ChatProtocolError("A multiplexer needs a parse function", "INVALID_OPTIONS");
    }
    const { parse, maxStreams = DEFAULT_MAX_STREAMS, maxCancelledStreams = Math.max(maxStreams * 4, 4096), onDiagnostic, maxQueuedFramesPerStream = DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM, maxQueuedBytesPerStream, isolate = false, maxQueuedBytes = isolate ? DEFAULT_MAX_QUEUED_BYTES : undefined, maxBytes, maxPendingBytes, allowDynamicStreams = true, cursors: initialCursors, onRequest, onStreamError, signal, } = options;
    signal?.throwIfAborted();
    if (!Number.isSafeInteger(maxStreams) || maxStreams < 1) {
        throw new ChatProtocolError("Invalid maxStreams limit", "INVALID_OPTIONS");
    }
    if (!Number.isSafeInteger(maxCancelledStreams) || maxCancelledStreams < 1) {
        throw new ChatProtocolError("Invalid maxCancelledStreams limit", "INVALID_OPTIONS");
    }
    if (!Number.isSafeInteger(maxQueuedFramesPerStream) || maxQueuedFramesPerStream < 1) {
        throw new ChatProtocolError("Invalid maxQueuedFramesPerStream limit", "INVALID_OPTIONS");
    }
    if (maxQueuedBytesPerStream !== undefined &&
        (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)) {
        throw new ChatProtocolError("Invalid maxQueuedBytesPerStream limit", "INVALID_OPTIONS");
    }
    if (maxQueuedBytes !== undefined && (!Number.isSafeInteger(maxQueuedBytes) || maxQueuedBytes < 1)) {
        throw new ChatProtocolError("Invalid maxQueuedBytes limit", "INVALID_OPTIONS");
    }
    if (isolate && typeof onStreamError !== "function") {
        throw new ChatProtocolError("The isolate option needs onStreamError", "INVALID_OPTIONS");
    }
    if (onRequest !== undefined && typeof onRequest !== "function") {
        throw new ChatProtocolError("Invalid onRequest callback", "INVALID_OPTIONS");
    }
    if (onRequest !== undefined && !isolate) {
        throw new ChatProtocolError("The onRequest option needs isolate", "INVALID_OPTIONS");
    }
    const byteLimit = maxQueuedBytes ?? Infinity;
    const slotByteLimit = maxQueuedBytesPerStream ?? Infinity;
    const valueByteLimit = maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES;
    const windowStep = Math.max(1, maxQueuedFramesPerStream >> 1);
    let scanner = new FrameScanner(maxBytes, maxPendingBytes);
    /** The current frame of the scanner did not fit. Take it again before reading on. */
    let stashed = false;
    let closedBytesDecoded = 0;
    const slots = new Map();
    let activeStreams = 0;
    /** Slots per state, so that `stats()` costs the same for one stream and for a thousand. */
    const counts = { live: 0, parked: 0, rejoining: 0, failed: 0 };
    let lastSlot;
    /** Slots with undelivered frames, oldest first. Used by drain mode only. */
    const readySlots = new Set();
    let finished = false;
    let closed = false;
    let processing = false;
    let parsing = false;
    /** Requests made inside `parse`. */
    const deferredRequests = [];
    let totalStreamsCreated = 0;
    let totalFramesDelivered = 0;
    let totalDuplicatesSuppressed = 0;
    let peakActiveStreams = 0;
    let peakQueuedFrames = 0;
    let queuedBytes = 0;
    let heldBytes = 0;
    let peakQueuedBytes = 0;
    let cancelledStreams = 0;
    let cancelledFramesDropped = 0;
    let parkedFramesDropped = 0;
    let endedStreams = 0;
    let slotMutationEpoch = 0;
    /** Names whose late lines are dropped: after cancel(), and after unregister() with `isolate`. */
    const cancelled = new Map();
    /** Cancels that the sender may not know. True: returned by the last `reconnect()`. */
    const newCancels = new Map();
    /** The current connection brought input, so its first requests arrived. */
    let heard = false;
    const endedByName = new Map();
    let detachMuxSignal;
    // Parked slots whose own queue has room again, first come first served. They wait for bytes of others.
    const waiting = new Set();
    /** No waiting slot fits while the total is above this, so most acknowledgements skip the search. */
    let rejoinBelow = -1;
    /** The one slot whose large value is sent again. Several at once would push each other out. */
    let resending;
    function emit(type, stream) {
        try {
            onDiagnostic?.({ type, stream });
        }
        catch { /* observer only */ }
    }
    function dropCancelledFrame(stream) {
        cancelledFramesDropped++;
        if (cancelled.get(stream)?.byHost !== false)
            emit("cancelled_frame_dropped", stream);
    }
    function request(message) {
        if (onRequest === undefined)
            return;
        if (parsing) {
            deferredRequests.push(message);
            return;
        }
        try {
            onRequest(message);
        }
        catch (error) {
            onStreamError(message.stream, asError(error));
        }
    }
    /** Send all of them, even if the host throws for one. Its first error goes on afterwards. */
    function requestAll(items, send) {
        let failure;
        for (const item of items) {
            try {
                send(item);
            }
            catch (error) {
                failure ??= { error };
            }
        }
        if (failure !== undefined)
            throw failure.error;
    }
    function releaseDecoder() {
        stashed = false;
        detachMuxSignal?.();
        if (scanner !== undefined) {
            closedBytesDecoded += scanner.decodedBytes;
            scanner = undefined;
        }
    }
    function onMuxAbort() {
        finished = true;
        slotMutationEpoch++;
        releaseDecoder();
        for (const slot of slots.values())
            releaseSlot(slot);
    }
    function checkSignal() {
        if (signal?.aborted) {
            onMuxAbort();
            signal.throwIfAborted();
        }
    }
    function attachMuxSignal() {
        if (!signal || detachMuxSignal)
            return;
        signal.addEventListener("abort", onMuxAbort, { once: true });
        detachMuxSignal = () => {
            signal.removeEventListener("abort", onMuxAbort);
            detachMuxSignal = undefined;
        };
    }
    function makeSlot(cursor, priority) {
        const lane = createLane(cursor);
        return {
            stream: lane.stream,
            lane,
            state: "live",
            active: true,
            priority,
            committedSeq: lane.sequence,
            committedCursor: lane.cursor,
            committedEpoch: lane.epoch,
            queue: [],
            qHead: 0,
            qCount: 0,
            unreadOffset: 0,
            queuedBytes: 0,
            framesDelivered: 0,
            duplicatesSuppressed: 0,
            peakQueuedFrames: 0,
            peakQueuedBytes: 0,
            through: lane.sequence,
            needBytes: 0,
            valueBytes: 0,
            large: false,
            left: undefined,
            asked: false,
            follower: undefined,
        };
    }
    /** One stream alone and streams in turns both hit the guess, which saves the hash lookup. */
    function findSlot(stream) {
        let slot = lastSlot?.follower;
        if (slot === undefined || !slot.active || slot.stream !== stream) {
            slot = slots.get(stream);
            if (slot === undefined)
                return undefined;
            if (lastSlot !== undefined)
                lastSlot.follower = slot;
        }
        return lastSlot = slot;
    }
    function setState(slot, state) {
        counts[slot.state]--;
        counts[state]++;
        slot.state = state;
        slot.asked = false;
    }
    function addSlot(slot) {
        activeStreams++;
        counts[slot.state]++;
        endedByName.delete(slot.stream);
        slots.set(slot.stream, slot);
        slotMutationEpoch++;
        totalStreamsCreated++;
        if (slots.size > peakActiveStreams)
            peakActiveStreams = slots.size;
    }
    /** The `open` request for the current position. */
    function openRequest(slot) {
        const { lane, priority } = slot;
        slot.through = lane.sequence + maxQueuedFramesPerStream - slot.qCount;
        return {
            type: "open",
            ...laneCursor(lane),
            // Without onRequest nobody would raise the limit later.
            ...(onRequest !== undefined && { through: slot.through }),
            ...(priority !== undefined && { priority }),
        };
    }
    function register(cursor, options) {
        checkSignal();
        if (closed)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        const priority = options?.priority;
        if (priority !== undefined && !PRIORITIES.includes(priority)) {
            throw new ChatProtocolError("Invalid stream priority", "INVALID_OPTIONS");
        }
        const slot = makeSlot(cursor, priority);
        const { stream } = slot;
        if (slots.has(stream)) {
            throw new ChatProtocolError("Stream already registered", "INVALID_OPTIONS");
        }
        if (slots.size >= maxStreams) {
            throw new ChatProtocolError("Too many streams", "STREAM_LIMIT");
        }
        if (isolate && (cancelled.has(stream) || endedByName.has(stream))) {
            // Lines from the earlier use of this name can still be on the wire.
            slot.state = "rejoining";
            slot.left = { epoch: cancelled.get(stream)?.epoch ?? endedByName.get(stream)?.cursor.epoch };
        }
        const local = options?.signal;
        cancelled.delete(stream);
        newCancels.delete(stream);
        addSlot(slot);
        if (local) {
            const onAbort = () => cancel(stream, local.reason);
            if (local.aborted) {
                onAbort();
                return;
            }
            local.addEventListener("abort", onAbort, { once: true });
            slot.detach = () => local.removeEventListener("abort", onAbort);
        }
        request(openRequest(slot));
    }
    if (initialCursors !== undefined) {
        try {
            for (const c of initialCursors)
                register(c);
        }
        catch (err) {
            close();
            throw err;
        }
    }
    if (signal) {
        checkSignal();
        attachMuxSignal();
    }
    function clearQueue(slot) {
        queuedBytes -= slot.queuedBytes;
        slot.queue.length = 0;
        slot.qHead = 0;
        slot.qCount = 0;
        slot.unreadOffset = 0;
        slot.queuedBytes = 0;
        readySlots.delete(slot);
    }
    /** Forget the parts of an unfinished value, and the place among the parked slots. */
    function dropParts(slot) {
        heldBytes -= slot.lane.heldBytes;
        dropHeld(slot.lane);
        waiting.delete(slot);
        if (resending === slot) {
            resending = undefined;
            rejoinBelow = Infinity;
        }
    }
    function releaseSlot(slot) {
        slot.detach?.();
        slot.detach = undefined;
        if (slot.active)
            activeStreams--;
        slot.active = false;
        dropParts(slot);
        clearQueue(slot);
    }
    function removeSlot(slot) {
        releaseSlot(slot);
        counts[slot.state]--;
        // Another slot can still guess this one, but it keeps no other slot alive.
        slot.follower = undefined;
        if (lastSlot === slot)
            lastSlot = undefined;
        slotMutationEpoch++;
        slots.delete(slot.stream);
    }
    function remember(names, stream, value) {
        names.delete(stream);
        if (names.size >= maxCancelledStreams) {
            const oldest = names.keys().next().value;
            names.delete(oldest);
            if (names === cancelled)
                newCancels.delete(oldest);
        }
        names.set(stream, value);
    }
    function unregister(stream) {
        const slot = slots.get(stream);
        if (!slot)
            return false;
        const { active } = slot;
        removeSlot(slot);
        if (isolate && active) {
            remember(cancelled, slot.stream, { byHost: false, epoch: slot.lane.epoch ?? slot.left?.epoch });
            try {
                request({ type: "detach", stream: slot.stream });
            }
            finally {
                rejoinWaiting();
            }
        }
        return true;
    }
    function cancel(stream, reason) {
        const slot = slots.get(stream);
        if (!slot?.active)
            return false;
        // Keep the reason only on the old delivery's slot, never in the tombstones.
        slot.cancellation = { reason };
        removeSlot(slot);
        remember(cancelled, slot.stream, { byHost: true, epoch: slot.lane.epoch ?? slot.left?.epoch });
        newCancels.set(slot.stream, false);
        cancelledStreams++;
        emit("cancelled", slot.stream);
        try {
            if (isolate)
                request({ type: "cancel", stream: slot.stream });
        }
        finally {
            rejoinWaiting();
        }
        return true;
    }
    function isCancelled(stream) {
        return cancelled.get(stream)?.byHost === true;
    }
    function ended(stream) {
        return endedByName.get(stream)?.end;
    }
    /** The last event is acknowledged. Free the slot, but remember where the stream ended. */
    function finishSlot(slot, epoch = slot.lane.epoch) {
        const { stream, lane } = slot;
        removeSlot(slot);
        remember(endedByName, stream, {
            cursor: formatCursor(stream, slot.committedSeq, slot.committedCursor, epoch),
            end: lane.end,
            reported: false,
        });
        endedStreams++;
    }
    function cursor(stream) {
        const slot = slots.get(stream);
        if (!slot) {
            const past = endedByName.get(stream);
            return past && { ...past.cursor };
        }
        return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor, slot.committedEpoch);
    }
    function cursors() {
        const result = new Map();
        for (const [name, slot] of slots) {
            result.set(name, formatCursor(name, slot.committedSeq, slot.committedCursor, slot.committedEpoch));
        }
        return result;
    }
    /**
     * The highest total at which a parked slot can open again. While its consumer still has events, wait for
     * a real gap, so that the stream does not park again at once. With an empty queue it must not wait longer
     * than the value needs, or stopped siblings could hold it back for ever.
     */
    function rejoinLimit(slot) {
        const limit = byteLimit - slot.queuedBytes - slot.needBytes;
        // An estimate can be too high. With nothing left anywhere, try.
        if (slot.qCount === 0)
            return Math.max(0, limit);
        return slot.queuedBytes + slot.valueBytes > slotByteLimit ? -1 : Math.min(limit, byteLimit / 2);
    }
    function rejoinWaiting() {
        if (onRequest === undefined || waiting.size === 0 || queuedBytes + heldBytes > rejoinBelow)
            return;
        const open = [];
        let total = queuedBytes + heldBytes;
        rejoinBelow = -1;
        for (const slot of waiting) {
            const limit = rejoinLimit(slot);
            if (total > limit)
                rejoinBelow = Math.max(rejoinBelow, limit);
            else if (rejoin(slot)) {
                open.push(slot);
                // Leave room for its next value, so that the streams that open together do not park again at once.
                total += slot.needBytes;
            }
        }
        requestAll(open, slot => {
            // An earlier request of this loop can have changed the slot.
            if (slot.active && slot.state === "rejoining")
                request(openRequest(slot));
        });
    }
    function rejoin(slot) {
        if (slot.large) {
            if (resending !== undefined)
                return false;
            resending = slot;
        }
        waiting.delete(slot);
        setState(slot, "rejoining");
        return true;
    }
    function waitForRoom(slot) {
        if (slot.qCount * 2 > maxQueuedFramesPerStream)
            return;
        waiting.add(slot);
        rejoinBelow = Math.max(rejoinBelow, rejoinLimit(slot));
    }
    /** The current line does not fit. Drop it and what follows, or fail the stream if it can never fit. */
    function park(slot, bytes, part, parts) {
        const { lane } = slot;
        // Alone, with an empty queue, this line would still not fit. Waiting cannot help.
        if (lane.heldBytes + bytes > slotByteLimit || 2 * lane.heldBytes + bytes > byteLimit) {
            failSlot(slot, new ChatProtocolError("One value is larger than the queue limits allow", "QUEUE_BYTE_LIMIT"));
            return;
        }
        // The parts of one value usually have the same size. The estimate only decides when to try again.
        const value = part === undefined ? bytes : Math.ceil((lane.heldBytes + bytes) / part * parts);
        parkedFramesDropped++;
        dropParts(slot);
        setState(slot, "parked");
        slot.valueBytes = value;
        slot.needBytes = 2 * value - bytes;
        slot.large = part !== undefined;
        waitForRoom(slot);
        rejoinWaiting();
    }
    function failSlot(slot, error) {
        dropParts(slot);
        setState(slot, "failed");
        // The parts that this stream held can be the room that a parked one waits for, whatever the host does.
        try {
            onStreamError(slot.stream, asError(error));
        }
        finally {
            rejoinWaiting();
        }
    }
    function sendWindow(slot) {
        if (onRequest === undefined || slot.lane.end !== undefined)
            return;
        const through = slot.lane.sequence + maxQueuedFramesPerStream - slot.qCount;
        if (through - slot.through < windowStep)
            return;
        slot.through = through;
        request({ type: "window", stream: slot.stream, through });
    }
    function ackEntry(slot, entry) {
        if (slot.cancellation) {
            const { reason } = slot.cancellation;
            if (reason !== undefined)
                throw reason;
            throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED");
        }
        if (Entry.state(entry) !== ACKED) {
            signal?.throwIfAborted();
            if (closed || !slot.active || slot.qCount === 0 || slot.queue[slot.qHead] !== entry) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK");
            }
            const bytes = Entry.bytes(entry);
            slot.queue[slot.qHead] = undefined;
            slot.qHead = slot.qHead + 1 === slot.queue.length ? 0 : slot.qHead + 1;
            slot.qCount--;
            if (slot.unreadOffset > 0)
                slot.unreadOffset--;
            slot.queuedBytes -= bytes;
            queuedBytes -= bytes;
            Entry.commit(entry, slot);
            if (isolate || slot.lane.end !== undefined)
                afterAck(slot);
        }
        return entry.cursor;
    }
    function afterAck(slot) {
        try {
            if (slot.lane.end !== undefined && slot.qCount === 0)
                finishSlot(slot);
            else if (slot.state === "parked")
                waitForRoom(slot);
            else if (slot.state !== "failed")
                sendWindow(slot);
        }
        finally {
            rejoinWaiting();
        }
    }
    function notePeak(slot) {
        const total = queuedBytes + heldBytes;
        if (total > peakQueuedBytes)
            peakQueuedBytes = total;
        const own = slot.queuedBytes + slot.lane.heldBytes;
        if (own > slot.peakQueuedBytes)
            slot.peakQueuedBytes = own;
    }
    function enqueueSlot(slot, entry, bytes) {
        if (slot.qCount === slot.queue.length) {
            const nextCap = Math.min(maxQueuedFramesPerStream, Math.max(2, slot.queue.length * 2));
            const nextQueue = new Array(nextCap);
            const oldCap = slot.queue.length;
            for (let i = 0; i < slot.qCount; i++) {
                nextQueue[i] = slot.queue[(slot.qHead + i) % oldCap];
            }
            slot.queue = nextQueue;
            slot.qHead = 0;
        }
        const tail = slot.qHead + slot.qCount;
        slot.queue[tail < slot.queue.length ? tail : tail - slot.queue.length] = entry;
        slot.qCount++;
        slot.queuedBytes += bytes;
        queuedBytes += bytes;
        if (slot.qCount > slot.peakQueuedFrames) {
            slot.peakQueuedFrames = slot.qCount;
            if (slot.qCount > peakQueuedFrames)
                peakQueuedFrames = slot.qCount;
        }
        notePeak(slot);
    }
    /** An error of one stream, without a change of its state. */
    function reportOrThrow(stream, error) {
        if (!onStreamError)
            throw error;
        onStreamError(stream, asError(error));
    }
    function streamError(slot, isNew, error) {
        if (!isolate) {
            // A value that lost a part cannot finish. Only a line that waits in the stash continues it.
            if (!stashed && slot.lane.held !== undefined)
                dropParts(slot);
            reportOrThrow(slot.stream, error);
            return;
        }
        if (isNew) {
            // Remember the failure, so that the rest of this stream is dropped without more reports.
            if (slots.has(slot.stream) || slots.size >= maxStreams) {
                reportOrThrow(slot.stream, error);
                return;
            }
            addSlot(slot);
        }
        failSlot(slot, error);
    }
    /** A line of a stream that has no slot. Returns a new slot, not yet registered, or undefined to skip the line. */
    function unknownStream(line) {
        const { stream, sequence } = line;
        if (cancelled.has(stream)) {
            dropCancelledFrame(stream);
            return undefined;
        }
        const past = endedByName.get(stream);
        if (past !== undefined && (line.notice !== undefined || past.cursor.epoch === line.epoch)) {
            if (line.notice !== undefined)
                return undefined;
            if (sequence <= past.cursor.afterSequence)
                totalDuplicatesSuppressed++;
            else if (!isolate || !past.reported) {
                past.reported = true;
                reportOrThrow(past.cursor.stream, new ChatProtocolError("The stream sent an event after its end.", "STREAM_ENDED"));
            }
            return undefined;
        }
        if (line.notice !== undefined) {
            reportOrThrow(ownText(stream), noticeError(ownText(stream), line.notice));
            return undefined;
        }
        if (!allowDynamicStreams) {
            reportOrThrow(stream, new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM"));
            return undefined;
        }
        if (slots.size >= maxStreams) {
            reportOrThrow(stream, new ChatProtocolError("Too many streams", "STREAM_LIMIT"));
            return undefined;
        }
        return makeSlot({ stream: ownText(stream), afterSequence: 0 });
    }
    /** A line that names its stream but breaks the envelope. */
    function badLine(line, error) {
        const { stream } = line;
        const slot = slots.get(stream);
        if (slot !== undefined) {
            // The sender repeats lines for a parked stream later, but a rejoining one could wait for this line for ever.
            if (slot.state === "live" || slot.state === "rejoining")
                failSlot(slot, error);
            else
                parkedFramesDropped++;
        }
        else if (cancelled.has(stream))
            dropCancelledFrame(stream);
        else if (!endedByName.has(stream)) {
            if (allowDynamicStreams)
                streamError(makeSlot({ stream: ownText(stream), afterSequence: 0 }), true, error);
            else
                reportOrThrow(stream, error);
        }
    }
    /**
     * True for a line that was sent before the sender read our last `open`. Within one run the sequence tells.
     * A line of another run, for example of the one that the stream left, can also stand exactly where the answer
     * is due, and nothing on it says which one it is. Drop it and send `open` again: the sender repeats an answer,
     * but not an old line.
     */
    function isStale(slot, line) {
        const { lane, left } = slot;
        const { notice, sequence, epoch } = line;
        if (notice !== undefined)
            return isStaleNotice(lane, notice);
        const known = left !== undefined && epoch === left.epoch;
        // A stream can leave a run before its first event. Then `left` has no name for it, but our own epoch tells.
        const foreign = epoch !== lane.epoch && (known || lane.epoch !== undefined);
        const next = lane.sequence + 1;
        // An ended log answers with its last event once more.
        if (sequence !== next && (sequence !== next - 1 || line.end === undefined))
            return foreign || sequence > next;
        // While a stream waits here it holds no parts, so a later part belongs to a value that it dropped.
        if (!foreign && (sequence !== next || line.part === undefined || line.part === 1))
            return false;
        // Without onRequest nobody asks again. A run that we do not know must then fail, not wait for ever.
        if (slot.asked || (foreign && !known && onRequest === undefined)) {
            slot.left = undefined;
            return false;
        }
        slot.asked = true;
        request(openRequest(slot));
        return true;
    }
    function isStaleNotice(lane, notice) {
        if (notice.kind !== "expired")
            return false;
        if (notice.requested !== lane.sequence)
            return true;
        // The reason "epoch" says that the request named another run than the log has. So a notice where the
        // reason and our epoch do not agree answers an earlier request.
        if (notice.reason === undefined)
            return false;
        if (lane.epoch === undefined)
            return notice.reason === "epoch";
        return (notice.reason === "epoch") === (notice.epoch === lane.epoch);
    }
    function processLines(final, bytes, onFrame) {
        checkSignal();
        if (processing)
            throw new ChatProtocolError("Reentrant multiplexer push is not allowed");
        if (closed || finished || scanner === undefined)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        const line = scanner;
        processing = true;
        let accepted = 0;
        let queuedInput = false;
        try {
            if (!final) {
                line.enqueue(bytes);
                queuedInput = bytes.byteLength > 0;
                if (queuedInput)
                    heard = true;
            }
            while (!closed && !finished) {
                if (stashed)
                    stashed = false;
                else {
                    try {
                        if (!line.next(final))
                            break;
                    }
                    catch (err) {
                        if (!isolate || !line.stream || !(err instanceof ChatProtocolError) || err.code !== "INVALID_FRAME")
                            throw err;
                        badLine(line, err);
                        continue;
                    }
                }
                if (signal !== undefined)
                    checkSignal();
                const { sequence, cursor: rawCursor, epoch, end, part, bytes: lineBytes } = line;
                let slot = findSlot(line.stream);
                let isNewSlot = false;
                if (slot === undefined) {
                    slot = unknownStream(line);
                    if (slot === undefined)
                        continue;
                    isNewSlot = true;
                }
                const { stream, lane } = slot;
                if (slot.state !== "live" && (slot.state !== "rejoining" || isStale(slot, line))) {
                    parkedFramesDropped++;
                    continue;
                }
                const epochBeforeParse = slotMutationEpoch;
                let next;
                let parsed;
                let held = false;
                try {
                    if (line.notice !== undefined)
                        throw noticeError(stream, line.notice);
                    next = checkFrame(lane, line);
                    if (next === -1) {
                        slot.duplicatesSuppressed++;
                        totalDuplicatesSuppressed++;
                        // A repeated last event tells a reader at the end that nothing follows.
                        if (lane.end !== undefined && slot.qCount === 0) {
                            finishSlot(slot, lane.epoch ?? (epoch && ownText(epoch)));
                            rejoinWaiting();
                        }
                        continue;
                    }
                    const value = lane.heldBytes + lineBytes;
                    if (slot.qCount >= maxQueuedFramesPerStream) {
                        if (isolate) {
                            park(slot, lineBytes, part, line.parts);
                            continue;
                        }
                        stashed = !onStreamError;
                        throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT");
                    }
                    // With isolate, a stream may use as much as it leaves free, so there is always room for another one.
                    const own = isolate ? slot.queuedBytes + lane.heldBytes : 0;
                    if (slot.queuedBytes + value > slotByteLimit || own + queuedBytes + heldBytes + lineBytes > byteLimit) {
                        if (isolate) {
                            if (isNewSlot)
                                addSlot(slot);
                            park(slot, lineBytes, part, line.parts);
                            continue;
                        }
                        stashed = !onStreamError && value <= slotByteLimit && value <= byteLimit;
                        throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                    }
                    const payload = part === undefined ? line.data : payloadOf(lane, line, lineBytes, valueByteLimit);
                    if (payload === HELD)
                        held = true;
                    else {
                        parsing = true;
                        try {
                            parsed = parse(payload, stream);
                        }
                        finally {
                            parsing = false;
                            if (deferredRequests.length > 0)
                                requestAll(deferredRequests.splice(0), request);
                        }
                    }
                }
                catch (err) {
                    if (signal?.aborted)
                        throw err;
                    if (isolate && closed)
                        throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
                    if (slot.cancellation) {
                        dropCancelledFrame(stream);
                        continue;
                    }
                    if (slot.lane !== lane) {
                        parkedFramesDropped++;
                        continue;
                    }
                    if (isolate && !slot.active) {
                        reportOrThrow(stream, err);
                        continue;
                    }
                    streamError(slot, isNewSlot, err);
                    continue;
                }
                // Re-verify open state, signal, slot identity, and capacity after user `parse` callback.
                if (signal !== undefined)
                    checkSignal();
                if (slotMutationEpoch !== epochBeforeParse || isNewSlot) {
                    if (closed)
                        throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
                    if (slot.cancellation || (isNewSlot && cancelled.has(stream))) {
                        dropCancelledFrame(stream);
                        continue;
                    }
                    const currentSlot = slots.get(stream);
                    if (isNewSlot) {
                        if (currentSlot !== undefined) {
                            reportOrThrow(stream, new ChatProtocolError("Stream state changed during parse"));
                            continue;
                        }
                        if (slots.size >= maxStreams) {
                            reportOrThrow(stream, new ChatProtocolError("Too many streams", "STREAM_LIMIT"));
                            continue;
                        }
                        addSlot(slot);
                    }
                    else if (currentSlot !== slot || !slot.active) {
                        reportOrThrow(stream, new ChatProtocolError("Stream state changed during parse"));
                        continue;
                    }
                    else if (slot.lane !== lane) {
                        // parse() called resync(), so this line belongs to the old position.
                        parkedFramesDropped++;
                        continue;
                    }
                }
                const heldBefore = lane.heldBytes;
                const newEpoch = epoch !== undefined && lane.epoch === undefined;
                advance(lane, line, next);
                if (newEpoch)
                    lane.epoch = ownText(epoch);
                if (part !== undefined)
                    heldBytes += lane.heldBytes - heldBefore;
                if (slot.state === "rejoining") {
                    setState(slot, "live");
                    slot.left = undefined;
                }
                if (held) {
                    notePeak(slot);
                    sendWindow(slot);
                    continue;
                }
                // A stream with undelivered events stays in order: its next events wait for drain() too.
                const direct = onFrame !== undefined && (!isolate || slot.unreadOffset === slot.qCount);
                const entryBytes = heldBefore + lineBytes;
                const target = slot;
                const entry = new Entry(stream, makeFrame(stream, sequence, rawCursor, lane.epoch, end, parsed), () => ackEntry(target, entry), lane, entryBytes, direct ? DELIVERED : WAITING);
                if (part !== undefined)
                    entry.frame.parts = part;
                enqueueSlot(slot, entry, entryBytes);
                slot.framesDelivered++;
                totalFramesDelivered++;
                accepted++;
                if (slot.needBytes !== 0) {
                    slot.needBytes = slot.valueBytes = 0;
                    if (resending === slot) {
                        resending = undefined;
                        rejoinBelow = Infinity;
                        rejoinWaiting();
                    }
                }
                if (!direct)
                    readySlots.add(slot);
                else {
                    if (slot.unreadOffset === slot.qCount - 1)
                        slot.unreadOffset = slot.qCount;
                    if (signal !== undefined)
                        checkSignal();
                    if (!isolate)
                        onFrame(entry);
                    else {
                        try {
                            onFrame(entry);
                        }
                        catch (err) {
                            if (signal !== undefined)
                                checkSignal();
                            if (slot.active && slot.lane === lane && Entry.state(entry) !== ACKED) {
                                Entry.setState(entry, WAITING);
                                slot.unreadOffset = Math.min(slot.unreadOffset, slot.qCount - 1);
                                readySlots.add(slot);
                            }
                            onStreamError(stream, asError(err));
                        }
                    }
                    if (signal !== undefined)
                        checkSignal();
                }
            }
            if (signal !== undefined)
                checkSignal();
            if (final) {
                finished = true;
                releaseDecoder();
            }
            return accepted;
        }
        catch (err) {
            if (closed || signal?.aborted || isTerminalMultiplexerError(err)) {
                finished = true;
                releaseDecoder();
            }
            else if (queuedInput) {
                // The caller may reuse its buffer as soon as this call ends.
                line.detach();
            }
            throw err;
        }
        finally {
            processing = false;
            if (closed) {
                finished = true;
                releaseDecoder();
            }
        }
    }
    function push(bytes, onFrame) {
        return processLines(false, bytes, onFrame);
    }
    function finish(onFrame) {
        return processLines(true, undefined, onFrame);
    }
    function reconnect() {
        checkSignal();
        if (closed)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        if (processing)
            throw new ChatProtocolError("Reentrant multiplexer reconnect is not allowed");
        releaseDecoder();
        scanner = new FrameScanner(maxBytes, maxPendingBytes);
        finished = false;
        attachMuxSignal();
        // The old connection is gone, and a request that brought a large value again went with it.
        resending = undefined;
        rejoinBelow = Infinity;
        let total = queuedBytes + heldBytes;
        const open = [];
        for (const slot of slots.values()) {
            if (slot.state === "failed")
                continue;
            if (slot.state === "parked") {
                if (!waiting.has(slot) || total > rejoinLimit(slot) || !rejoin(slot))
                    continue;
                total += slot.needBytes;
            }
            setState(slot, "live");
            slot.left = undefined;
            // A stream that waits only for its last acknowledgements needs nothing more.
            if (slot.lane.end === undefined)
                open.push(slot);
        }
        const rank = (slot) => PRIORITIES.indexOf(slot.priority ?? "normal");
        const requests = [];
        for (const [stream, returned] of newCancels) {
            if (returned && heard)
                newCancels.delete(stream);
            else {
                newCancels.set(stream, true);
                requests.push({ type: "cancel", stream });
            }
        }
        heard = false;
        for (const slot of open.sort((a, b) => rank(a) - rank(b)))
            requests.push(openRequest(slot));
        return requests;
    }
    function resync(cursor) {
        checkSignal();
        if (closed)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        const lane = createLane(cursor);
        const slot = slots.get(lane.stream);
        if (!slot?.active)
            throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM");
        dropParts(slot);
        clearQueue(slot);
        slotMutationEpoch++;
        // Without an epoch and without one event since the last resync(), the run before it still counts.
        if (slot.left === undefined || slot.lane.epoch !== undefined)
            slot.left = { epoch: slot.lane.epoch };
        slot.lane = lane;
        setState(slot, "rejoining");
        slot.needBytes = slot.valueBytes = 0;
        slot.committedSeq = lane.sequence;
        slot.committedCursor = lane.cursor;
        slot.committedEpoch = lane.epoch;
        try {
            request(openRequest(slot));
        }
        finally {
            rejoinWaiting();
        }
    }
    function ready() {
        return Array.from(readySlots, slot => slot.stream);
    }
    function drain(stream) {
        checkSignal();
        if (closed)
            return [];
        const slot = slots.get(stream);
        if (!slot || !slot.active || slot.unreadOffset >= slot.qCount)
            return [];
        const out = [];
        const cap = slot.queue.length;
        for (let i = slot.unreadOffset; i < slot.qCount; i++) {
            const entry = slot.queue[(slot.qHead + i) % cap];
            if (Entry.state(entry) === WAITING) {
                Entry.setState(entry, DELIVERED);
                out.push(entry);
            }
        }
        slot.unreadOffset = slot.qCount;
        readySlots.delete(slot);
        return out;
    }
    function ack(stream, sequence) {
        checkSignal();
        const slot = slots.get(stream);
        if (!slot && isCancelled(stream))
            throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED");
        if (!slot) {
            const past = endedByName.get(stream);
            if (past && sequence === past.cursor.afterSequence)
                return { ...past.cursor };
            throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM");
        }
        if (sequence !== undefined) {
            if (!Number.isSafeInteger(sequence) || sequence < 1) {
                throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE");
            }
            if (sequence === slot.committedSeq)
                return cursor(stream);
            if (sequence < slot.committedSeq) {
                throw new ChatProtocolError("Sequence already acknowledged", "INVALID_ACK");
            }
            if (slot.qCount === 0 || Entry.sequence(slot.queue[slot.qHead]) !== sequence) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK");
            }
        }
        if (slot.qCount === 0) {
            throw new ChatProtocolError("No unacknowledged frames for stream", "INVALID_ACK");
        }
        const head = slot.queue[slot.qHead];
        if (Entry.state(head) === WAITING) {
            throw new ChatProtocolError("Expected frame to be delivered before acknowledgement", "INVALID_ACK");
        }
        return ackEntry(slot, head);
    }
    function close() {
        closed = true;
        finished = true;
        slotMutationEpoch++;
        releaseDecoder();
        for (const slot of slots.values())
            releaseSlot(slot);
        cancelled.clear();
        newCancels.clear();
        endedByName.clear();
        deferredRequests.length = 0;
    }
    function stats(stream) {
        if (stream !== undefined) {
            const slot = slots.get(stream);
            if (!slot)
                return undefined;
            return {
                stream: slot.stream,
                state: slot.state,
                framesDelivered: slot.framesDelivered,
                duplicatesSuppressed: slot.duplicatesSuppressed,
                queuedFrames: slot.qCount,
                queuedBytes: slot.queuedBytes,
                heldBytes: slot.lane.heldBytes,
                peakQueuedFrames: slot.peakQueuedFrames,
                peakQueuedBytes: slot.peakQueuedBytes,
                committedSequence: slot.committedSeq,
                deliveredSequence: slot.lane.sequence,
            };
        }
        return {
            activeStreams,
            totalStreamsCreated,
            framesDelivered: totalFramesDelivered,
            duplicatesSuppressed: totalDuplicatesSuppressed,
            bytesDecoded: closedBytesDecoded + (scanner ? scanner.decodedBytes : 0),
            bufferedBytes: scanner ? scanner.bufferedBytes + (stashed ? scanner.bytes : 0) : 0,
            peakActiveStreams,
            queuedBytes,
            heldBytes,
            peakQueuedBytes,
            parkedStreams: counts.parked,
            parkedFramesDropped,
            endedStreams,
            failedStreams: counts.failed,
            cancelledStreams,
            cancelledFramesDropped,
            peakQueuedFrames,
        };
    }
    return {
        register,
        cancel,
        isCancelled,
        unregister,
        cursor,
        cursors,
        push,
        finish,
        drain,
        ready,
        ack,
        reconnect,
        resync,
        ended,
        close,
        stats,
    };
}
