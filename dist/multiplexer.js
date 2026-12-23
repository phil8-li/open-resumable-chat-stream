import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
import { checkNextSequence } from "./sequence.js";
import { checkpointCursor, decodeFrameLine, isBlankLine, } from "./wire.js";
export const DEFAULT_MAX_STREAMS = 1024;
export const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64;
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
/**
 * Demultiplex N concurrent independent resumable streams over a single NDJSON
 * byte transport with isolated cursors, bounded per-stream queues, and O(1)
 * stream routing.
 */
export function createStreamMultiplexer(options) {
    if (!options || typeof options !== "object" || typeof options.parse !== "function") {
        throw new ChatProtocolError("Invalid multiplexer options", "INVALID_OPTIONS");
    }
    const { parse, maxStreams = DEFAULT_MAX_STREAMS, maxCancelledStreams = Math.max(maxStreams * 4, 4096), onDiagnostic, maxQueuedFramesPerStream = DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM, maxQueuedBytesPerStream, maxBytes, maxPendingBytes, allowDynamicStreams = true, cursors: initialCursors, onStreamError, signal, } = options;
    signal?.throwIfAborted();
    if (!Number.isSafeInteger(maxStreams) || maxStreams < 1) {
        throw new ChatProtocolError("Invalid maxStreams limit", "INVALID_OPTIONS");
    }
    if (!Number.isSafeInteger(maxCancelledStreams) || maxCancelledStreams < 1) {
        throw new ChatProtocolError("Invalid maxCancelledStreams limit", "INVALID_OPTIONS");
    }
    if (!Number.isSafeInteger(maxQueuedFramesPerStream) || maxQueuedFramesPerStream < 1) {
        throw new ChatProtocolError("Invalid per-stream frame queue limit", "INVALID_OPTIONS");
    }
    if (maxQueuedBytesPerStream !== undefined &&
        (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)) {
        throw new ChatProtocolError("Invalid per-stream byte queue limit", "INVALID_OPTIONS");
    }
    let decoder = new ChatNdjsonDecoder(maxBytes, maxPendingBytes);
    let deferredLine;
    let deferredLineBytes = 0;
    let closedBytesDecoded = 0;
    const slots = new Map();
    let finished = false;
    let closed = false;
    let processing = false;
    let totalStreamsCreated = 0;
    let totalFramesDelivered = 0;
    let totalDuplicatesSuppressed = 0;
    let peakActiveStreams = 0;
    let peakQueuedFrames = 0;
    let queuedBytes = 0;
    let peakQueuedBytes = 0;
    let cancelledStreams = 0;
    let cancelledFramesDropped = 0;
    let slotMutationEpoch = 0;
    const cancelled = new Set();
    let detachMuxSignal;
    function emit(type, stream) {
        try {
            onDiagnostic?.({ type, stream });
        }
        catch { /* observer only */ }
    }
    function dropCancelledFrame(stream) {
        cancelledFramesDropped++;
        emit("cancelled_frame_dropped", stream);
    }
    function releaseDecoder() {
        deferredLine = undefined;
        deferredLineBytes = 0;
        detachMuxSignal?.();
        if (decoder !== undefined) {
            closedBytesDecoded = decoder.decodedBytes;
            decoder = undefined;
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
    function makeSlot(cursor) {
        const checked = checkpointCursor(cursor);
        const initialCap = Math.min(maxQueuedFramesPerStream, 16);
        return {
            stream: checked.stream,
            active: true,
            committedSeq: checked.afterSequence,
            committedCursor: checked.cursor,
            deliveredSeq: checked.afterSequence,
            deliveredCursor: checked.cursor,
            queue: new Array(initialCap),
            qHead: 0,
            qCount: 0,
            unreadOffset: 0,
            queuedBytes: 0,
            framesDelivered: 0,
            duplicatesSuppressed: 0,
            peakQueuedFrames: 0,
            peakQueuedBytes: 0,
        };
    }
    function register(cursor, options) {
        checkSignal();
        if (closed)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        const checked = checkpointCursor(cursor);
        if (slots.has(checked.stream)) {
            throw new ChatProtocolError("Stream already registered", "INVALID_OPTIONS");
        }
        if (slots.size >= maxStreams) {
            throw new ChatProtocolError("Too many streams", "STREAM_LIMIT");
        }
        const slot = makeSlot(checked);
        const local = options?.signal;
        cancelled.delete(slot.stream);
        slots.set(slot.stream, slot);
        slotMutationEpoch++;
        totalStreamsCreated++;
        if (slots.size > peakActiveStreams)
            peakActiveStreams = slots.size;
        if (local) {
            const onAbort = () => cancel(slot.stream, local.reason);
            if (local.aborted)
                onAbort();
            else {
                local.addEventListener("abort", onAbort, { once: true });
                slot.detach = () => local.removeEventListener("abort", onAbort);
            }
        }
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
        signal.addEventListener("abort", onMuxAbort, { once: true });
        detachMuxSignal = () => {
            signal.removeEventListener("abort", onMuxAbort);
            detachMuxSignal = undefined;
        };
    }
    function releaseSlot(slot) {
        slot.detach?.();
        slot.detach = undefined;
        queuedBytes -= slot.queuedBytes;
        slot.active = false;
        slot.queue.length = 0;
        slot.qHead = 0;
        slot.qCount = 0;
        slot.unreadOffset = 0;
        slot.queuedBytes = 0;
    }
    function unregister(stream) {
        const slot = slots.get(stream);
        if (!slot)
            return false;
        releaseSlot(slot);
        slotMutationEpoch++;
        return slots.delete(stream);
    }
    function cancel(stream, reason) {
        const slot = slots.get(stream);
        if (!slot?.active)
            return false;
        // Keep the reason only on the old delivery's slot, never in the tombstones.
        slot.cancellation = { reason };
        unregister(stream);
        if (cancelled.size >= maxCancelledStreams)
            cancelled.delete(cancelled.values().next().value);
        cancelled.add(stream);
        cancelledStreams++;
        emit("cancelled", stream);
        return true;
    }
    function isCancelled(stream) {
        return cancelled.has(stream);
    }
    function formatCursor(stream, seq, cur) {
        return cur === undefined ? { stream, afterSequence: seq } : { stream, afterSequence: seq, cursor: cur };
    }
    function cursor(stream) {
        const slot = slots.get(stream);
        if (!slot)
            return undefined;
        return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor);
    }
    function cursors() {
        const result = new Map();
        for (const [name, slot] of slots) {
            result.set(name, formatCursor(name, slot.committedSeq, slot.committedCursor));
        }
        return result;
    }
    function ackEntry(slot, seq, nextCursor) {
        if (slot.cancellation) {
            const { reason } = slot.cancellation;
            if (reason !== undefined)
                throw reason;
            throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED");
        }
        if (seq > slot.committedSeq) {
            signal?.throwIfAborted();
            if (closed || !slot.active || seq !== slot.committedSeq + 1 || slot.qCount === 0) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK");
            }
            const headEntry = slot.queue[slot.qHead];
            slot.queue[slot.qHead] = undefined;
            slot.qHead = (slot.qHead + 1) % slot.queue.length;
            slot.qCount--;
            if (slot.unreadOffset > 0)
                slot.unreadOffset--;
            slot.queuedBytes -= headEntry.bytes;
            queuedBytes -= headEntry.bytes;
            slot.committedSeq = seq;
            slot.committedCursor = nextCursor;
        }
        return formatCursor(slot.stream, seq, nextCursor);
    }
    function enqueueSlot(slot, entry) {
        if (slot.qCount === slot.queue.length && slot.queue.length < maxQueuedFramesPerStream) {
            const nextCap = Math.min(maxQueuedFramesPerStream, slot.queue.length * 2);
            const nextQueue = new Array(nextCap);
            const oldCap = slot.queue.length;
            for (let i = 0; i < slot.qCount; i++) {
                nextQueue[i] = slot.queue[(slot.qHead + i) % oldCap];
            }
            slot.queue = nextQueue;
            slot.qHead = 0;
        }
        const tail = (slot.qHead + slot.qCount) % slot.queue.length;
        slot.queue[tail] = entry;
        slot.qCount++;
        slot.queuedBytes += entry.bytes;
        queuedBytes += entry.bytes;
        if (queuedBytes > peakQueuedBytes)
            peakQueuedBytes = queuedBytes;
        if (slot.qCount > slot.peakQueuedFrames) {
            slot.peakQueuedFrames = slot.qCount;
            if (slot.qCount > peakQueuedFrames)
                peakQueuedFrames = slot.qCount;
        }
        if (slot.queuedBytes > slot.peakQueuedBytes) {
            slot.peakQueuedBytes = slot.queuedBytes;
        }
    }
    function processLines(final, bytes, onFrame) {
        checkSignal();
        if (processing)
            throw new ChatProtocolError("Reentrant multiplexer push is not allowed");
        if (closed || finished || decoder === undefined)
            throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
        const activeDecoder = decoder;
        processing = true;
        let accepted = 0;
        try {
            if (!final)
                activeDecoder.enqueue(bytes);
            while (!closed && !finished && decoder === activeDecoder) {
                let line;
                let lineBytes;
                if (deferredLine !== undefined) {
                    line = deferredLine;
                    lineBytes = deferredLineBytes;
                    deferredLine = undefined;
                    deferredLineBytes = 0;
                }
                else {
                    line = activeDecoder.nextLine(final);
                    if (line === undefined)
                        break;
                    lineBytes = activeDecoder.lastLineBytes;
                }
                if (isBlankLine(line))
                    continue;
                if (signal !== undefined)
                    checkSignal();
                if (closed)
                    break;
                const raw = decodeFrameLine(line);
                const { stream, sequence, cursor: rawCursor, data } = raw;
                let slot = slots.get(stream);
                let isNewSlot = false;
                if (!slot) {
                    if (cancelled.has(stream)) {
                        dropCancelledFrame(stream);
                        continue;
                    }
                    if (!allowDynamicStreams) {
                        const err = new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM");
                        if (onStreamError) {
                            onStreamError(stream, err);
                            continue;
                        }
                        throw err;
                    }
                    if (slots.size >= maxStreams) {
                        const err = new ChatProtocolError("Too many streams", "STREAM_LIMIT");
                        if (onStreamError) {
                            onStreamError(stream, err);
                            continue;
                        }
                        throw err;
                    }
                    isNewSlot = true;
                }
                const prevSeq = slot ? slot.deliveredSeq : 0;
                const prevCursor = slot ? slot.deliveredCursor : undefined;
                const epochBeforeParse = slotMutationEpoch;
                let effectiveCursor;
                let parsed;
                try {
                    effectiveCursor = checkNextSequence(sequence, rawCursor, prevSeq, prevCursor);
                    if (effectiveCursor === -1) {
                        if (slot)
                            slot.duplicatesSuppressed++;
                        totalDuplicatesSuppressed++;
                        continue;
                    }
                    if (slot) {
                        if (slot.qCount >= maxQueuedFramesPerStream) {
                            if (!onStreamError) {
                                deferredLine = line;
                                deferredLineBytes = lineBytes;
                            }
                            throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT");
                        }
                        if (maxQueuedBytesPerStream !== undefined &&
                            slot.queuedBytes + lineBytes > maxQueuedBytesPerStream) {
                            if (!onStreamError && lineBytes <= maxQueuedBytesPerStream) {
                                deferredLine = line;
                                deferredLineBytes = lineBytes;
                            }
                            throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                        }
                    }
                    else if (maxQueuedBytesPerStream !== undefined && lineBytes > maxQueuedBytesPerStream) {
                        throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                    }
                    parsed = parse(data, stream);
                }
                catch (err) {
                    if (signal?.aborted)
                        throw err;
                    if (slot?.cancellation) {
                        dropCancelledFrame(stream);
                        continue;
                    }
                    if (onStreamError) {
                        onStreamError(stream, err instanceof Error ? err : new Error(String(err)));
                        continue;
                    }
                    throw err;
                }
                // Re-verify open state, signal, slot identity, and capacity after user `parse` callback.
                if (signal !== undefined)
                    checkSignal();
                if (slotMutationEpoch !== epochBeforeParse || isNewSlot) {
                    if (closed)
                        throw new ChatProtocolError("Multiplexer closed", "READER_CLOSED");
                    if (slot?.cancellation || (isNewSlot && cancelled.has(stream))) {
                        dropCancelledFrame(stream);
                        continue;
                    }
                    const currentSlot = slots.get(stream);
                    if (isNewSlot) {
                        if (currentSlot !== undefined) {
                            const err = new ChatProtocolError("Stream state changed during parse");
                            if (onStreamError) {
                                onStreamError(stream, err);
                                continue;
                            }
                            throw err;
                        }
                        if (slots.size >= maxStreams) {
                            const err = new ChatProtocolError("Too many streams", "STREAM_LIMIT");
                            if (onStreamError) {
                                onStreamError(stream, err);
                                continue;
                            }
                            throw err;
                        }
                        slot = makeSlot({ stream, afterSequence: 0 });
                        slots.set(stream, slot);
                        slotMutationEpoch++;
                        totalStreamsCreated++;
                        if (slots.size > peakActiveStreams)
                            peakActiveStreams = slots.size;
                    }
                    else {
                        if (currentSlot !== slot || !slot.active) {
                            const err = new ChatProtocolError("Stream state changed during parse");
                            if (onStreamError) {
                                onStreamError(stream, err);
                                continue;
                            }
                            throw err;
                        }
                        if (slot.qCount >= maxQueuedFramesPerStream) {
                            const err = new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT");
                            if (onStreamError) {
                                onStreamError(stream, err);
                                continue;
                            }
                            deferredLine = line;
                            deferredLineBytes = lineBytes;
                            throw err;
                        }
                        if (maxQueuedBytesPerStream !== undefined &&
                            slot.queuedBytes + lineBytes > maxQueuedBytesPerStream) {
                            const err = new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT");
                            if (onStreamError) {
                                onStreamError(stream, err);
                                continue;
                            }
                            if (lineBytes <= maxQueuedBytesPerStream) {
                                deferredLine = line;
                                deferredLineBytes = lineBytes;
                            }
                            throw err;
                        }
                    }
                }
                const target = slot;
                const nextCursor = rawCursor !== undefined || target.deliveredCursor !== undefined
                    ? effectiveCursor
                    : undefined;
                const frame = rawCursor !== undefined
                    ? { stream, sequence, cursor: rawCursor, data: parsed }
                    : { stream, sequence, data: parsed };
                const delivery = {
                    stream,
                    frame,
                    ack: () => ackEntry(target, sequence, nextCursor),
                };
                const entry = {
                    seq: sequence,
                    nextCursor,
                    bytes: lineBytes,
                    delivered: onFrame !== undefined,
                    delivery,
                };
                target.deliveredSeq = sequence;
                target.deliveredCursor = nextCursor;
                enqueueSlot(target, entry);
                target.framesDelivered++;
                totalFramesDelivered++;
                accepted++;
                if (onFrame !== undefined) {
                    if (target.unreadOffset === target.qCount - 1)
                        target.unreadOffset = target.qCount;
                    if (signal !== undefined)
                        checkSignal();
                    onFrame(delivery);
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
            if (!entry.delivered) {
                entry.delivered = true;
                out.push(entry.delivery);
            }
        }
        slot.unreadOffset = slot.qCount;
        return out;
    }
    function ack(stream, sequence) {
        checkSignal();
        const slot = slots.get(stream);
        if (!slot && cancelled.has(stream))
            throw new ChatProtocolError("Stream cancelled", "STREAM_CANCELLED");
        if (!slot)
            throw new ChatProtocolError("Unknown stream", "UNKNOWN_STREAM");
        if (sequence !== undefined) {
            if (!Number.isSafeInteger(sequence) || sequence < 1) {
                throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE");
            }
            if (sequence === slot.committedSeq) {
                return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor);
            }
            if (sequence < slot.committedSeq) {
                throw new ChatProtocolError("Sequence already acknowledged", "INVALID_ACK");
            }
            if (slot.qCount === 0 || slot.queue[slot.qHead].seq !== sequence) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream", "INVALID_ACK");
            }
        }
        if (slot.qCount === 0) {
            throw new ChatProtocolError("No unacknowledged frames for stream", "INVALID_ACK");
        }
        const head = slot.queue[slot.qHead];
        if (!head.delivered) {
            throw new ChatProtocolError("Expected frame to be delivered before acknowledgement", "INVALID_ACK");
        }
        return ackEntry(slot, head.seq, head.nextCursor);
    }
    function close() {
        closed = true;
        finished = true;
        slotMutationEpoch++;
        releaseDecoder();
        for (const slot of slots.values())
            releaseSlot(slot);
        cancelled.clear();
    }
    function stats(stream) {
        if (stream !== undefined) {
            const slot = slots.get(stream);
            if (!slot)
                return undefined;
            return {
                stream: slot.stream,
                framesDelivered: slot.framesDelivered,
                duplicatesSuppressed: slot.duplicatesSuppressed,
                queuedFrames: slot.qCount,
                queuedBytes: slot.queuedBytes,
                peakQueuedFrames: slot.peakQueuedFrames,
                peakQueuedBytes: slot.peakQueuedBytes,
                committedSequence: slot.committedSeq,
                deliveredSequence: slot.deliveredSeq,
            };
        }
        let activeCount = 0;
        for (const slot of slots.values()) {
            if (slot.active)
                activeCount++;
        }
        return {
            activeStreams: activeCount,
            totalStreamsCreated,
            framesDelivered: totalFramesDelivered,
            duplicatesSuppressed: totalDuplicatesSuppressed,
            bytesDecoded: decoder ? decoder.decodedBytes : closedBytesDecoded,
            bufferedBytes: (decoder ? decoder.bufferedBytes : 0) + deferredLineBytes,
            peakActiveStreams,
            queuedBytes,
            peakQueuedBytes,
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
        ack,
        close,
        stats,
    };
}
