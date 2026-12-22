import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
import { checkNextSequence } from "./sequence.js";
import { checkpointCursor, decodeFrameLine, isBlankLine, } from "./wire.js";
export const DEFAULT_MAX_STREAMS = 1024;
export const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64;
/**
 * Demultiplex N concurrent independent resumable streams over a single NDJSON
 * byte transport with isolated cursors, bounded per-stream queues, and O(1)
 * stream routing.
 */
export function createStreamMultiplexer(options) {
    if (!options || typeof options !== "object" || typeof options.parse !== "function") {
        throw new ChatProtocolError("Invalid multiplexer options");
    }
    const { parse, maxStreams = DEFAULT_MAX_STREAMS, maxQueuedFramesPerStream = DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM, maxQueuedBytesPerStream, maxBytes, maxPendingBytes, allowDynamicStreams = true, cursors: initialCursors, onStreamError, signal, } = options;
    signal?.throwIfAborted();
    if (!Number.isSafeInteger(maxStreams) || maxStreams < 1) {
        throw new ChatProtocolError("Invalid maxStreams limit");
    }
    if (!Number.isSafeInteger(maxQueuedFramesPerStream) || maxQueuedFramesPerStream < 1) {
        throw new ChatProtocolError("Invalid per-stream frame queue limit");
    }
    if (maxQueuedBytesPerStream !== undefined &&
        (!Number.isSafeInteger(maxQueuedBytesPerStream) || maxQueuedBytesPerStream < 1)) {
        throw new ChatProtocolError("Invalid per-stream byte queue limit");
    }
    const decoder = new ChatNdjsonDecoder(maxBytes, maxPendingBytes);
    const slots = new Map();
    let finished = false;
    let closed = false;
    let totalStreamsCreated = 0;
    let totalFramesDelivered = 0;
    let totalDuplicatesSuppressed = 0;
    let peakActiveStreams = 0;
    let peakQueuedFrames = 0;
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
    function register(cursor) {
        signal?.throwIfAborted();
        if (closed)
            throw new ChatProtocolError("Multiplexer closed");
        const checked = checkpointCursor(cursor);
        if (slots.has(checked.stream)) {
            throw new ChatProtocolError("Stream already registered");
        }
        if (slots.size >= maxStreams) {
            throw new ChatProtocolError("Too many streams");
        }
        slots.set(checked.stream, makeSlot(checked));
        totalStreamsCreated++;
        if (slots.size > peakActiveStreams)
            peakActiveStreams = slots.size;
    }
    if (initialCursors !== undefined) {
        for (const c of initialCursors)
            register(c);
    }
    function unregister(stream) {
        const slot = slots.get(stream);
        if (!slot)
            return false;
        slot.active = false;
        slot.queue.fill(undefined);
        slot.qCount = 0;
        slot.queuedBytes = 0;
        return slots.delete(stream);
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
        if (seq > slot.committedSeq) {
            signal?.throwIfAborted();
            if (closed || !slot.active || seq !== slot.committedSeq + 1 || slot.qCount === 0) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream");
            }
            const headEntry = slot.queue[slot.qHead];
            slot.queue[slot.qHead] = undefined;
            slot.qHead = (slot.qHead + 1) % slot.queue.length;
            slot.qCount--;
            if (slot.unreadOffset > 0)
                slot.unreadOffset--;
            slot.queuedBytes -= headEntry.bytes;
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
        signal?.throwIfAborted();
        if (closed || finished)
            throw new ChatProtocolError("Multiplexer closed");
        let accepted = 0;
        const handleLine = (line) => {
            if (isBlankLine(line))
                return;
            signal?.throwIfAborted();
            const lineBytes = decoder.lastLineBytes;
            const raw = decodeFrameLine(line);
            const { stream, sequence, cursor: rawCursor, data } = raw;
            let slot = slots.get(stream);
            let isNewSlot = false;
            if (!slot) {
                if (!allowDynamicStreams) {
                    const err = new ChatProtocolError("Unknown stream");
                    if (onStreamError) {
                        onStreamError(stream, err);
                        return;
                    }
                    throw err;
                }
                if (slots.size >= maxStreams) {
                    const err = new ChatProtocolError("Too many streams");
                    if (onStreamError) {
                        onStreamError(stream, err);
                        return;
                    }
                    throw err;
                }
                isNewSlot = true;
            }
            const prevSeq = slot ? slot.deliveredSeq : 0;
            const prevCursor = slot ? slot.deliveredCursor : undefined;
            let effectiveCursor;
            let parsed;
            try {
                effectiveCursor = checkNextSequence(sequence, rawCursor, prevSeq, prevCursor);
                if (effectiveCursor === -1) {
                    if (slot)
                        slot.duplicatesSuppressed++;
                    totalDuplicatesSuppressed++;
                    return;
                }
                if (slot) {
                    if (slot.qCount >= maxQueuedFramesPerStream) {
                        throw new ChatProtocolError("Too many unacknowledged frames");
                    }
                    if (maxQueuedBytesPerStream !== undefined &&
                        slot.queuedBytes + lineBytes > maxQueuedBytesPerStream) {
                        throw new ChatProtocolError("Too many unacknowledged bytes");
                    }
                }
                else if (maxQueuedBytesPerStream !== undefined && lineBytes > maxQueuedBytesPerStream) {
                    throw new ChatProtocolError("Too many unacknowledged bytes");
                }
                parsed = parse(data, stream);
            }
            catch (err) {
                if (onStreamError) {
                    onStreamError(stream, err instanceof Error ? err : new Error(String(err)));
                    return;
                }
                throw err;
            }
            if (isNewSlot) {
                slot = makeSlot({ stream, afterSequence: 0 });
                slots.set(stream, slot);
                totalStreamsCreated++;
                if (slots.size > peakActiveStreams)
                    peakActiveStreams = slots.size;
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
                signal?.throwIfAborted();
                onFrame(delivery);
            }
        };
        finished = true;
        if (final) {
            decoder.finishEach(handleLine);
        }
        else {
            decoder.pushEach(bytes, handleLine);
            finished = false;
        }
        return accepted;
    }
    function push(bytes, onFrame) {
        return processLines(false, bytes, onFrame);
    }
    function finish(onFrame) {
        return processLines(true, undefined, onFrame);
    }
    function drain(stream) {
        signal?.throwIfAborted();
        const slot = slots.get(stream);
        if (!slot || slot.unreadOffset >= slot.qCount)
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
        signal?.throwIfAborted();
        const slot = slots.get(stream);
        if (!slot)
            throw new ChatProtocolError("Unknown stream");
        if (sequence !== undefined) {
            if (!Number.isSafeInteger(sequence) || sequence < 1) {
                throw new ChatProtocolError("Invalid sequence");
            }
            if (sequence === slot.committedSeq) {
                return formatCursor(slot.stream, slot.committedSeq, slot.committedCursor);
            }
            if (sequence < slot.committedSeq) {
                throw new ChatProtocolError("Sequence already acknowledged");
            }
            if (slot.qCount === 0 || slot.queue[slot.qHead].seq !== sequence) {
                throw new ChatProtocolError("Expected in-order acknowledgement on an open stream");
            }
        }
        if (slot.qCount === 0) {
            throw new ChatProtocolError("No unacknowledged frames for stream");
        }
        const head = slot.queue[slot.qHead];
        return ackEntry(slot, head.seq, head.nextCursor);
    }
    function close() {
        closed = true;
        finished = true;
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
        return {
            activeStreams: slots.size,
            totalStreamsCreated,
            framesDelivered: totalFramesDelivered,
            duplicatesSuppressed: totalDuplicatesSuppressed,
            bytesDecoded: decoder.decodedBytes,
            bufferedBytes: decoder.bufferedBytes,
            peakActiveStreams,
            peakQueuedFrames,
        };
    }
    return {
        register,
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
