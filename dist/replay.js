import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js";
import { registerReplayMeta, splitValue } from "./parts.js";
import { checkNextSequence, IncompleteChatStreamError, ReplayWindowExpiredError, } from "./sequence.js";
import { checkpointCursor, decodeFrameLine, decodeWireLine, encodeLineUtf8, encodeValidatedPrimitiveFrame, isBlankLine, isEpoch, isStreamEnd, serializeValidatedObjectFrame, } from "./wire.js";
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const REPLAY_DECODE_SCRATCH_BYTES = 65536;
const MIN_REPLAY_MAX_FRAME_BYTES = 1024;
let replayDecodeScratch;
export const DEFAULT_REPLAY_MAX_FRAMES = 1024;
function countPositiveIntDigits(n) {
    if (n < 10)
        return 1;
    if (n < 100)
        return 2;
    if (n < 1000)
        return 3;
    if (n < 10000)
        return 4;
    if (n < 100000)
        return 5;
    if (n < 1000000)
        return 6;
    if (n < 10000000)
        return 7;
    if (n < 100000000)
        return 8;
    if (n < 1000000000)
        return 9;
    return String(n).length;
}
function quoteJsonStringFast(str) {
    const len = str.length;
    for (let i = 0; i < len; i++) {
        const c = str.charCodeAt(i);
        if (c < 0x20 || c === 0x22 || c === 0x5c || (c >= 0xd800 && c <= 0xdfff)) {
            return JSON.stringify(str);
        }
    }
    return `"${str}"`;
}
function primitiveToJson(data) {
    if (typeof data === "string")
        return quoteJsonStringFast(data);
    if (typeof data === "number")
        return Number.isFinite(data) ? (data === 0 ? "0" : String(data)) : "null";
    if (data === true)
        return "true";
    if (data === false)
        return "false";
    return "null";
}
function decodeStoredLine(encoded) {
    const line = UTF8_DECODER.decode(encoded.subarray(0, encoded.byteLength - 1));
    return decodeFrameLine(line);
}
function decodeJoinedPartsFrame(partLines, stream, lastSequence, cursor, epoch, end) {
    const pieces = new Array(partLines.length);
    for (let i = 0; i < partLines.length; i++) {
        const raw = partLines[i];
        const line = UTF8_DECODER.decode(raw.subarray(0, raw.byteLength - 1));
        const decoded = decodeWireLine(line);
        pieces[i] = decoded.data;
    }
    const data = JSON.parse(pieces.join(""));
    return {
        stream,
        sequence: lastSequence,
        ...(cursor !== undefined && { cursor }),
        ...(epoch !== undefined && { epoch }),
        ...(end !== undefined && { end }),
        data,
    };
}
function concatLines(lines, totalBytes) {
    const out = new Uint8Array(totalBytes);
    let offset = 0;
    for (let i = 0; i < lines.length; i++) {
        out.set(lines[i], offset);
        offset += lines[i].byteLength;
    }
    return out;
}
function makeLazyReplayEntry(encoded) {
    let cachedFrame;
    let hasFrame = false;
    let cachedCopy;
    let hasCopy = false;
    return {
        get frame() {
            if (!hasFrame) {
                hasFrame = true;
                cachedFrame = decodeStoredLine(encoded);
            }
            return cachedFrame;
        },
        set frame(value) {
            hasFrame = true;
            cachedFrame = value;
        },
        get encoded() {
            if (!hasCopy) {
                hasCopy = true;
                cachedCopy = encoded.slice();
            }
            return cachedCopy;
        },
        set encoded(value) {
            hasCopy = true;
            cachedCopy = value;
        },
        bytes: encoded.byteLength,
    };
}
function makeLazyPartsEntry(parts, totalBytes, stream, lastSeq, cursor, epoch, end) {
    let cachedFrame;
    let hasFrame = false;
    let cachedCopy;
    let hasCopy = false;
    return {
        get frame() {
            if (!hasFrame) {
                hasFrame = true;
                cachedFrame = decodeJoinedPartsFrame(parts, stream, lastSeq, cursor, epoch, end);
            }
            return cachedFrame;
        },
        set frame(value) {
            hasFrame = true;
            cachedFrame = value;
        },
        get encoded() {
            if (!hasCopy) {
                hasCopy = true;
                cachedCopy = concatLines(parts, totalBytes);
            }
            return cachedCopy;
        },
        set encoded(value) {
            hasCopy = true;
            cachedCopy = value;
        },
        bytes: totalBytes,
    };
}
/**
 * Bounded O(1) circular ring-buffer replay log for a single stream.
 * Retains only private pre-encoded NDJSON bytes and returns detached decoded
 * snapshots and byte copies so host mutations never corrupt retained history.
 */
export function createReplayBuffer(options) {
    if (!options || typeof options !== "object" || typeof options.stream !== "string" || !options.stream) {
        throw new ChatProtocolError("Invalid replay buffer stream", "INVALID_OPTIONS");
    }
    const { stream, maxFrames = DEFAULT_REPLAY_MAX_FRAMES, maxBytes, epoch, after, maxFrameBytes } = options;
    // Without an epoch the log behaves as in 0.1.0, which had no such limit.
    const { maxValueBytes = epoch === undefined ? Infinity : CHAT_STREAM_MAX_FRAME_BYTES } = options;
    if (!Number.isSafeInteger(maxFrames) || maxFrames < 1) {
        throw new ChatProtocolError("Invalid replay buffer maxFrames", "INVALID_OPTIONS");
    }
    if (maxBytes !== undefined && (!Number.isSafeInteger(maxBytes) || maxBytes < 1)) {
        throw new ChatProtocolError("Invalid replay buffer maxBytes", "INVALID_OPTIONS");
    }
    if (epoch !== undefined && !isEpoch(epoch)) {
        throw new ChatProtocolError("Invalid replay buffer epoch", "INVALID_OPTIONS");
    }
    if (maxFrameBytes !== undefined &&
        (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < MIN_REPLAY_MAX_FRAME_BYTES)) {
        throw new ChatProtocolError("Invalid replay buffer maxFrameBytes", "INVALID_OPTIONS");
    }
    if (maxValueBytes !== Infinity && (!Number.isSafeInteger(maxValueBytes) || maxValueBytes < 1)) {
        throw new ChatProtocolError("Invalid replay buffer maxValueBytes", "INVALID_OPTIONS");
    }
    let initialAfter = 0;
    let initialCursor = undefined;
    let hasExplicitAfter = false;
    if (after !== undefined) {
        hasExplicitAfter = true;
        if (typeof after === "number") {
            if (!Number.isSafeInteger(after) || after < 0) {
                throw new ChatProtocolError("Invalid replay buffer after position", "INVALID_OPTIONS");
            }
            initialAfter = after;
        }
        else if (typeof after === "object" && after !== null) {
            let checked;
            try {
                checked = checkpointCursor(after);
            }
            catch {
                throw new ChatProtocolError("Invalid replay buffer after cursor", "INVALID_OPTIONS");
            }
            if (checked.stream !== stream) {
                throw new ChatProtocolError("Replay buffer after cursor stream mismatch", "INVALID_OPTIONS");
            }
            if (checked.epoch !== undefined && checked.epoch !== epoch) {
                throw new ChatProtocolError("Replay buffer after cursor epoch mismatch", "INVALID_OPTIONS");
            }
            initialAfter = checked.afterSequence;
            initialCursor = checked.cursor;
        }
        else {
            throw new ChatProtocolError("Invalid replay buffer after position", "INVALID_OPTIONS");
        }
    }
    const streamPrefixStr = `{"stream":${quoteJsonStringFast(stream)},"sequence":`;
    const epochSuffixStr = epoch !== undefined ? `,"epoch":"${epoch}"` : "";
    let slots = new Array(Math.min(maxFrames, 64));
    let slotPart = undefined;
    let slotParts = undefined;
    let head = 0;
    let count = 0;
    let totalBytes = 0;
    let latestSeq = initialAfter;
    let lastCursor = initialCursor;
    let evictedThrough = initialAfter;
    let totalAppended = 0;
    let totalEvicted = 0;
    let peakFrames = 0;
    let peakBytes = 0;
    let endedReason = undefined;
    let endedLine = undefined;
    let appending = false;
    let listeners = undefined;
    const meta = { latest: latestSeq, evicted: evictedThrough };
    function ensurePartTracking() {
        if (slotPart === undefined) {
            slotPart = new Array(slots.length).fill(0);
            slotParts = new Array(slots.length).fill(0);
        }
    }
    function evictOneSlot() {
        const oldest = slots[head];
        slots[head] = undefined;
        if (slotPart !== undefined) {
            slotPart[head] = 0;
            slotParts[head] = 0;
        }
        head = (head + 1) % slots.length;
        count--;
        totalEvicted++;
        evictedThrough++;
        if (oldest !== undefined)
            totalBytes -= oldest.byteLength;
    }
    function evictOldest() {
        if (slotPart === undefined) {
            const oldest = slots[head];
            slots[head] = undefined;
            head = (head + 1) % slots.length;
            count--;
            totalEvicted++;
            evictedThrough++;
            if (oldest !== undefined)
                totalBytes -= oldest.byteLength;
            return;
        }
        if (slotPart[head] === 1) {
            const span = Math.min(slotParts[head], count);
            for (let i = 0; i < span; i++)
                evictOneSlot();
            return;
        }
        evictOneSlot();
    }
    function growIfNeeded(needed = 1) {
        if (count + needed <= slots.length || slots.length >= maxFrames)
            return;
        let nextCap = slots.length;
        while (nextCap < count + needed && nextCap < maxFrames) {
            nextCap = Math.min(maxFrames, nextCap * 2);
        }
        const nextSlots = new Array(nextCap);
        const oldCap = slots.length;
        for (let i = 0; i < count; i++) {
            nextSlots[i] = slots[(head + i) % oldCap];
        }
        if (slotPart !== undefined) {
            const nextPart = new Array(nextCap).fill(0);
            const nextParts = new Array(nextCap).fill(0);
            for (let i = 0; i < count; i++) {
                const oldIdx = (head + i) % oldCap;
                nextPart[i] = slotPart[oldIdx];
                nextParts[i] = slotParts[oldIdx];
            }
            slotPart = nextPart;
            slotParts = nextParts;
        }
        slots = nextSlots;
        head = 0;
    }
    function notifyListeners() {
        if (listeners === undefined || listeners.size === 0)
            return;
        if (listeners.size === 1) {
            const record = listeners.values().next().value;
            if (record.active) {
                try {
                    record.fn();
                }
                catch {
                    // A failing listener must not disturb the append or other listeners.
                }
            }
            return;
        }
        const snapshot = Array.from(listeners);
        for (let i = 0; i < snapshot.length; i++) {
            const record = snapshot[i];
            if (!record.active)
                continue;
            try {
                record.fn();
            }
            catch {
                // A failing listener must not disturb the append or other listeners.
            }
        }
    }
    function serializeWithOptionalFields(nextSeq, cursor, endReason, data, isPrimitive) {
        if (isPrimitive) {
            const prim = data;
            const dataJson = primitiveToJson(prim);
            let line = `${streamPrefixStr}${nextSeq}`;
            if (cursor !== undefined)
                line += `,"cursor":${cursor}`;
            if (epochSuffixStr)
                line += epochSuffixStr;
            if (endReason !== undefined)
                line += `,"end":"${endReason}"`;
            line += `,"data":${dataJson}}`;
            return { encoded: encodeLineUtf8(line), dataJson };
        }
        if (typeof data === "object" && data !== null) {
            const envelope = { stream, sequence: nextSeq };
            if (cursor !== undefined)
                envelope.cursor = cursor;
            if (epoch !== undefined)
                envelope.epoch = epoch;
            if (endReason !== undefined)
                envelope.end = endReason;
            envelope.data = data;
            const prefixLen = streamPrefixStr.length +
                countPositiveIntDigits(nextSeq) +
                (cursor !== undefined ? 10 + countPositiveIntDigits(cursor) : 0) +
                epochSuffixStr.length +
                (endReason !== undefined ? 9 + endReason.length : 0);
            let json;
            try {
                json = JSON.stringify(envelope);
            }
            catch {
                throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
            }
            if (json.length <= prefixLen + 1 || !json.startsWith(',"data":', prefixLen)) {
                throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
            }
            const encoded = encodeLineUtf8(json);
            if (maxFrameBytes !== undefined && encoded.byteLength > maxFrameBytes) {
                return { encoded, dataJson: json.slice(prefixLen + 8, json.length - 1) };
            }
            return { encoded };
        }
        throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
    }
    /** Readers count a line without its LF. If they cannot take the value, the producer must learn it, not they. */
    function checkValueSize(bytes) {
        if (bytes > maxValueBytes) {
            throw new ChatProtocolError("The value is larger than maxValueBytes. Send a reference to it.", "FRAME_BYTE_LIMIT");
        }
    }
    function appendInternal(data, cursor, endReason) {
        if (appending) {
            throw new ChatProtocolError("Reentrant replay buffer append is not allowed");
        }
        if (endedReason !== undefined) {
            throw new ChatProtocolError("Replay buffer stream has already ended", "STREAM_ENDED");
        }
        appending = true;
        let resultEntry;
        try {
            const nextSeq = latestSeq + 1;
            const effectiveCursor = checkNextSequence(nextSeq, cursor, latestSeq, lastCursor);
            const isJsonPrimitive = data === null ||
                typeof data === "string" ||
                typeof data === "boolean" ||
                typeof data === "number";
            let privateEncoded;
            let extractedDataJson;
            if (epoch === undefined && endReason === undefined) {
                // Unchanged encoder fast path when neither epoch nor end is used.
                if (isJsonPrimitive) {
                    const prim = data;
                    privateEncoded = encodeValidatedPrimitiveFrame(stream, nextSeq, cursor, prim);
                    if (maxFrameBytes !== undefined && privateEncoded.byteLength > maxFrameBytes) {
                        extractedDataJson = primitiveToJson(prim);
                    }
                }
                else if (typeof data === "object" && data !== null) {
                    const json = serializeValidatedObjectFrame(stream, nextSeq, cursor, data);
                    privateEncoded = encodeLineUtf8(json);
                    if (maxFrameBytes !== undefined && privateEncoded.byteLength > maxFrameBytes) {
                        const prefixLen = streamPrefixStr.length +
                            countPositiveIntDigits(nextSeq) +
                            (cursor !== undefined ? 10 + countPositiveIntDigits(cursor) : 0);
                        extractedDataJson = json.slice(prefixLen + 8, json.length - 1);
                    }
                }
                else {
                    throw new ChatProtocolError("Invalid stream frame", "INVALID_FRAME");
                }
            }
            else {
                const built = serializeWithOptionalFields(nextSeq, cursor, endReason, data, isJsonPrimitive);
                privateEncoded = built.encoded;
                extractedDataJson = built.dataJson;
            }
            if (maxFrameBytes !== undefined && privateEncoded.byteLength > maxFrameBytes) {
                const dataJson = extractedDataJson ?? primitiveToJson(data);
                const baseSeq = latestSeq;
                const partLines = splitValue(dataJson, maxFrameBytes, (part, parts, text) => {
                    const seq = baseSeq + part;
                    const isLast = part === parts;
                    let line = `${streamPrefixStr}${seq}`;
                    if (isLast && cursor !== undefined)
                        line += `,"cursor":${cursor}`;
                    if (epochSuffixStr)
                        line += epochSuffixStr;
                    if (isLast && endReason !== undefined)
                        line += `,"end":"${endReason}"`;
                    line += `,"part":${part},"parts":${parts},"text":${quoteJsonStringFast(text)}}`;
                    return encodeLineUtf8(line);
                });
                const numParts = partLines.length;
                let totalPartBytes = 0;
                for (let i = 0; i < numParts; i++)
                    totalPartBytes += partLines[i].byteLength;
                checkValueSize(totalPartBytes - numParts);
                if (numParts > maxFrames || (maxBytes !== undefined && totalPartBytes > maxBytes)) {
                    throw new ChatProtocolError("Replay frame exceeds buffer limits", "FRAME_BYTE_LIMIT");
                }
                // Validate cursor monotonicity across all part sequences before mutating state.
                let simSeq = latestSeq;
                let simCursor = lastCursor;
                for (let i = 0; i < numParts; i++) {
                    const seq = baseSeq + i + 1;
                    const c = i === numParts - 1 ? cursor : undefined;
                    const nextC = checkNextSequence(seq, c, simSeq, simCursor);
                    simSeq = seq;
                    if (c !== undefined || simCursor !== undefined)
                        simCursor = nextC;
                }
                while (count + numParts > maxFrames)
                    evictOldest();
                while (maxBytes !== undefined && count > 0 && totalBytes + totalPartBytes > maxBytes) {
                    evictOldest();
                }
                growIfNeeded(numParts);
                ensurePartTracking();
                for (let i = 0; i < numParts; i++) {
                    const tail = (head + count) % slots.length;
                    slots[tail] = partLines[i];
                    slotPart[tail] = i + 1;
                    slotParts[tail] = numParts;
                    count++;
                }
                totalBytes += totalPartBytes;
                latestSeq = simSeq;
                lastCursor = simCursor;
                totalAppended += numParts;
                if (count > peakFrames)
                    peakFrames = count;
                if (totalBytes > peakBytes)
                    peakBytes = totalBytes;
                if (endReason !== undefined) {
                    endedReason = endReason;
                    endedLine = partLines[numParts - 1];
                }
                meta.latest = latestSeq;
                meta.evicted = evictedThrough;
                resultEntry = makeLazyPartsEntry(partLines, totalPartBytes, stream, simSeq, cursor, epoch, endReason);
            }
            else {
                const bytes = privateEncoded.byteLength;
                checkValueSize(bytes - 1);
                if (maxBytes !== undefined && bytes > maxBytes) {
                    throw new ChatProtocolError("Replay frame exceeds maxBytes", "FRAME_BYTE_LIMIT");
                }
                if (count === maxFrames) {
                    if (slotPart === undefined) {
                        const oldest = slots[head];
                        slots[head] = undefined;
                        head = head + 1 === slots.length ? 0 : head + 1;
                        count--;
                        totalEvicted++;
                        evictedThrough++;
                        if (oldest !== undefined)
                            totalBytes -= oldest.byteLength;
                    }
                    else {
                        evictOldest();
                    }
                }
                if (maxBytes !== undefined) {
                    while (count > 0 && totalBytes + bytes > maxBytes)
                        evictOldest();
                }
                if (count >= slots.length && slots.length < maxFrames)
                    growIfNeeded();
                const tail = head + count >= slots.length ? head + count - slots.length : head + count;
                slots[tail] = privateEncoded;
                if (slotPart !== undefined) {
                    slotPart[tail] = 0;
                    slotParts[tail] = 0;
                }
                count++;
                totalBytes += bytes;
                latestSeq = nextSeq;
                if (cursor !== undefined || lastCursor !== undefined) {
                    lastCursor = effectiveCursor;
                }
                totalAppended++;
                if (count > peakFrames)
                    peakFrames = count;
                if (totalBytes > peakBytes)
                    peakBytes = totalBytes;
                if (endReason !== undefined) {
                    endedReason = endReason;
                    endedLine = privateEncoded;
                }
                meta.latest = latestSeq;
                meta.evicted = evictedThrough;
                if (isJsonPrimitive) {
                    const detachedData = (typeof data === "number" ? (Number.isFinite(data) ? (data === 0 ? 0 : data) : null) : data);
                    const detachedFrame = cursor === undefined && epoch === undefined && endReason === undefined
                        ? { stream, sequence: nextSeq, data: detachedData }
                        : {
                            stream,
                            sequence: nextSeq,
                            ...(cursor !== undefined && { cursor }),
                            ...(epoch !== undefined && { epoch }),
                            ...(endReason !== undefined && { end: endReason }),
                            data: detachedData,
                        };
                    resultEntry = {
                        frame: detachedFrame,
                        encoded: privateEncoded.slice(),
                        bytes,
                    };
                }
                else {
                    resultEntry = makeLazyReplayEntry(privateEncoded);
                }
            }
        }
        finally {
            appending = false;
        }
        if (listeners !== undefined && listeners.size > 0)
            notifyListeners();
        return resultEntry;
    }
    function append(data, cursor) {
        return appendInternal(data, cursor, undefined);
    }
    function end(data, endReason = "completed", cursor) {
        if (!isStreamEnd(endReason)) {
            throw new ChatProtocolError("Invalid stream end value", "INVALID_OPTIONS");
        }
        return appendInternal(data, cursor, endReason);
    }
    function parseAfter(afterArg) {
        if (typeof afterArg === "object" && afterArg !== null) {
            const checked = checkpointCursor(afterArg);
            if (checked.stream !== stream)
                throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
            return { afterSequence: checked.afterSequence, requestedEpoch: checked.epoch };
        }
        if (typeof afterArg === "number" && Number.isSafeInteger(afterArg) && afterArg >= 0) {
            return { afterSequence: afterArg, requestedEpoch: undefined };
        }
        throw new ChatProtocolError("Invalid cursor", "INVALID_CURSOR");
    }
    function checkGap(afterSequence, requestedEpoch) {
        if (requestedEpoch !== undefined && requestedEpoch !== epoch)
            return "epoch";
        if (latestSeq === 0)
            return afterSequence > 0 ? "ahead" : undefined;
        if (afterSequence > latestSeq)
            return "ahead";
        if (evictedThrough > 0 && afterSequence < evictedThrough)
            return "evicted";
        return undefined;
    }
    function decodeLineForReplay(line, isPart) {
        return (isPart ? decodeWireLine(line) : decodeFrameLine(line));
    }
    function replayAfterParsed(afterSequence, requestedEpoch) {
        const earliestSequence = count === 0 ? 0 : evictedThrough + 1;
        const gapReason = checkGap(afterSequence, requestedEpoch);
        if (gapReason !== undefined) {
            return {
                frames: [],
                encoded: [],
                gap: true,
                reason: gapReason,
                earliestSequence,
                latestSequence: latestSeq,
            };
        }
        if (afterSequence === latestSeq) {
            return {
                frames: [],
                encoded: [],
                gap: false,
                earliestSequence,
                latestSequence: latestSeq,
            };
        }
        const startOffset = afterSequence - evictedThrough;
        const n = latestSeq - afterSequence;
        const frames = new Array(n);
        const encoded = new Array(n);
        const cap = slots.length;
        const hasParts = slotPart !== undefined;
        if (n === 1) {
            const idx = (head + startOffset) % cap;
            const entry = slots[idx];
            const line = UTF8_DECODER.decode(entry.subarray(0, entry.byteLength - 1));
            frames[0] = decodeLineForReplay(line, hasParts && slotPart[idx] > 0);
            encoded[0] = entry.slice();
        }
        else {
            let scratch = replayDecodeScratch;
            if (scratch === undefined) {
                scratch = new Uint8Array(REPLAY_DECODE_SCRATCH_BYTES);
                replayDecodeScratch = scratch;
            }
            const scratchCap = scratch.byteLength;
            let i = 0;
            while (i < n) {
                const firstIdx = (head + startOffset + i) % cap;
                const firstEntry = slots[firstIdx];
                if (firstEntry.byteLength > scratchCap) {
                    const line = UTF8_DECODER.decode(firstEntry.subarray(0, firstEntry.byteLength - 1));
                    frames[i] = decodeLineForReplay(line, hasParts && slotPart[firstIdx] > 0);
                    encoded[i] = firstEntry.slice();
                    i++;
                    continue;
                }
                const batchStart = i;
                let packedBytes = 0;
                while (i < n) {
                    const entry = slots[(head + startOffset + i) % cap];
                    if (packedBytes + entry.byteLength > scratchCap)
                        break;
                    scratch.set(entry, packedBytes);
                    packedBytes += entry.byteLength;
                    encoded[i] = entry.slice();
                    i++;
                }
                // Stored frames are always valid NDJSON lines ending in LF without leading BOM.
                const text = UTF8_DECODER.decode(scratch.subarray(0, packedBytes - 1));
                let pos = 0;
                const batchEnd = i;
                for (let k = batchStart; k < batchEnd; k++) {
                    const isPart = hasParts && slotPart[(head + startOffset + k) % cap] > 0;
                    if (k + 1 < batchEnd) {
                        const nl = text.indexOf("\n", pos);
                        frames[k] = decodeLineForReplay(text.slice(pos, nl), isPart);
                        pos = nl + 1;
                    }
                    else {
                        frames[k] = decodeLineForReplay(pos === 0 ? text : text.slice(pos), isPart);
                    }
                }
            }
        }
        return {
            frames,
            encoded,
            gap: false,
            earliestSequence,
            latestSequence: latestSeq,
        };
    }
    function replayAfter(afterArg) {
        const { afterSequence, requestedEpoch } = parseAfter(afterArg);
        return replayAfterParsed(afterSequence, requestedEpoch);
    }
    function replayOrThrow(afterArg) {
        const { afterSequence, requestedEpoch } = parseAfter(afterArg);
        const result = replayAfterParsed(afterSequence, requestedEpoch);
        if (result.gap) {
            throw new ReplayWindowExpiredError({
                stream,
                requestedAfterSequence: afterSequence,
                earliestSequence: result.earliestSequence,
                latestSequence: result.latestSequence,
                ...(result.reason !== undefined && { reason: result.reason }),
                ...(epoch !== undefined && { epoch }),
            });
        }
        return result;
    }
    function page(afterArg, limits) {
        const { afterSequence, requestedEpoch } = parseAfter(afterArg);
        let limitBytes;
        let limitFrames;
        let through;
        if (limits !== undefined) {
            if (typeof limits !== "object" || limits === null) {
                throw new ChatProtocolError("Invalid page limits", "INVALID_OPTIONS");
            }
            limitBytes = limits.maxBytes;
            limitFrames = limits.maxFrames;
            through = limits.through;
            if (limitBytes !== undefined && (!Number.isSafeInteger(limitBytes) || limitBytes < 1)) {
                throw new ChatProtocolError("Invalid page maxBytes", "INVALID_OPTIONS");
            }
            if (limitFrames !== undefined && (!Number.isSafeInteger(limitFrames) || limitFrames < 1)) {
                throw new ChatProtocolError("Invalid page maxFrames", "INVALID_OPTIONS");
            }
            if (through !== undefined && (!Number.isSafeInteger(through) || through < 0)) {
                throw new ChatProtocolError("Invalid page through", "INVALID_OPTIONS");
            }
        }
        const earliestSequence = count === 0 ? 0 : evictedThrough + 1;
        const gapReason = checkGap(afterSequence, requestedEpoch);
        if (gapReason !== undefined) {
            return {
                bytes: new Uint8Array(0),
                after: afterSequence,
                frames: 0,
                more: false,
                gap: true,
                reason: gapReason,
                earliestSequence,
                latestSequence: latestSeq,
            };
        }
        if (afterSequence === latestSeq) {
            if (endedLine !== undefined && (through === undefined || through >= latestSeq)) {
                return {
                    bytes: endedLine.slice(),
                    after: latestSeq,
                    frames: 1,
                    more: false,
                    gap: false,
                    earliestSequence,
                    latestSequence: latestSeq,
                };
            }
            return {
                bytes: new Uint8Array(0),
                after: latestSeq,
                frames: 0,
                more: false,
                gap: false,
                earliestSequence,
                latestSequence: latestSeq,
            };
        }
        const limitSeq = through !== undefined ? Math.min(latestSeq, through) : latestSeq;
        if (limitSeq <= afterSequence) {
            return {
                bytes: new Uint8Array(0),
                after: afterSequence,
                frames: 0,
                more: false,
                gap: false,
                earliestSequence,
                latestSequence: latestSeq,
            };
        }
        const avail = limitSeq - afterSequence;
        const maxCount = limitFrames !== undefined ? Math.min(avail, limitFrames) : avail;
        const cap = slots.length;
        const startIdx = (head + (afterSequence - evictedThrough)) % cap;
        // Always include at least the first line, even if it exceeds maxBytes, so callers make progress.
        const first = slots[startIdx];
        let take = 1;
        let pageBytes = first.byteLength;
        if (maxCount > 1) {
            if (limitBytes === undefined) {
                if (startIdx + maxCount <= cap) {
                    for (let idx = startIdx + 1, endIdx = startIdx + maxCount; idx < endIdx; idx++) {
                        pageBytes += slots[idx].byteLength;
                    }
                }
                else {
                    for (let i = 1; i < maxCount; i++) {
                        pageBytes += slots[(startIdx + i) % cap].byteLength;
                    }
                }
                take = maxCount;
            }
            else {
                for (let i = 1; i < maxCount; i++) {
                    const len = slots[(startIdx + i) % cap].byteLength;
                    if (pageBytes + len > limitBytes)
                        break;
                    pageBytes += len;
                    take++;
                }
            }
        }
        let out;
        if (take === 1) {
            out = first.slice();
        }
        else {
            out = new Uint8Array(pageBytes);
            let pos = 0;
            if (startIdx + take <= cap) {
                for (let idx = startIdx, endIdx = startIdx + take; idx < endIdx; idx++) {
                    const entry = slots[idx];
                    out.set(entry, pos);
                    pos += entry.byteLength;
                }
            }
            else {
                for (let i = 0; i < take; i++) {
                    const entry = slots[(startIdx + i) % cap];
                    out.set(entry, pos);
                    pos += entry.byteLength;
                }
            }
        }
        const nextAfter = afterSequence + take;
        return {
            bytes: out,
            after: nextAfter,
            frames: take,
            more: nextAfter < limitSeq,
            gap: false,
            earliestSequence,
            latestSequence: latestSeq,
        };
    }
    function truncate(through) {
        if (appending) {
            throw new ChatProtocolError("Reentrant replay buffer truncate is not allowed");
        }
        if (typeof through !== "number" || !Number.isSafeInteger(through) || through < 0) {
            throw new ChatProtocolError("Invalid truncate sequence", "INVALID_CURSOR");
        }
        let effective = Math.min(through, latestSeq);
        if (effective <= evictedThrough || count === 0)
            return 0;
        if (slotPart !== undefined) {
            const offset = effective - evictedThrough - 1;
            const idx = (head + offset) % slots.length;
            const part = slotPart[idx];
            const total = slotParts[idx];
            if (part > 0 && part < total) {
                effective -= part;
            }
            if (effective <= evictedThrough)
                return 0;
        }
        const toEvict = effective - evictedThrough;
        for (let i = 0; i < toEvict; i++)
            evictOneSlot();
        meta.evicted = evictedThrough;
        if (listeners !== undefined && listeners.size > 0)
            notifyListeners();
        return toEvict;
    }
    function restore(bytes) {
        if (appending) {
            throw new ChatProtocolError("Reentrant replay buffer restore is not allowed");
        }
        if (!(bytes instanceof Uint8Array)) {
            throw new ChatProtocolError("Invalid restore input", "INVALID_CHUNK");
        }
        if (count > 0 || totalAppended > 0 || endedReason !== undefined) {
            throw new ChatProtocolError("Cannot restore into a non-empty replay buffer", "INVALID_OPTIONS");
        }
        if (bytes.byteLength === 0)
            return { frames: 0, droppedBytes: 0 };
        // Wrap in a plain Uint8Array view so .slice() always allocates a detached copy
        // even when the caller passes a Node Buffer (whose Buffer.prototype.slice returns a view).
        const view = new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        const parsed = [];
        let droppedBytes = 0;
        let offset = 0;
        const len = view.byteLength;
        let simSeq = hasExplicitAfter ? initialAfter : -1;
        let simCursor = initialCursor;
        let hasCursorSoFar = initialCursor !== undefined;
        let sawEnd = undefined;
        let inPart = 0;
        let inParts = 0;
        let partGroupStart = 0;
        let partTexts = [];
        while (offset < len) {
            const lf = view.indexOf(10, offset);
            if (lf === -1) {
                // Unterminated trailing bytes are a torn write: drop and report.
                droppedBytes += len - offset;
                break;
            }
            let lineStr;
            try {
                lineStr = UTF8_DECODER.decode(view.subarray(offset, lf));
            }
            catch {
                throw new ChatProtocolError("Invalid UTF-8 in restore data", "INVALID_UTF8");
            }
            if (isBlankLine(lineStr)) {
                offset = lf + 1;
                continue;
            }
            const frame = decodeWireLine(lineStr);
            if (frame.notice !== undefined) {
                throw new ChatProtocolError("Unexpected notice line in restore data", "INVALID_FRAME");
            }
            if (frame.stream !== stream) {
                throw new ChatProtocolError("Wrong stream", "WRONG_STREAM");
            }
            if (frame.epoch !== epoch) {
                throw new ChatProtocolError("Epoch mismatch in restore data", "INVALID_FRAME");
            }
            if (sawEnd !== undefined) {
                throw new ChatProtocolError("Frames found after stream end", "STREAM_ENDED");
            }
            if (simSeq === -1) {
                // First line when `after` was not specified: may start at any sequence >= 1.
                simSeq = frame.sequence - 1;
            }
            else if (frame.sequence !== simSeq + 1) {
                throw new IncompleteChatStreamError("Non-contiguous sequence in restore data");
            }
            const nextCursor = checkNextSequence(frame.sequence, frame.cursor, simSeq, simCursor);
            simSeq = frame.sequence;
            if (frame.cursor !== undefined || hasCursorSoFar) {
                simCursor = nextCursor;
                hasCursorSoFar = true;
            }
            const part = frame.part ?? 0;
            const parts = frame.parts ?? 0;
            if (inPart > 0) {
                if (part !== inPart + 1 || parts !== inParts) {
                    throw new ChatProtocolError("Invalid part sequence in restore data", "INVALID_FRAME");
                }
                inPart = part;
                partTexts.push(frame.data);
                if (inPart === inParts) {
                    try {
                        JSON.parse(partTexts.join(""));
                    }
                    catch {
                        throw new ChatProtocolError("Invalid joined part JSON in restore data", "INVALID_JSON");
                    }
                    inPart = 0;
                    inParts = 0;
                    partTexts = [];
                }
            }
            else if (part > 0) {
                if (part !== 1) {
                    throw new ChatProtocolError("Unexpected continuation part in restore data", "INVALID_FRAME");
                }
                inPart = 1;
                inParts = parts;
                partGroupStart = parsed.length;
                partTexts = [frame.data];
            }
            if (frame.end !== undefined) {
                sawEnd = frame.end;
            }
            parsed.push({
                bytes: view.slice(offset, lf + 1),
                seq: frame.sequence,
                cursor: simCursor,
                hasCursor: hasCursorSoFar,
                part,
                parts,
                end: frame.end,
            });
            offset = lf + 1;
        }
        if (inPart > 0) {
            for (let i = partGroupStart; i < parsed.length; i++) {
                droppedBytes += parsed[i].bytes.byteLength;
            }
            parsed.length = partGroupStart;
        }
        if (parsed.length === 0) {
            return { frames: 0, droppedBytes };
        }
        // Ensure the newest complete value can fit within buffer limits; older oversized values
        // followed by newer values will be evicted during insertion.
        const last = parsed[parsed.length - 1];
        if (last.part > 0) {
            const span = last.parts;
            let lastGroupBytes = 0;
            for (let j = parsed.length - span; j < parsed.length; j++) {
                lastGroupBytes += parsed[j].bytes.byteLength;
            }
            if (span > maxFrames || (maxBytes !== undefined && lastGroupBytes > maxBytes)) {
                throw new ChatProtocolError("Restored frame exceeds buffer limits", "FRAME_BYTE_LIMIT");
            }
        }
        else if (maxBytes !== undefined && last.bytes.byteLength > maxBytes) {
            throw new ChatProtocolError("Restored frame exceeds maxBytes", "FRAME_BYTE_LIMIT");
        }
        // All validation succeeded: insert into the empty log atomically.
        if (!hasExplicitAfter) {
            evictedThrough = parsed[0].seq - 1;
        }
        let i = 0;
        while (i < parsed.length) {
            const item = parsed[i];
            if (item.part === 1) {
                const span = item.parts;
                let groupBytes = 0;
                for (let j = 0; j < span; j++)
                    groupBytes += parsed[i + j].bytes.byteLength;
                if (span > maxFrames || (maxBytes !== undefined && groupBytes > maxBytes)) {
                    while (count > 0)
                        evictOldest();
                    totalAppended += span;
                    totalEvicted += span;
                    evictedThrough += span;
                    i += span;
                    continue;
                }
                while (count + span > maxFrames)
                    evictOldest();
                while (maxBytes !== undefined && count > 0 && totalBytes + groupBytes > maxBytes) {
                    evictOldest();
                }
                growIfNeeded(span);
                ensurePartTracking();
                for (let j = 0; j < span; j++) {
                    const tail = (head + count) % slots.length;
                    const pItem = parsed[i + j];
                    slots[tail] = pItem.bytes;
                    slotPart[tail] = pItem.part;
                    slotParts[tail] = pItem.parts;
                    count++;
                }
                totalBytes += groupBytes;
                totalAppended += span;
                if (count > peakFrames)
                    peakFrames = count;
                if (totalBytes > peakBytes)
                    peakBytes = totalBytes;
                i += span;
            }
            else {
                const lineBytes = item.bytes.byteLength;
                if (maxBytes !== undefined && lineBytes > maxBytes) {
                    while (count > 0)
                        evictOldest();
                    totalAppended++;
                    totalEvicted++;
                    evictedThrough++;
                    i++;
                    continue;
                }
                if (count === maxFrames)
                    evictOldest();
                while (maxBytes !== undefined && count > 0 && totalBytes + lineBytes > maxBytes) {
                    evictOldest();
                }
                growIfNeeded();
                const tail = (head + count) % slots.length;
                slots[tail] = item.bytes;
                if (slotPart !== undefined) {
                    slotPart[tail] = 0;
                    slotParts[tail] = 0;
                }
                count++;
                totalBytes += lineBytes;
                totalAppended++;
                if (count > peakFrames)
                    peakFrames = count;
                if (totalBytes > peakBytes)
                    peakBytes = totalBytes;
                i++;
            }
        }
        latestSeq = last.seq;
        lastCursor = last.hasCursor ? last.cursor : initialCursor;
        if (last.end !== undefined) {
            endedReason = last.end;
            endedLine = last.bytes;
        }
        meta.latest = latestSeq;
        meta.evicted = evictedThrough;
        notifyListeners();
        return { frames: parsed.length, droppedBytes };
    }
    function subscribe(fn) {
        if (typeof fn !== "function") {
            throw new ChatProtocolError("Invalid subscribe callback", "INVALID_CALLBACK");
        }
        const record = { fn, active: true };
        if (listeners === undefined)
            listeners = new Set();
        listeners.add(record);
        return () => {
            if (!record.active)
                return;
            record.active = false;
            listeners?.delete(record);
        };
    }
    function latestCursor() {
        if (lastCursor === undefined && epoch === undefined) {
            return { stream, afterSequence: latestSeq };
        }
        return {
            stream,
            afterSequence: latestSeq,
            ...(lastCursor !== undefined && { cursor: lastCursor }),
            ...(epoch !== undefined && { epoch }),
        };
    }
    function evictedBefore() {
        return evictedThrough === 0 ? 0 : evictedThrough + 1;
    }
    function stats() {
        return {
            stream,
            size: count,
            maxFrames,
            bytes: totalBytes,
            maxBytes,
            totalAppended,
            totalEvicted,
            evictedBefore: evictedBefore(),
            latestSequence: latestSeq,
            peakFrames,
            peakBytes,
        };
    }
    const buffer = {
        get size() {
            return count;
        },
        get epoch() {
            return epoch;
        },
        get ended() {
            return endedReason;
        },
        append,
        end,
        replayAfter,
        replayOrThrow,
        page,
        truncate,
        restore,
        subscribe,
        latestCursor,
        evictedBefore,
        stats,
    };
    registerReplayMeta(buffer, meta);
    return buffer;
}
