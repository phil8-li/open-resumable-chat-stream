import { ChatProtocolError } from "./decoder.js";
const REPLAY_META = new WeakMap();
export function registerReplayMeta(buffer, meta) {
    REPLAY_META.set(buffer, meta);
}
export function getReplayMeta(buffer) {
    return REPLAY_META.get(buffer);
}
/**
 * Exact UTF-8 byte length of `str` inside JSON double quotes (excluding the surrounding quotes),
 * matching ECMA-262 well-formed `JSON.stringify(str)`.
 */
function quotedInnerUtf8Bytes(str, start, end) {
    let bytes = 0;
    for (let i = start; i < end; i++) {
        const c = str.charCodeAt(i);
        if (c < 0x80) {
            if (c >= 0x20) {
                bytes += c === 0x22 || c === 0x5c ? 2 : 1;
            }
            else if (c === 0x08 || c === 0x09 || c === 0x0a || c === 0x0c || c === 0x0d) {
                bytes += 2;
            }
            else {
                bytes += 6;
            }
        }
        else if (c < 0x800) {
            bytes += 2;
        }
        else if (c < 0xd800 || c > 0xdfff) {
            bytes += 3;
        }
        else if (c <= 0xdbff && i + 1 < end) {
            const c2 = str.charCodeAt(i + 1);
            if (c2 >= 0xdc00 && c2 <= 0xdfff) {
                bytes += 4;
                i++;
            }
            else {
                bytes += 6;
            }
        }
        else {
            bytes += 6;
        }
    }
    return bytes;
}
/**
 * Cut a JSON payload string into 2 or more encoded part lines, each at most `maxLineBytes` UTF-8 bytes
 * including envelope, JSON escapes, and trailing LF. Never cuts a UTF-16 surrogate pair.
 */
export function splitValue(json, maxLineBytes, lineFor) {
    if (!Number.isSafeInteger(maxLineBytes) || maxLineBytes < 1) {
        throw new ChatProtocolError("Invalid maxLineBytes", "INVALID_OPTIONS");
    }
    const len = json.length;
    const baseOverhead = lineFor(1, 2, "").byteLength;
    const approxPayloadCap = maxLineBytes - baseOverhead - 8;
    if (approxPayloadCap < 1 && maxLineBytes - baseOverhead < 1) {
        throw new ChatProtocolError("Replay frame exceeds maxFrameBytes", "FRAME_BYTE_LIMIT");
    }
    // Slightly overestimate initial part count so digits(parts) is usually right on the first pass.
    let estParts = Math.max(2, Math.ceil((len * 1.2) / Math.max(1, approxPayloadCap)));
    let cuts = [];
    let actualParts = 0;
    for (let attempt = 0; attempt < 6; attempt++) {
        cuts = [0];
        let pos = 0;
        let k = 1;
        while (true) {
            // Check whether all remaining characters fit in this part as the final part (k >= 2).
            if (k >= 2) {
                const lastOverhead = lineFor(k, k, "").byteLength;
                const lastBudget = maxLineBytes - lastOverhead;
                if (lastBudget < 0) {
                    throw new ChatProtocolError("Replay frame exceeds maxFrameBytes", "FRAME_BYTE_LIMIT");
                }
                const remainingChars = len - pos;
                if (remainingChars === 0) {
                    cuts.push(len);
                    actualParts = k;
                    break;
                }
                if (remainingChars <= lastBudget && quotedInnerUtf8Bytes(json, pos, len) <= lastBudget) {
                    cuts.push(len);
                    actualParts = k;
                    break;
                }
            }
            const plannedParts = Math.max(estParts, k + 1);
            const overhead = lineFor(k, plannedParts, "").byteLength;
            const budget = maxLineBytes - overhead;
            if (budget < 1) {
                throw new ChatProtocolError("Replay frame exceeds maxFrameBytes", "FRAME_BYTE_LIMIT");
            }
            let used = 0;
            let i = pos;
            while (i < len) {
                const c = json.charCodeAt(i);
                let w;
                let step = 1;
                if (c < 0x80) {
                    if (c >= 0x20) {
                        w = c === 0x22 || c === 0x5c ? 2 : 1;
                    }
                    else if (c === 0x08 || c === 0x09 || c === 0x0a || c === 0x0c || c === 0x0d) {
                        w = 2;
                    }
                    else {
                        w = 6;
                    }
                }
                else if (c < 0x800) {
                    w = 2;
                }
                else if (c < 0xd800 || c > 0xdfff) {
                    w = 3;
                }
                else if (c <= 0xdbff && i + 1 < len) {
                    const c2 = json.charCodeAt(i + 1);
                    if (c2 >= 0xdc00 && c2 <= 0xdfff) {
                        w = 4;
                        step = 2;
                    }
                    else {
                        w = 6;
                    }
                }
                else {
                    w = 6;
                }
                if (used + w > budget)
                    break;
                used += w;
                i += step;
            }
            if (i === pos && pos < len) {
                throw new ChatProtocolError("Replay frame exceeds maxFrameBytes", "FRAME_BYTE_LIMIT");
            }
            // If k === 1 consumed the entire string (caller passed a short string), split so parts >= 2.
            if (k === 1 && i === len && len > 1) {
                let mid = len >>> 1;
                const prev = json.charCodeAt(mid - 1);
                const curr = json.charCodeAt(mid);
                if (prev >= 0xd800 && prev <= 0xdbff && curr >= 0xdc00 && curr <= 0xdfff) {
                    mid--;
                }
                if (mid > 0)
                    i = mid;
            }
            cuts.push(i);
            pos = i;
            k++;
        }
        if (actualParts <= estParts)
            break;
        estParts = actualParts;
    }
    const out = new Array(actualParts);
    for (let p = 1; p <= actualParts; p++) {
        const line = lineFor(p, actualParts, json.slice(cuts[p - 1], cuts[p]));
        if (line.byteLength > maxLineBytes) {
            throw new ChatProtocolError("Replay frame exceeds maxFrameBytes", "FRAME_BYTE_LIMIT");
        }
        out[p - 1] = line;
    }
    return out;
}
