import { ChatProtocolError } from "./decoder.js";
import { getReplayMeta } from "./parts.js";
import { encodeLineUtf8, isEpoch } from "./wire.js";
const DEFAULT_MAX_STREAMS = 1024;
const DEFAULT_PAGE_BYTES = 32_768;
const DEFAULT_HEARTBEAT_MS = 15_000;
const MAX_HEARTBEAT_MS = 2_147_483_647;
const MAX_STREAM_NAME_LENGTH = 1024;
const DRR_QUANTUM = 16_384;
const STARVATION_TURNS = 8;
const HEARTBEAT_BYTE = new Uint8Array([10]);
const STATE_IDLE = 0;
const STATE_READY = 1;
const STATE_BLOCKED = 2;
function priorityToTier(priority) {
    if (priority === "interactive")
        return 0;
    if (priority === "background")
        return 2;
    return 1;
}
function isPriority(value) {
    return value === "interactive" || value === "normal" || value === "background";
}
function isNonNegativeSafeInt(value) {
    return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}
function isPositiveSafeInt(value) {
    return typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
}
/**
 * Validate an untrusted JSON value as a `StreamRequest`.
 * Throws `ChatProtocolError` with code `INVALID_FRAME` without echoing the input.
 */
export function parseStreamRequest(value) {
    if (!value || typeof value !== "object" || Array.isArray(value)) {
        throw new ChatProtocolError("Invalid stream request", "INVALID_FRAME");
    }
    const obj = value;
    const type = obj.type;
    const stream = obj.stream;
    if (typeof stream !== "string" || stream.length === 0 || stream.length > MAX_STREAM_NAME_LENGTH) {
        throw new ChatProtocolError("Invalid stream request name", "INVALID_FRAME");
    }
    if (type === "open") {
        const afterSequence = obj.afterSequence;
        const cursor = obj.cursor;
        const epoch = obj.epoch;
        const through = obj.through;
        const priority = obj.priority;
        if (!isNonNegativeSafeInt(afterSequence)) {
            throw new ChatProtocolError("Invalid open request position", "INVALID_FRAME");
        }
        if (cursor !== undefined && (!isPositiveSafeInt(cursor) || afterSequence === 0)) {
            throw new ChatProtocolError("Invalid open request cursor", "INVALID_FRAME");
        }
        if (epoch !== undefined && !isEpoch(epoch)) {
            throw new ChatProtocolError("Invalid open request epoch", "INVALID_FRAME");
        }
        if (through !== undefined && !isNonNegativeSafeInt(through)) {
            throw new ChatProtocolError("Invalid open request window", "INVALID_FRAME");
        }
        if (priority !== undefined && !isPriority(priority)) {
            throw new ChatProtocolError("Invalid open request priority", "INVALID_FRAME");
        }
        return {
            type: "open",
            stream,
            afterSequence,
            ...(cursor !== undefined && { cursor }),
            ...(epoch !== undefined && { epoch }),
            ...(through !== undefined && { through }),
            ...(priority !== undefined && { priority }),
        };
    }
    if (type === "window") {
        const through = obj.through;
        if (!isNonNegativeSafeInt(through)) {
            throw new ChatProtocolError("Invalid window request", "INVALID_FRAME");
        }
        return { type: "window", stream, through };
    }
    if (type === "detach") {
        return { type: "detach", stream };
    }
    if (type === "cancel") {
        return { type: "cancel", stream };
    }
    throw new ChatProtocolError("Invalid stream request type", "INVALID_FRAME");
}
function encodeNotice(notice) {
    let line = `{"stream":${JSON.stringify(notice.stream)},"notice":"${notice.kind}"`;
    if (notice.reason !== undefined)
        line += `,"reason":"${notice.reason}"`;
    line += `,"requested":${notice.requested},"earliest":${notice.earliest},"latest":${notice.latest}`;
    if (notice.epoch !== undefined)
        line += `,"epoch":"${notice.epoch}"`;
    line += "}";
    return encodeLineUtf8(line);
}
function readLogBounds(log, meta) {
    if (meta !== undefined) {
        return { latest: meta.latest, evicted: meta.evicted };
    }
    const s = log.stats();
    return { latest: s.latestSequence, evicted: s.evictedBefore === 0 ? 0 : s.evictedBefore - 1 };
}
/**
 * Fair, zero-payload-queue server sender multiplexing many shared `ReplayBuffer` logs
 * onto one connection. Chooses pages lazily on `take()` with 3 priority tiers,
 * anti-starvation, and 16 KiB deficit round robin within each tier.
 */
export function createFairSender(options) {
    if (!options || typeof options !== "object" || typeof options.resolve !== "function") {
        throw new ChatProtocolError("FairSender needs a resolve function", "INVALID_OPTIONS");
    }
    const { resolve, onCancel, maxStreams = DEFAULT_MAX_STREAMS, pageBytes = DEFAULT_PAGE_BYTES, heartbeatMs = DEFAULT_HEARTBEAT_MS, closeWhenDone = false, signal, } = options;
    if (onCancel !== undefined && typeof onCancel !== "function") {
        throw new ChatProtocolError("Invalid FairSender onCancel callback", "INVALID_OPTIONS");
    }
    if (!isPositiveSafeInt(maxStreams)) {
        throw new ChatProtocolError("Invalid FairSender maxStreams", "INVALID_OPTIONS");
    }
    if (!isPositiveSafeInt(pageBytes)) {
        throw new ChatProtocolError("Invalid FairSender pageBytes", "INVALID_OPTIONS");
    }
    if (heartbeatMs !== 0 && (!isPositiveSafeInt(heartbeatMs) || heartbeatMs > MAX_HEARTBEAT_MS)) {
        throw new ChatProtocolError("Invalid FairSender heartbeatMs", "INVALID_OPTIONS");
    }
    if (typeof closeWhenDone !== "boolean") {
        throw new ChatProtocolError("Invalid FairSender closeWhenDone", "INVALID_OPTIONS");
    }
    const maxPendingRefused = maxStreams * 4;
    const streams = new Map();
    const cancelled = new Set();
    const tiers = [
        { head: undefined, tail: undefined, count: 0, waited: 0 },
        { head: undefined, tail: undefined, count: 0, waited: 0 },
        { head: undefined, tail: undefined, count: 0, waited: 0 },
    ];
    const expiredNotices = new Map();
    const refusedNotices = new Map();
    let readyCount = 0;
    let blockedCount = 0;
    let everOpened = false;
    let bytesSent = 0;
    let framesSent = 0;
    let noticesSent = 0;
    let closed = signal?.aborted ?? false;
    let iterating = false;
    let wakeWaiter = undefined;
    let heartbeatTimer = undefined;
    function pendingNoticeCount() {
        return expiredNotices.size + refusedNotices.size;
    }
    function pushNotice(notice) {
        if (notice.kind === "expired") {
            // Never drop expired notices; at most one pending expired notice exists per stream.
            expiredNotices.set(notice.stream, notice);
        }
        else {
            // Merge repeated refused notices for the same stream name and bound distinct refused names.
            if (!refusedNotices.has(notice.stream) && refusedNotices.size >= maxPendingRefused) {
                const oldest = refusedNotices.keys().next().value;
                if (oldest !== undefined)
                    refusedNotices.delete(oldest);
            }
            refusedNotices.set(notice.stream, notice);
        }
        wake("data");
    }
    function peekNotice() {
        const exp = expiredNotices.values().next().value;
        if (exp !== undefined)
            return exp;
        return refusedNotices.values().next().value;
    }
    function popNotice() {
        const exp = expiredNotices.values().next().value;
        if (exp !== undefined) {
            expiredNotices.delete(exp.stream);
            return exp;
        }
        const ref = refusedNotices.values().next().value;
        if (ref !== undefined) {
            refusedNotices.delete(ref.stream);
            return ref;
        }
        return undefined;
    }
    function enqueueReady(slot) {
        if (slot.inReady)
            return;
        const q = tiers[slot.priority];
        slot.prev = q.tail;
        slot.next = undefined;
        if (q.tail !== undefined) {
            q.tail.next = slot;
        }
        else {
            q.head = slot;
        }
        q.tail = slot;
        q.count++;
        slot.inReady = true;
        readyCount++;
    }
    function unlinkReady(slot) {
        if (!slot.inReady)
            return;
        const q = tiers[slot.priority];
        if (slot.prev !== undefined) {
            slot.prev.next = slot.next;
        }
        else {
            q.head = slot.next;
        }
        if (slot.next !== undefined) {
            slot.next.prev = slot.prev;
        }
        else {
            q.tail = slot.prev;
        }
        slot.prev = undefined;
        slot.next = undefined;
        q.count--;
        if (q.count === 0)
            q.waited = 0;
        slot.inReady = false;
        readyCount--;
    }
    function popReady(tierIndex) {
        const q = tiers[tierIndex];
        const slot = q.head;
        if (slot === undefined)
            return undefined;
        q.head = slot.next;
        if (q.head !== undefined) {
            q.head.prev = undefined;
        }
        else {
            q.tail = undefined;
        }
        slot.prev = undefined;
        slot.next = undefined;
        q.count--;
        if (q.count === 0)
            q.waited = 0;
        slot.inReady = false;
        readyCount--;
        return slot;
    }
    function computeSlotState(slot) {
        if (slot.epoch !== undefined && slot.epoch !== slot.log.epoch) {
            return STATE_READY;
        }
        const { latest, evicted } = readLogBounds(slot.log, slot.meta);
        if (slot.pos > latest || (evicted > 0 && slot.pos < evicted)) {
            return STATE_READY;
        }
        if (slot.pos < latest) {
            return slot.pos < slot.through ? STATE_READY : STATE_BLOCKED;
        }
        if (slot.log.ended !== undefined) {
            return slot.through >= latest ? STATE_READY : STATE_BLOCKED;
        }
        return STATE_IDLE;
    }
    function syncSlot(slot) {
        const next = computeSlotState(slot);
        const prev = slot.state;
        if (prev === next && (next !== STATE_READY || slot.inReady))
            return;
        if (prev === STATE_BLOCKED)
            blockedCount--;
        if (prev === STATE_READY)
            unlinkReady(slot);
        slot.state = next;
        if (next === STATE_READY) {
            enqueueReady(slot);
        }
        else {
            slot.deficit = 0;
            if (next === STATE_BLOCKED)
                blockedCount++;
        }
    }
    function removeSlot(slot) {
        if (slot.unsub !== undefined) {
            const unsub = slot.unsub;
            slot.unsub = undefined;
            unsub();
        }
        if (slot.state === STATE_BLOCKED)
            blockedCount--;
        if (slot.inReady)
            unlinkReady(slot);
        slot.state = STATE_IDLE;
        streams.delete(slot.stream);
    }
    function isAllDone() {
        return everOpened && pendingNoticeCount() === 0 && streams.size === 0;
    }
    function clearHeartbeat() {
        if (heartbeatTimer !== undefined) {
            clearTimeout(heartbeatTimer);
            heartbeatTimer = undefined;
        }
    }
    function wake(reason) {
        if (wakeWaiter !== undefined) {
            const fn = wakeWaiter;
            wakeWaiter = undefined;
            clearHeartbeat();
            fn(reason);
        }
    }
    function expireSlot(slot, reason, earliest, latest) {
        const notice = {
            stream: slot.stream,
            kind: "expired",
            requested: slot.pos,
            earliest,
            latest,
            reason,
            ...(slot.log.epoch !== undefined && { epoch: slot.log.epoch }),
        };
        removeSlot(slot);
        pushNotice(notice);
    }
    function onLogUpdate(slot) {
        if (closed)
            return;
        const { latest, evicted } = readLogBounds(slot.log, slot.meta);
        if (evicted > 0 && slot.pos < evicted) {
            expireSlot(slot, "evicted", slot.log.size === 0 ? 0 : evicted + 1, latest);
            return;
        }
        if (slot.state === STATE_READY && slot.inReady)
            return;
        syncSlot(slot);
        if (slot.state === STATE_READY) {
            wake("data");
        }
    }
    function recordCancelled(stream) {
        if (cancelled.has(stream))
            return false;
        if (cancelled.size >= maxStreams) {
            const oldest = cancelled.values().next().value;
            if (oldest !== undefined)
                cancelled.delete(oldest);
        }
        cancelled.add(stream);
        return true;
    }
    function handleOpen(req) {
        everOpened = true;
        const existing = streams.get(req.stream);
        const log = resolve(req.stream);
        if (log === undefined) {
            if (existing !== undefined)
                removeSlot(existing);
            pushNotice({
                stream: req.stream,
                kind: "refused",
                requested: req.afterSequence,
                earliest: 0,
                latest: 0,
            });
            return;
        }
        if (existing === undefined && streams.size >= maxStreams) {
            pushNotice({
                stream: req.stream,
                kind: "refused",
                requested: req.afterSequence,
                earliest: 0,
                latest: 0,
            });
            return;
        }
        const meta = getReplayMeta(log);
        const { latest, evicted } = readLogBounds(log, meta);
        const earliest = log.size === 0 ? 0 : evicted + 1;
        let expiryReason;
        if (req.epoch !== undefined && req.epoch !== log.epoch) {
            expiryReason = "epoch";
        }
        else if (req.afterSequence > latest) {
            expiryReason = "ahead";
        }
        else if (evicted > 0 && req.afterSequence < evicted) {
            expiryReason = "evicted";
        }
        if (expiryReason !== undefined) {
            if (existing !== undefined)
                removeSlot(existing);
            pushNotice({
                stream: req.stream,
                kind: "expired",
                requested: req.afterSequence,
                earliest,
                latest,
                reason: expiryReason,
                ...(log.epoch !== undefined && { epoch: log.epoch }),
            });
            return;
        }
        // A successful open starts a fresh lifecycle for cancel tracking.
        cancelled.delete(req.stream);
        const nextPriority = priorityToTier(req.priority);
        const nextThrough = req.through ?? Infinity;
        if (existing !== undefined) {
            if (existing.log !== log) {
                if (existing.unsub !== undefined)
                    existing.unsub();
                existing.log = log;
                existing.meta = meta;
                existing.unsub = log.subscribe(() => onLogUpdate(existing));
            }
            if (existing.priority !== nextPriority) {
                if (existing.inReady)
                    unlinkReady(existing);
                existing.priority = nextPriority;
            }
            existing.pos = req.afterSequence;
            existing.epoch = req.epoch;
            existing.through = nextThrough;
            existing.deficit = 0;
            syncSlot(existing);
            if (existing.state === STATE_READY)
                wake("data");
            return;
        }
        const slot = {
            stream: req.stream,
            log,
            meta,
            pos: req.afterSequence,
            epoch: req.epoch,
            through: nextThrough,
            priority: nextPriority,
            deficit: 0,
            state: STATE_IDLE,
            inReady: false,
            prev: undefined,
            next: undefined,
            unsub: undefined,
        };
        streams.set(req.stream, slot);
        slot.unsub = log.subscribe(() => onLogUpdate(slot));
        syncSlot(slot);
        if (slot.state === STATE_READY)
            wake("data");
    }
    function request(req) {
        if (closed)
            return;
        const checked = parseStreamRequest(req);
        if (checked.type === "open") {
            handleOpen(checked);
            return;
        }
        if (checked.type === "window") {
            const slot = streams.get(checked.stream);
            if (slot === undefined)
                return;
            if (checked.through > slot.through) {
                slot.through = checked.through;
                syncSlot(slot);
                if (slot.state === STATE_READY)
                    wake("data");
            }
            return;
        }
        if (checked.type === "detach") {
            const slot = streams.get(checked.stream);
            if (slot !== undefined) {
                removeSlot(slot);
                if (closeWhenDone && isAllDone())
                    wake("close");
            }
            return;
        }
        if (checked.type === "cancel") {
            const slot = streams.get(checked.stream);
            const authorized = slot !== undefined || resolve(checked.stream) !== undefined;
            if (slot !== undefined) {
                removeSlot(slot);
            }
            try {
                if (authorized && recordCancelled(checked.stream)) {
                    onCancel?.(checked.stream);
                }
            }
            finally {
                // Host code that throws must not leave the iterator waiting.
                if (closeWhenDone && isAllDone())
                    wake("close");
            }
        }
    }
    function chooseTier() {
        // Check lower tiers for anti-starvation first (highest-priority starving tier wins).
        if (tiers[1].count > 0 && tiers[1].waited >= STARVATION_TURNS)
            return 1;
        if (tiers[2].count > 0 && tiers[2].waited >= STARVATION_TURNS)
            return 2;
        if (tiers[0].count > 0)
            return 0;
        if (tiers[1].count > 0)
            return 1;
        if (tiers[2].count > 0)
            return 2;
        return undefined;
    }
    function markTierServed(served) {
        tiers[served].waited = 0;
        for (let lower = served + 1; lower < 3; lower++) {
            if (tiers[lower].count > 0)
                tiers[lower].waited++;
        }
    }
    function drainNotices(limit) {
        const first = popNotice();
        if (first === undefined)
            return undefined;
        const firstBytes = encodeNotice(first);
        noticesSent++;
        if (pendingNoticeCount() === 0 || firstBytes.byteLength >= limit) {
            bytesSent += firstBytes.byteLength;
            return firstBytes;
        }
        const parts = [firstBytes];
        let total = firstBytes.byteLength;
        while (pendingNoticeCount() > 0) {
            const peek = peekNotice();
            const encoded = encodeNotice(peek);
            if (total + encoded.byteLength > limit)
                break;
            popNotice();
            parts.push(encoded);
            total += encoded.byteLength;
            noticesSent++;
        }
        if (parts.length === 1) {
            bytesSent += total;
            return firstBytes;
        }
        const out = new Uint8Array(total);
        let offset = 0;
        for (let i = 0; i < parts.length; i++) {
            out.set(parts[i], offset);
            offset += parts[i].byteLength;
        }
        bytesSent += total;
        return out;
    }
    function take(maxBytes) {
        if (maxBytes !== undefined && !isPositiveSafeInt(maxBytes)) {
            throw new ChatProtocolError("Invalid take maxBytes", "INVALID_OPTIONS");
        }
        if (closed)
            return undefined;
        const limit = maxBytes ?? pageBytes;
        if (pendingNoticeCount() > 0) {
            return drainNotices(limit);
        }
        while (readyCount > 0) {
            const tierIndex = chooseTier();
            if (tierIndex === undefined)
                return undefined;
            const tier = tiers[tierIndex];
            // Select a slot in this tier via Deficit Round Robin (O(1) amortized).
            let slot = popReady(tierIndex);
            if (slot === undefined)
                continue;
            const hasSiblings = tier.count > 0;
            if (hasSiblings) {
                let skipped = 0;
                const maxSkips = tier.count;
                slot.deficit += DRR_QUANTUM;
                while (slot.deficit <= 0 && skipped < maxSkips) {
                    enqueueReady(slot);
                    slot = popReady(tierIndex);
                    slot.deficit += DRR_QUANTUM;
                    skipped++;
                }
                if (slot.deficit <= 0) {
                    // Every ready stream in this tier owes debt from oversized lines.
                    // Advance virtual rounds so the least-indebted stream turns positive
                    // while preserving exact relative byte fairness across all siblings.
                    let best = slot;
                    for (let cur = tier.head; cur !== undefined; cur = cur.next) {
                        if (cur.deficit > best.deficit)
                            best = cur;
                    }
                    const jump = (Math.floor(-best.deficit / DRR_QUANTUM) + 1) * DRR_QUANTUM;
                    slot.deficit += jump;
                    for (let cur = tier.head; cur !== undefined; cur = cur.next) {
                        cur.deficit += jump;
                    }
                    if (best !== slot) {
                        enqueueReady(slot);
                        unlinkReady(best);
                        slot = best;
                    }
                }
            }
            else {
                slot.deficit = 0;
            }
            // Check epoch mismatch before calling page() to avoid allocating a Cursor object on every take().
            if (slot.epoch !== undefined && slot.epoch !== slot.log.epoch) {
                const { latest, evicted } = readLogBounds(slot.log, slot.meta);
                const earliest = slot.log.size === 0 ? 0 : evicted + 1;
                const notice = {
                    stream: slot.stream,
                    kind: "expired",
                    requested: slot.pos,
                    earliest,
                    latest,
                    reason: "epoch",
                    ...(slot.log.epoch !== undefined && { epoch: slot.log.epoch }),
                };
                removeSlot(slot);
                const encoded = encodeNotice(notice);
                noticesSent++;
                bytesSent += encoded.byteLength;
                return encoded;
            }
            const budget = hasSiblings ? Math.min(limit, slot.deficit) : limit;
            const page = slot.log.page(slot.pos, slot.through === Infinity ? { maxBytes: budget } : { maxBytes: budget, through: slot.through });
            if (page.gap) {
                const notice = {
                    stream: slot.stream,
                    kind: "expired",
                    requested: slot.pos,
                    earliest: page.earliestSequence,
                    latest: page.latestSequence,
                    ...(page.reason !== undefined && { reason: page.reason }),
                    ...(slot.log.epoch !== undefined && { epoch: slot.log.epoch }),
                };
                removeSlot(slot);
                const encoded = encodeNotice(notice);
                noticesSent++;
                bytesSent += encoded.byteLength;
                return encoded;
            }
            if (page.frames === 0) {
                // Slot was no longer ready (e.g., window or log state shifted); resync and continue.
                slot.state = STATE_IDLE;
                syncSlot(slot);
                continue;
            }
            markTierServed(tierIndex);
            slot.pos = page.after;
            const finishedEnd = slot.log.ended !== undefined && slot.pos === page.latestSequence;
            if (hasSiblings && !finishedEnd) {
                slot.deficit -= page.bytes.byteLength;
            }
            bytesSent += page.bytes.byteLength;
            framesSent += page.frames;
            if (finishedEnd) {
                slot.state = STATE_IDLE;
                removeSlot(slot);
            }
            else {
                // Re-evaluate readiness; if still ready, push to tail of its tier.
                slot.state = STATE_IDLE;
                syncSlot(slot);
            }
            return page.bytes;
        }
        return undefined;
    }
    function close() {
        if (closed)
            return;
        closed = true;
        clearHeartbeat();
        if (signal !== undefined) {
            signal.removeEventListener("abort", onAbort);
        }
        for (const slot of streams.values()) {
            if (slot.unsub !== undefined) {
                const unsub = slot.unsub;
                slot.unsub = undefined;
                unsub();
            }
            slot.inReady = false;
            slot.prev = undefined;
            slot.next = undefined;
            slot.state = STATE_IDLE;
        }
        streams.clear();
        for (let i = 0; i < 3; i++) {
            tiers[i].head = undefined;
            tiers[i].tail = undefined;
            tiers[i].count = 0;
            tiers[i].waited = 0;
        }
        readyCount = 0;
        blockedCount = 0;
        expiredNotices.clear();
        refusedNotices.clear();
        wake("close");
    }
    function onAbort() {
        close();
    }
    if (signal !== undefined && !closed) {
        signal.addEventListener("abort", onAbort, { once: true });
    }
    function waitNext() {
        return new Promise(resolveWait => {
            wakeWaiter = resolveWait;
            if (heartbeatMs > 0) {
                heartbeatTimer = setTimeout(() => {
                    heartbeatTimer = undefined;
                    if (wakeWaiter !== undefined) {
                        const fn = wakeWaiter;
                        wakeWaiter = undefined;
                        fn("heartbeat");
                    }
                }, heartbeatMs);
            }
        });
    }
    function createIterator() {
        if (iterating) {
            throw new ChatProtocolError("FairSender already has an active iterator", "INVALID_OPTIONS");
        }
        iterating = true;
        let finished = false;
        const finish = () => {
            if (!finished) {
                finished = true;
                iterating = false;
                close();
            }
            return { value: undefined, done: true };
        };
        let pendingTail = undefined;
        const stepNext = async () => {
            if (finished || closed)
                return finish();
            while (true) {
                const chunk = take();
                if (chunk !== undefined) {
                    return { value: chunk, done: false };
                }
                if (closed || (closeWhenDone && isAllDone())) {
                    return finish();
                }
                const reason = await waitNext();
                if (finished || closed)
                    return finish();
                if (reason === "close")
                    return finish();
                if (reason === "heartbeat") {
                    if (closeWhenDone && isAllDone())
                        return finish();
                    bytesSent += 1;
                    return { value: HEARTBEAT_BYTE.slice(), done: false };
                }
            }
        };
        return {
            next() {
                const run = pendingTail === undefined ? stepNext() : pendingTail.then(stepNext, stepNext);
                const tail = run.then(() => {
                    if (pendingTail === tail)
                        pendingTail = undefined;
                }, () => {
                    if (pendingTail === tail)
                        pendingTail = undefined;
                });
                pendingTail = tail;
                return run;
            },
            async return() {
                const res = finish();
                if (pendingTail !== undefined)
                    await pendingTail;
                return res;
            },
            async throw(err) {
                finish();
                if (pendingTail !== undefined)
                    await pendingTail;
                throw err;
            },
        };
    }
    function stats() {
        return {
            streams: streams.size,
            ready: readyCount,
            blocked: blockedCount,
            bytesSent,
            framesSent,
            notices: noticesSent,
            heldBytes: 0,
        };
    }
    return {
        request,
        take,
        stats,
        close,
        [Symbol.asyncIterator]: createIterator,
    };
}
