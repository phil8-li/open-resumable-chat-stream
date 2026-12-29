/** Most bytes of an error response that are kept. */
const BODY_LIMIT_BYTES = 16_384;
/** Longest wait for the whole body, so that a slow server cannot hold back a reconnect. */
const BODY_TIMEOUT_MS = 1000;
const MAX_RETRY_AFTER_MS = 0x7fffffff;
const MAX_LABEL_LENGTH = 256;
/** Adds the details to an error. Without them the error stays as it always was. */
export function withHttp(error, details) {
    return details === undefined ? error : Object.assign(error, { http: details });
}
function isFields(value) {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}
const REPLAY_NOTICE_KEYS = [
    "requested",
    "requestedAfterSequence",
    "earliest",
    "earliestSequence",
    "latest",
    "latestSequence",
    "reason",
];
function joinBytes(chunks, total) {
    const bytes = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
    }
    return bytes;
}
function isCompleteReplayNoticeLine(bytes) {
    const decoded = decode(bytes, false);
    if (decoded === undefined)
        return false;
    const trimmed = decoded.replace(/^\uFEFF/, "").trimStart();
    if (!trimmed.startsWith("{"))
        return false;
    try {
        const parsed = JSON.parse(trimmed);
        return isFields(parsed) && REPLAY_NOTICE_KEYS.some((key) => key in parsed);
    }
    catch {
        return false;
    }
}
/** "end": the whole body. "limit": cut at the limit. "broken": the connection or the time ended first. */
async function readPrefix(response, signal, stopAtNotice, canPreview) {
    if (signal?.aborted) {
        void response.body?.cancel().catch(() => { });
        signal.throwIfAborted();
    }
    const chunks = [];
    let size = 0;
    let ended = "broken";
    let streamDone = false;
    let checkedFirstLine = false;
    if (response.body === null)
        return { bytes: new Uint8Array(0), ended: "end" };
    const reader = response.body.getReader();
    let stop = () => { };
    const stopped = new Promise((resolve) => {
        stop = () => resolve(undefined);
    });
    const deadline = performance.now() + BODY_TIMEOUT_MS;
    const timer = setTimeout(stop, BODY_TIMEOUT_MS);
    signal?.addEventListener("abort", stop, { once: true });
    try {
        // The clock is read too: a source that always has an empty chunk ready would keep the timer from firing.
        while (!signal?.aborted && performance.now() < deadline) {
            const step = await Promise.race([reader.read(), stopped]);
            if (step === undefined)
                break;
            if (step.done) {
                streamDone = true;
                ended = "end";
                break;
            }
            const value = step.value;
            const len = value?.byteLength ?? 0;
            // Empty chunks say nothing about EOF, even at the preview boundary.
            if (size === BODY_LIMIT_BYTES) {
                if (!len)
                    continue;
                ended = "limit";
                break;
            }
            const room = BODY_LIMIT_BYTES - size;
            if (len > 0) {
                const kept = new Uint8Array(value.subarray(0, room));
                if (stopAtNotice && !checkedFirstLine) {
                    const lf = kept.indexOf(10);
                    if (lf >= 0) {
                        checkedFirstLine = true;
                        const beforeLf = kept.subarray(0, lf);
                        const candidate = joinBytes(beforeLf.byteLength > 0 ? [...chunks, beforeLf] : chunks, size + lf);
                        if (isCompleteReplayNoticeLine(candidate)) {
                            chunks.length = 0;
                            chunks.push(candidate);
                            size = candidate.byteLength;
                            ended = "end";
                            break;
                        }
                    }
                }
                chunks.push(kept);
                size += kept.byteLength;
            }
            if (len > room || (len === room && !canPreview(joinBytes(chunks, size)))) {
                ended = "limit";
                break;
            }
        }
    }
    catch {
        // The status is still the error to report.
    }
    finally {
        clearTimeout(timer);
        signal?.removeEventListener("abort", stop);
        // Not awaited: a dead peer may never answer a close.
        if (!streamDone) {
            void reader.cancel().catch(() => { });
        }
        else {
            try {
                reader.releaseLock();
            }
            catch {
                // Already released.
            }
        }
    }
    signal?.throwIfAborted();
    return { bytes: joinBytes(chunks, size), ended };
}
/** Strict UTF-8. Only a body that was cut at the limit may end inside a character, which is then left out. */
function decode(bytes, cut) {
    try {
        return new TextDecoder("utf-8", { fatal: true }).decode(bytes, { stream: cut });
    }
    catch {
        return undefined;
    }
}
/** Refuse even a partial or entity-escaped opening bracket. Before a space it opens no tag: "must be < 500". */
export function looksLikeMarkup(text) {
    return /<(?!\s)|&(?:lt|#0*60|#x0*3c);?/i.test(text);
}
/** Known HTML/SVG/MathML element names matched as open tags anywhere in text (closed or cut). */
const HTML_TAG_ANYWHERE = /<(?:html|head|body|title|link|meta|style|script|noscript|template|slot|header|footer|nav|main|section|article|aside|h[1-6]|hgroup|address|search|div|pre|blockquote|ol|ul|menu|li|dl|dt|dd|figure|figcaption|span|strong|em|small|abbr|cite|dfn|kbd|samp|sub|sup|mark|bdi|bdo|wbr|ruby|rt|rp|ins|del|img|picture|iframe|embed|object|video|audio|canvas|svg|math|table|caption|colgroup|col|tbody|thead|tfoot|tr|td|th|form|fieldset|legend|label|input|button|select|datalist|optgroup|option|textarea|output|progress|meter|details|summary|dialog|center|font|frameset|frame|noframes|applet|marquee|blink|strike|big|tt|xmp|plaintext)(?=[\s>/]|$)/i;
/** Short HTML tag names that require `>` or an attribute (`name=`) to avoid prose false positives like `a<b`. */
const HTML_SHORT_TAG = /<(?:a|b|i|u|s|p|q|br|hr|base)(?:\s*\/?>|\s+[a-z][a-z0-9:-]*\s*=)/i;
/** Common placeholder-like HTML element names matched when carrying an attribute (`name=`). */
const HTML_ATTR_TAG = /<(?:code|data|map|var|time|source|track|area|param)\s+[a-z][a-z0-9:-]*\s*=/i;
/** Errs on the side of "yes": a lost label is better than a page of markup in an interface. */
function labelHasMarkup(text) {
    const plain = text
        .replace(/&(?:lt|#0*60|#x0*3c);?/gi, "<")
        .replace(/&(?:gt|#0*62|#x0*3e);?/gi, ">")
        .trimStart();
    return (/<!doctype|<!--|<!\[cdata|<\?xml/i.test(plain) ||
        /<\/[a-z][a-z0-9:-]*\s*>/i.test(plain) ||
        HTML_TAG_ANYWHERE.test(plain) ||
        HTML_SHORT_TAG.test(plain) ||
        HTML_ATTR_TAG.test(plain));
}
const EVENT_PREFIX = /^[^\S\r\n\u2028\u2029]*(?:data|event|id):/im;
function hasPayload(text, truncated) {
    if (/[{\[]/.test(text))
        return true;
    for (const line of text.split(/[\r\n]/)) {
        const value = line.trim();
        if (truncated && value.startsWith('"'))
            return true;
        if (!/^["\dtfn-]/.test(value))
            continue;
        try {
            JSON.parse(value);
            return true;
        }
        catch {
            // Ordinary prose can also start like a JSON scalar.
        }
    }
    return false;
}
function containsEvent(value) {
    const pending = [value];
    while (pending.length) {
        const item = pending.pop();
        if (typeof item !== "object" || item === null)
            continue;
        if ("stream" in item && "sequence" in item)
            return true;
        for (const child of Object.values(item))
            pending.push(child);
    }
    return false;
}
/** Non-whitespace C0/C1/DEL control characters (excluding NUL, which rejects the string). */
const STRIP_CONTROL = /[\u0001-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f]/g;
function textOf(value, kind = "message") {
    if (typeof value !== "string" || value.includes("\u0000"))
        return undefined;
    const clean = value.replace(STRIP_CONTROL, "");
    const text = clean.replace(/\s+/g, " ").trim();
    if (!text)
        return undefined;
    if (kind === "label")
        return labelHasMarkup(text) ? undefined : text;
    if (EVENT_PREFIX.test(clean) || !/\p{L}/u.test(clean) || hasPayload(clean, kind === "preview"))
        return undefined;
    return looksLikeMarkup(text) ? undefined : text;
}
function firstText(fields, names) {
    for (const field of fields) {
        for (const name of names) {
            const text = textOf(field[name]);
            if (text !== undefined)
                return text;
        }
    }
    return undefined;
}
function labelOf(value) {
    const text = textOf(value, "label");
    return text !== undefined && text.length <= MAX_LABEL_LENGTH ? text : undefined;
}
function retryHint(fields) {
    for (const field of fields) {
        for (const [name, factor] of [
            ["retry_after_ms", 1],
            ["retryAfterMs", 1],
            ["retry_after", 1000],
            ["retryAfter", 1000],
        ]) {
            const value = field[name];
            if (typeof value === "number" && Number.isFinite(value) && value >= 0) {
                return Math.min(MAX_RETRY_AFTER_MS, Math.ceil(value * factor));
            }
        }
    }
    return undefined;
}
function describeJson(status, value, problem, truncated) {
    const mark = truncated ? ({ truncated: true }) : {};
    if (typeof value === "string" && looksLikeMarkup(value)) {
        return { details: { status, body: "html", ...mark } };
    }
    if (!isFields(value))
        return { details: { status, body: "json", ...mark } };
    // An event of a stream is no error description.
    if ("sequence" in value && "stream" in value)
        return { details: { status, body: "unusable", ...mark } };
    const first = Array.isArray(value.errors) ? value.errors[0] : undefined;
    const inner = isFields(value.error) ? value.error : isFields(first) ? first : undefined;
    if (inner !== undefined && "sequence" in inner && "stream" in inner) {
        return { details: { status, body: "unusable", ...mark } };
    }
    const fields = inner === undefined ? [value] : [inner, value];
    // Unrelated event content rules out prose, but does not invalidate independent fields.
    const message = truncated || containsEvent(value) ? undefined : firstText(fields, problem ? ["detail", "title", "message"] : ["message", "detail", "error_description", "error", "title"]);
    const code = fields
        .map(({ code }) => (typeof code === "number" && Number.isFinite(code) ? code : labelOf(code)))
        .find((item) => item !== undefined) ??
        (value.error_description === undefined ? undefined : labelOf(value.error));
    const type = fields
        .map(({ type }) => labelOf(type))
        .find((item) => item !== undefined && item !== "about:blank");
    const retryAfterMs = retryHint(fields);
    return {
        details: {
            status,
            body: "json",
            ...(message !== undefined && { message }),
            ...(code !== undefined && { code }),
            ...(type !== undefined && { type }),
            ...mark,
        },
        ...(retryAfterMs !== undefined && { retryAfterMs }),
    };
}
/**
 * Keeps at most 16 KiB of a refused response and takes out what a person can use. The status decides what happens
 * next; the body never does. Markup never becomes a message. `notice` reads the body whatever its type is.
 */
export async function readHttpError(response, signal, notice = false) {
    if (signal?.aborted) {
        void response.body?.cancel().catch(() => { });
        signal.throwIfAborted();
    }
    const { status } = response;
    const mediaType = (response.headers.get("content-type") ?? "").split(";")[0].trim().toLowerCase();
    const html = mediaType === "text/html" ||
        mediaType === "application/xhtml+xml" ||
        mediaType === "image/svg+xml";
    const json = /[/+]json$/.test(mediaType);
    const known = json || mediaType === "" || mediaType === "text/plain";
    const sniffOnly = mediaType === "application/octet-stream" ||
        mediaType === "application/xml" ||
        mediaType === "text/xml";
    if (!known && !html && !sniffOnly && !notice) {
        void response.body?.cancel().catch(() => { });
        return { details: { status, body: "unusable" }, retryAfterMs: undefined, text: undefined };
    }
    const { bytes, ended } = await readPrefix(response, signal, notice, prefix => describe(prefix, "preview").details.message !== undefined);
    return describe(bytes, ended);
    function describe(bytes, ended) {
        const truncated = ended === "limit";
        const only = (body, text) => ({
            details: { status, body, ...(truncated && { truncated: true }) },
            retryAfterMs: undefined,
            text,
        });
        const text = decode(bytes, truncated || ended === "preview");
        if (html)
            return only("html", text);
        if (!known) {
            return only(text !== undefined && looksLikeMarkup(text) ? "html" : "unusable", text);
        }
        if (text === undefined)
            return only("unusable", text);
        if (text.trim() === "")
            return only(ended === "end" ? "empty" : "unusable", text);
        if (json || /^\s*[{[]/.test(text)) {
            try {
                const { details, retryAfterMs } = describeJson(status, JSON.parse(text), mediaType === "application/problem+json", truncated);
                return { details, retryAfterMs, text };
            }
            catch {
                return only(looksLikeMarkup(text) ? "html" : "unusable", text);
            }
        }
        if (looksLikeMarkup(text))
            return only("html", text);
        const message = textOf(text, truncated ? "preview" : "message");
        // Lines of an event stream, bytes that are no text, or a text whose end never came.
        if (message === undefined || ended === "broken") {
            return only("unusable", text);
        }
        return {
            details: {
                status,
                body: "text",
                message,
                ...(truncated && { truncated: true }),
            },
            retryAfterMs: undefined,
            text,
        };
    }
}
