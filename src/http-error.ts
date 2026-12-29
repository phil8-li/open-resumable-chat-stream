import type { HttpErrorDetails } from "./decoder.js"

/** Most bytes of an error response that are kept. */
const BODY_LIMIT_BYTES = 16_384
/** Longest wait for the whole body, so that a slow server cannot hold back a reconnect. */
const BODY_TIMEOUT_MS = 1000
const MAX_RETRY_AFTER_MS = 0x7fffffff
const MAX_LABEL_LENGTH = 256

export type HttpErrorBody = {
  details: HttpErrorDetails
  /** A hint in the body. Only for a status that a retry can fix, and only without a valid `Retry-After`. */
  retryAfterMs: number | undefined
  /** The decoded body, for the notice of a 409 or 410. Never leaves the adapter. */
  text: string | undefined
}

/** Adds the details to an error. Without them the error stays as it always was. */
export function withHttp<E extends Error>(error: E, details: HttpErrorDetails | undefined): E {
  return details === undefined ? error : Object.assign(error, { http: details })
}

type Fields = Record<string, unknown>

function isFields(value: unknown): value is Fields {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

/** "end": the whole body. "limit": cut at the limit. "broken": the connection or the time ended first. */
async function readPrefix(response: Response, signal: AbortSignal | undefined) {
  if (signal?.aborted) {
    void response.body?.cancel().catch(() => {})
    signal.throwIfAborted()
  }
  const chunks: Uint8Array[] = []
  let size = 0
  let ended: "end" | "limit" | "broken" = "broken"
  if (response.body === null) return { bytes: new Uint8Array(0), ended: "end" as const }
  const reader = response.body.getReader()
  let stop = () => {}
  const stopped = new Promise<undefined>((resolve) => {
    stop = () => resolve(undefined)
  })
  const deadline = performance.now() + BODY_TIMEOUT_MS
  const timer = setTimeout(stop, BODY_TIMEOUT_MS)
  signal?.addEventListener("abort", stop, { once: true })
  try {
    // The clock is read too: a source that always has an empty chunk ready would keep the timer from firing.
    while (!signal?.aborted && performance.now() < deadline) {
      const step = await Promise.race([reader.read(), stopped])
      if (step === undefined) break
      if (step.done) {
        ended = "end"
        break
      }
      const value = step.value
      const len = value?.byteLength ?? 0
      const room = BODY_LIMIT_BYTES - size
      if (len > 0 && room > 0) {
        const kept = new Uint8Array(value.subarray(0, room))
        chunks.push(kept)
        size += kept.byteLength
      }
      if (len > room) {
        ended = "limit"
        break
      }
    }
  } catch {
    // The status is still the error to report.
  } finally {
    clearTimeout(timer)
    signal?.removeEventListener("abort", stop)
    // Not awaited: a dead peer may never answer a close.
    if (ended !== "end") {
      void reader.cancel().catch(() => {})
    } else {
      try {
        reader.releaseLock()
      } catch {
        // Already released.
      }
    }
  }
  signal?.throwIfAborted()
  const bytes = new Uint8Array(size)
  let offset = 0
  for (const chunk of chunks) {
    bytes.set(chunk, offset)
    offset += chunk.byteLength
  }
  return { bytes, ended }
}

/** Strict UTF-8. Only a body that was cut at the limit may end inside a character, which is then left out. */
function decode(bytes: Uint8Array, cut: boolean): string | undefined {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes, { stream: cut })
  } catch {
    return undefined
  }
}

/** Errs on the side of "yes": a lost message is better than a page of markup in an interface. */
export function looksLikeMarkup(text: string): boolean {
  const plain = text
    .replace(/&(?:lt|#0*60|#x0*3c);?/gi, "<")
    .replace(/&(?:gt|#0*62|#x0*3e);?/gi, ">")
    .trimStart()
  return (
    /<!doctype|<!--|<!\[cdata|<\?xml|<\/?(?:html|head|body)(?=[\s>/]|$)/i.test(plain) ||
    /<\/[a-z][a-z0-9:-]*\s*>/i.test(plain) ||
    /<(?:br|hr|center|div|style|script|iframe|svg|img|meta|link|base|form|table)(?:\s[^<>]*)?\/?>/i.test(plain) ||
    /^<(?:a|b|p|i|u|h[1-6]|ul|ol|li|span|font|title|pre|main|section|article|header|footer|nav|div|noscript|svg|form|table|iframe|img|meta|link|script|style)(?=[\s>/]|$)/i.test(
      plain,
    )
  )
}

/** Non-whitespace C0/C1/DEL control characters (excluding NUL, which rejects the string). */
const STRIP_CONTROL = /[\u0001-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f]/g

function textOf(value: unknown): string | undefined {
  if (typeof value !== "string" || value.includes("\u0000")) return undefined
  const text = value.replace(STRIP_CONTROL, "").replace(/\s+/g, " ").trim()
  return text === "" || looksLikeMarkup(text) ? undefined : text
}

function firstText(fields: Fields[], names: string[]): string | undefined {
  for (const field of fields) {
    for (const name of names) {
      const text = textOf(field[name])
      if (text !== undefined) return text
    }
  }
  return undefined
}

function labelOf(value: unknown): string | undefined {
  const text = textOf(value)
  return text !== undefined && text.length <= MAX_LABEL_LENGTH ? text : undefined
}

function retryHint(fields: Fields[]): number | undefined {
  for (const field of fields) {
    for (const [name, factor] of [
      ["retry_after_ms", 1],
      ["retryAfterMs", 1],
      ["retry_after", 1000],
      ["retryAfter", 1000],
    ] as const) {
      const value = field[name]
      if (typeof value === "number" && Number.isFinite(value) && value >= 0) {
        return Math.min(MAX_RETRY_AFTER_MS, Math.ceil(value * factor))
      }
    }
  }
  return undefined
}

function describeJson(
  status: number,
  value: unknown,
  problem: boolean,
  truncated: boolean,
): { details: HttpErrorDetails; retryAfterMs?: number } {
  const mark = truncated ? ({ truncated: true as const }) : {}
  if (typeof value === "string" && looksLikeMarkup(value)) {
    return { details: { status, body: "html", ...mark } }
  }
  if (!isFields(value)) return { details: { status, body: "json", ...mark } }
  // An event of a stream is no error description.
  if ("sequence" in value && "stream" in value) return { details: { status, body: "unusable", ...mark } }
  const first: unknown = Array.isArray(value.errors) ? value.errors[0] : undefined
  const inner = isFields(value.error) ? value.error : isFields(first) ? first : undefined
  const fields = inner === undefined ? [value] : [inner, value]
  const message = firstText(
    fields,
    problem ? ["detail", "title", "message"] : ["message", "detail", "error_description", "error", "title"],
  )
  const code =
    fields
      .map(({ code }) => (typeof code === "number" && Number.isFinite(code) ? code : labelOf(code)))
      .find((item) => item !== undefined) ??
    (value.error_description === undefined ? undefined : labelOf(value.error))
  const type = fields
    .map(({ type }) => labelOf(type))
    .find((item) => item !== undefined && item !== "about:blank")
  const retryAfterMs = retryHint(fields)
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
  }
}

/**
 * Reads at most 16 KiB of a refused response and takes out what a person can use. The status decides what happens
 * next; the body never does. Markup never becomes a message. `notice` reads the body whatever its type is.
 */
export async function readHttpError(
  response: Response,
  signal: AbortSignal | undefined,
  notice = false,
): Promise<HttpErrorBody> {
  if (signal?.aborted) {
    void response.body?.cancel().catch(() => {})
    signal.throwIfAborted()
  }
  const { status } = response
  const mediaType = (response.headers.get("content-type") ?? "").split(";")[0]!.trim().toLowerCase()
  const html =
    mediaType === "text/html" ||
    mediaType === "application/xhtml+xml" ||
    mediaType === "image/svg+xml"
  const json = /[/+]json$/.test(mediaType)
  const known = json || mediaType === "" || mediaType === "text/plain"
  const sniffOnly =
    mediaType === "application/octet-stream" ||
    mediaType === "application/xml" ||
    mediaType === "text/xml"
  if (!known && !html && !sniffOnly && !notice) {
    void response.body?.cancel().catch(() => {})
    return { details: { status, body: "unusable" }, retryAfterMs: undefined, text: undefined }
  }
  const { bytes, ended } = await readPrefix(response, signal)
  const truncated = ended === "limit"
  const only = (body: HttpErrorDetails["body"], text?: string): HttpErrorBody => ({
    details: { status, body, ...(truncated && { truncated: true as const }) },
    retryAfterMs: undefined,
    text,
  })
  const text = decode(bytes, truncated)
  if (html) return only("html", text)
  if (!known) {
    return only(text !== undefined && looksLikeMarkup(text) ? "html" : "unusable", text)
  }
  if (text === undefined) return only("unusable", text)
  if (text.trim() === "") return only(ended === "end" ? "empty" : "unusable", text)
  if (json || /^\s*[{[]/.test(text)) {
    try {
      const { details, retryAfterMs } = describeJson(
        status,
        JSON.parse(text),
        mediaType === "application/problem+json",
        truncated,
      )
      return { details, retryAfterMs, text }
    } catch {
      return only(looksLikeMarkup(text) ? "html" : "unusable", text)
    }
  }
  if (looksLikeMarkup(text)) return only("html", text)
  const message = textOf(text)
  // Lines of an event stream, bytes that are no text, or a text whose end never came.
  if (message === undefined || ended === "broken" || /^(?:data|event):/m.test(text)) {
    return only("unusable", text)
  }
  return {
    details: {
      status,
      body: "text",
      message,
      ...(truncated && { truncated: true as const }),
    },
    retryAfterMs: undefined,
    text,
  }
}
