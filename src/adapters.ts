import { CHAT_STREAM_MAX_FRAME_BYTES, ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js"
import { readHttpError, withHttp, type HttpErrorBody } from "./http-error.js"
import {
  ReplayWindowExpiredError,
  StreamInterruptedError,
  type ReplayExpiryReason,
} from "./sequence.js"
import {
  decodeWireLine,
  encode,
  isBlankLine,
  isEpoch,
  type Cursor,
  type Frame,
} from "./wire.js"

export type { HttpErrorDetails } from "./decoder.js"
export type { Cursor, Frame } from "./wire.js"

const UTF8_ENCODER = new TextEncoder()
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true })
const NOTICE_BODY_LIMIT_BYTES = 4096
const NOTICE_BODY_TIMEOUT_MS = 1000
const MAX_RETRY_AFTER_MS = 0x7fffffff
const INITIAL_SSE_LINE_BUFFER = 512
// Allow leading UTF-8 BOM (3 bytes) plus "data: " prefix (6 bytes) on top of maxBytes.
const SSE_LINE_PREFIX_ALLOWANCE = 9
const MESSAGE_SLAB_BYTES = 8192
const BLOB_OVERHEAD_BYTES = 256
const LF_BYTE = Uint8Array.of(10)
const CLOSED = Symbol("closed")

/**
 * Lets `close()` end every open wait at once. Each wait has a promise of its own. A race against one promise
 * that lives as long as the connection would keep the result of every race, so every chunk, until the end.
 */
function createGate() {
  const waiting = new Set<() => void>()
  let closed = false
  return {
    close(): void {
      closed = true
      for (const wake of waiting) wake()
      waiting.clear()
    },
    /** The result of `operation`, or CLOSED. After a close, a late result or error is ignored. */
    wait<V>(operation: PromiseLike<V> | V): Promise<V | typeof CLOSED> {
      return new Promise((resolve, reject) => {
        const wake = () => resolve(CLOSED)
        if (closed) wake()
        else waiting.add(wake)
        Promise.resolve(operation).then(
          (value) => {
            waiting.delete(wake)
            resolve(value)
          },
          (error) => {
            waiting.delete(wake)
            reject(error)
          },
        )
      })
    },
  }
}

/** Answers calls of `next()` in their order, as a generator does. `close` must end a `take` that waits. */
function iteratorOf(
  take: () => Promise<IteratorResult<Uint8Array>>,
  close: () => Promise<void> | void,
): AsyncIterator<Uint8Array> {
  let last: Promise<unknown> = Promise.resolve()
  return {
    next() {
      const result = last.then(take)
      last = result.catch(() => {})
      return result
    },
    async return() {
      await close()
      return { value: undefined, done: true }
    },
    async throw(err) {
      await close()
      throw err
    },
  }
}

function copyBytes(chunk: Uint8Array, offset = 0): Uint8Array {
  const view = offset === 0 ? chunk : chunk.subarray(offset)
  const copy = new Uint8Array(view.byteLength)
  copy.set(view)
  return copy
}

function describeValueType(value: unknown): string {
  if (value === null) return "null"
  if (value === undefined) return "undefined"
  const t = typeof value
  if (t !== "object") return t
  if (Array.isArray(value)) return "Array"
  const tag = Object.prototype.toString.call(value).slice(8, -1)
  return tag === "Object" ? "object" : tag
}

function isByteChunk(value: unknown): value is Uint8Array {
  return (
    value instanceof Uint8Array ||
    (ArrayBuffer.isView(value) && (value as { BYTES_PER_ELEMENT?: unknown }).BYTES_PER_ELEMENT === 1)
  )
}

function isNonNegSafeInt(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0
}

const day = "(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)"
const month = "(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
const time = "(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
const date = "(?:0[1-9]|[12][0-9]|3[01])"
// Only HTTP dates with an unambiguous four-digit year.
const HTTP_DATE = new RegExp(
  `^(?:${day}, ${date} ${month} [0-9]{4} ${time} GMT|` +
  `${day} ${month} (?: [1-9]|${date}) ${time} [0-9]{4})$`,
)

function parseRetryAfterMs(header: string | null, strict = false): number | undefined {
  if (!header) return undefined
  const trimmed = header.trim()
  if (trimmed.length === 0) return undefined
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed)
    if (!Number.isFinite(seconds)) return MAX_RETRY_AFTER_MS
    return Math.min(MAX_RETRY_AFTER_MS, seconds * 1000)
  }
  // Date.parse also accepts partial dates. With body hints enabled require an HTTP-date.
  if (strict && !HTTP_DATE.test(trimmed)) return undefined
  // asctime has no zone suffix. HTTP dates always use GMT.
  const asctime = strict && !trimmed.includes(",")
  const timestamp = Date.parse(asctime ? trimmed + " GMT" : trimmed)
  if (Number.isNaN(timestamp)) return undefined
  if (strict) {
    // Date.parse normalizes impossible dates into the following month.
    const parts = trimmed.split(/[- ,]+/)
    const parsed = new Date(timestamp)
    if (parsed.getUTCDate() !== Number(parts[asctime ? 2 : 1]) ||
        !parsed.toUTCString().startsWith(trimmed.slice(0, 3))) return undefined
  }
  return Math.min(MAX_RETRY_AFTER_MS, Math.max(0, timestamp - Date.now()))
}

async function cancelBody(response: Response): Promise<void> {
  try {
    await response.body?.cancel()
  } catch {
    // The response is refused anyway.
  }
}

function mergeChunks(chunks: Uint8Array[], total: number): Uint8Array {
  const merged = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) {
    merged.set(chunk, offset)
    offset += chunk.byteLength
  }
  return merged
}

function isCompleteLineOrNonJson(text: string): boolean {
  const trimmed = text.replace(/^\uFEFF/, "").trimStart()
  if (!trimmed.startsWith("{")) return true
  try {
    const parsed = JSON.parse(trimmed)
    return parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)
  } catch {
    return false
  }
}

async function readBodyPrefix(
  response: Response,
  limit: number,
  signal?: AbortSignal,
): Promise<string | undefined> {
  const body = response.body
  if (!body) return undefined
  if (signal?.aborted) throw createAbortError(signal)
  const reader = body.getReader()
  const chunks: Uint8Array[] = []
  let total = 0
  let finished = false
  let stopped = false
  const gate = createGate()
  const stop = () => {
    if (stopped) return
    stopped = true
    gate.close()
    void reader.cancel().catch(() => {})
  }
  const timer = setTimeout(stop, NOTICE_BODY_TIMEOUT_MS)
  signal?.addEventListener("abort", stop, { once: true })

  try {
    while (total < limit && !stopped) {
      const step = await gate.wait(reader.read())
      if (step === CLOSED) break
      if (step.done) {
        finished = true
        break
      }
      const value = step.value
      if (!value || value.byteLength === 0) continue
      const remaining = limit - total
      const slice = value.byteLength > remaining ? value.subarray(0, remaining) : value
      const lf = slice.indexOf(10)
      if (lf >= 0) {
        const upToLf = slice.subarray(0, lf)
        if (upToLf.byteLength > 0) {
          chunks.push(copyBytes(upToLf))
          total += upToLf.byteLength
        }
        try {
          const decoded = UTF8_DECODER.decode(mergeChunks(chunks, total))
          if (isCompleteLineOrNonJson(decoded)) {
            return decoded
          }
        } catch {
          return undefined
        }
        // Keep the LF and any bytes after it in case the server sent multi-line JSON.
        const rest = slice.subarray(lf)
        chunks.push(copyBytes(rest))
        total += rest.byteLength
        if (value.byteLength > remaining) break
        continue
      }
      chunks.push(copyBytes(slice))
      total += slice.byteLength
      if (value.byteLength > remaining) break
    }
  } catch {
    if (signal?.aborted) throw createAbortError(signal)
    return undefined
  } finally {
    clearTimeout(timer)
    signal?.removeEventListener("abort", stop)
    if (!finished) {
      await reader.cancel().catch(() => {})
    }
    try {
      reader.releaseLock()
    } catch {
      // Already released.
    }
  }
  if (signal?.aborted) throw createAbortError(signal)
  if (total === 0) return undefined
  try {
    return UTF8_DECODER.decode(mergeChunks(chunks, total))
  } catch {
    return undefined
  }
}

async function* emptySource(): AsyncGenerator<Uint8Array> {}

function createAbortError(signal?: AbortSignal): unknown {
  if (signal?.reason !== undefined) return signal.reason
  if (typeof DOMException === "function") {
    return new DOMException("The operation was aborted.", "AbortError")
  }
  const err = new Error("The operation was aborted.")
  err.name = "AbortError"
  return err
}

function combineSignals(
  a: AbortSignal | null | undefined,
  b: AbortSignal | undefined,
): { signal: AbortSignal | undefined; cleanup: () => void } {
  if (!a) return { signal: b, cleanup: () => {} }
  if (!b) return { signal: a, cleanup: () => {} }
  if (a === b) return { signal: a, cleanup: () => {} }
  const anyFn = (AbortSignal as { any?: (signals: AbortSignal[]) => AbortSignal }).any
  if (typeof anyFn === "function") {
    return { signal: anyFn([a, b]), cleanup: () => {} }
  }
  const controller = new AbortController()
  let cleaned = false
  const cleanup = () => {
    if (cleaned) return
    cleaned = true
    a.removeEventListener("abort", abortA)
    b.removeEventListener("abort", abortB)
  }
  const abortA = () => {
    cleanup()
    controller.abort(a.reason)
  }
  const abortB = () => {
    cleanup()
    controller.abort(b.reason)
  }
  if (a.aborted) {
    controller.abort(a.reason)
    return { signal: controller.signal, cleanup: () => {} }
  }
  if (b.aborted) {
    controller.abort(b.reason)
    return { signal: controller.signal, cleanup: () => {} }
  }
  a.addEventListener("abort", abortA, { once: true })
  b.addEventListener("abort", abortB, { once: true })
  return { signal: controller.signal, cleanup }
}

export type FetchFramesRequest = {
  url: string | URL
  init?: RequestInit
}

export type FetchFramesOptions = {
  request: (
    cursor: Cursor,
    signal?: AbortSignal,
  ) => FetchFramesRequest | Promise<FetchFramesRequest>
  fetch?: typeof globalThis.fetch
  maxBytes?: number
  /** Keep up to 16 KiB of a refused response and put what it says into `error.http` (default false). */
  errorDetails?: boolean
}

/**
 * Create a `connect` function for `readResumableFrames` backed by `fetch`.
 * Classifies HTTP status codes and Content-Type so transient outages retry,
 * expired replay windows trigger resync, and bad requests fail immediately.
 */
export function fetchFrames(
  options: FetchFramesOptions,
): (cursor: Cursor, signal?: AbortSignal) => Promise<AsyncIterable<Uint8Array>> {
  if (!options || typeof options.request !== "function") {
    throw new ChatProtocolError("fetchFrames requires a request function.", "INVALID_OPTIONS")
  }
  const fetchFn = options.fetch ?? globalThis.fetch
  if (typeof fetchFn !== "function") {
    throw new ChatProtocolError("fetchFrames requires a fetch implementation.", "INVALID_OPTIONS")
  }
  if (
    options.maxBytes !== undefined &&
    (!Number.isSafeInteger(options.maxBytes) || options.maxBytes < 1)
  ) {
    throw new ChatProtocolError("The chat frame limit maxBytes is invalid.", "INVALID_OPTIONS")
  }
  if (options.errorDetails !== undefined && typeof options.errorDetails !== "boolean") {
    throw new ChatProtocolError("Invalid errorDetails", "INVALID_OPTIONS")
  }
  const errorDetails = options.errorDetails === true

  return async (cursor: Cursor, signal?: AbortSignal): Promise<AsyncIterable<Uint8Array>> => {
    const req = await options.request(cursor, signal)
    const { signal: mergedSignal, cleanup } = combineSignals(req.init?.signal, signal)
    const init: RequestInit | undefined =
      mergedSignal !== undefined ? { ...req.init, signal: mergedSignal } : req.init
    let response: Response
    try {
      response = await fetchFn(req.url, init)
    } catch (err) {
      cleanup()
      throw err
    }

    const status = response.status
    if (status === 204) {
      await cancelBody(response)
      cleanup()
      return emptySource()
    }

    if (status >= 200 && status < 300) {
      const contentType = response.headers.get("content-type") ?? ""
      const mediaType = contentType.split(";")[0].trim().toLowerCase()
      if (mediaType === "text/html") {
        const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), errorDetails)
        let htmlDetails: HttpErrorBody | undefined
        if (errorDetails) {
          try {
            htmlDetails = await readHttpError(response, mergedSignal)
          } finally {
            cleanup()
          }
        } else {
          await cancelBody(response)
          cleanup()
        }
        throw withHttp(
          new StreamInterruptedError(
            `HTTP ${status} returned text/html.`,
            "HTTP_STATUS",
            retryAfterMs,
          ),
          htmlDetails?.details,
        )
      }
      if (response.body === null) {
        cleanup()
        return emptySource()
      }
      const bytes = createReadableStreamIterable(response.body, cleanup)
      if (mediaType === "text/event-stream") {
        return fromSse(
          bytes,
          options.maxBytes !== undefined ? { maxBytes: options.maxBytes } : undefined,
        )
      }
      return bytes
    }

    const replayGone = status === 409 || status === 410
    let http: HttpErrorBody | undefined
    if (errorDetails) {
      try {
        http = await readHttpError(response, mergedSignal, replayGone)
      } finally {
        cleanup()
      }
    }

    if (replayGone) {
      let prefix: string | undefined
      if (http !== undefined) {
        // A notice is one line. A pretty-printed one is the whole text.
        const line = http.text?.trimStart().split("\n", 1)[0]
        prefix = line !== undefined && isCompleteLineOrNonJson(line) ? line : http.text
      } else {
        try {
          prefix = await readBodyPrefix(response, NOTICE_BODY_LIMIT_BYTES, mergedSignal)
        } finally {
          cleanup()
        }
      }
      let requested = cursor.afterSequence
      let earliest = 0
      let latest = 0
      let reason: ReplayExpiryReason | undefined
      let epoch: string | undefined
      if (prefix !== undefined) {
        try {
          const parsed = JSON.parse(prefix)
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            if (isNonNegSafeInt(parsed.requested)) requested = parsed.requested
            else if (isNonNegSafeInt(parsed.requestedAfterSequence)) {
              requested = parsed.requestedAfterSequence
            }
            if (isNonNegSafeInt(parsed.earliest)) earliest = parsed.earliest
            else if (isNonNegSafeInt(parsed.earliestSequence)) earliest = parsed.earliestSequence
            if (isNonNegSafeInt(parsed.latest)) latest = parsed.latest
            else if (isNonNegSafeInt(parsed.latestSequence)) latest = parsed.latestSequence
            if (
              parsed.reason === "evicted" ||
              parsed.reason === "ahead" ||
              parsed.reason === "epoch"
            ) {
              reason = parsed.reason
            }
            if (isEpoch(parsed.epoch)) epoch = parsed.epoch
          }
        } catch {
          // Ignore unparseable notice body; fall back to cursor and zeros.
        }
      }
      throw withHttp(
        new ReplayWindowExpiredError({
          stream: cursor.stream,
          requestedAfterSequence: requested,
          earliestSequence: earliest,
          latestSequence: latest,
          message: `HTTP ${status}: replay window expired.`,
          ...(reason !== undefined && { reason }),
          ...(epoch !== undefined && { epoch }),
        }),
        http?.details,
      )
    }

    if (status === 408 || status === 425 || status === 429 || (status >= 500 && status < 600)) {
      const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), errorDetails) ?? http?.retryAfterMs
      if (http === undefined) await cancelBody(response)
      cleanup()
      throw withHttp(
        new StreamInterruptedError(`HTTP ${status} response.`, "HTTP_STATUS", retryAfterMs),
        http?.details,
      )
    }

    if (http === undefined) await cancelBody(response)
    cleanup()
    throw withHttp(
      new ChatProtocolError(`HTTP ${status} request rejected.`, "REQUEST_REJECTED"),
      http?.details,
    )
  }
}

function createReadableStreamIterable(
  stream: ReadableStream<Uint8Array>,
  onCleanup?: () => void,
): AsyncIterable<Uint8Array> {
  return {
    [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
      const reader = stream.getReader()
      let closed = false
      let finished = false
      let closePromise: Promise<void> | undefined
      const gate = createGate()

      const runCleanup = () => {
        if (onCleanup !== undefined) {
          const fn = onCleanup
          onCleanup = undefined
          fn()
        }
      }

      const close = (): Promise<void> => {
        if (closePromise !== undefined) return closePromise
        closed = true
        gate.close()
        closePromise = (async () => {
          try {
            if (!finished) {
              await reader.cancel().catch(() => {})
            }
          } finally {
            try {
              reader.releaseLock()
            } catch {
              // Already released.
            }
            runCleanup()
          }
        })()
        return closePromise
      }

      return iteratorOf(async () => {
        while (!closed) {
          let step: ReadableStreamReadResult<Uint8Array> | typeof CLOSED
          try {
            step = await gate.wait(reader.read())
          } catch (err) {
            finished = true
            await close()
            throw err
          }
          if (step === CLOSED) return { value: undefined, done: true }
          if (step.done) {
            finished = true
            await close()
            return { value: undefined, done: true }
          }
          if (closed) {
            return { value: undefined, done: true }
          }
          if (step.value !== undefined) {
            return { value: step.value, done: false }
          }
        }
        return { value: undefined, done: true }
      }, close)
    },
  }
}

/**
 * Adapt a Web `ReadableStream<Uint8Array>` using an explicit reader loop.
 * Works in engines that do not implement `Symbol.asyncIterator` on `ReadableStream`.
 */
export function fromReadableStream(
  stream: ReadableStream<Uint8Array>,
): AsyncIterable<Uint8Array> {
  return createReadableStreamIterable(stream)
}

export type MessageEventLike = {
  data?: unknown
  code?: number
  wasClean?: boolean
  reason?: string
}

export type MessageSource = {
  addEventListener(type: string, listener: (event: MessageEventLike) => void): void
  removeEventListener(type: string, listener: (event: MessageEventLike) => void): void
  start?: () => void
  close?: () => void
}

export type FromMessagesOptions = {
  /** Maximum buffered bytes before closing the source and throwing StreamInterruptedError (default 8 MiB). */
  maxBufferedBytes?: number
  signal?: AbortSignal
}

function ensureTrailingLf(bytes: Uint8Array, copy: boolean): Uint8Array {
  const len = bytes.byteLength
  if (len > 0 && bytes[len - 1] === 10) {
    return copy ? copyBytes(bytes) : bytes
  }
  const out = new Uint8Array(len + 1)
  if (len > 0) out.set(bytes)
  out[len] = 10
  return out
}

function isBlobLike(value: unknown): value is { size: number; arrayBuffer: () => Promise<ArrayBuffer> } {
  if (typeof Blob !== "undefined" && value instanceof Blob) return true
  return (
    value !== null &&
    typeof value === "object" &&
    typeof (value as { size?: unknown }).size === "number" &&
    typeof (value as { arrayBuffer?: unknown }).arrayBuffer === "function"
  )
}

type MessageQueueItem =
  | { kind: "bytes"; bytes: Uint8Array; charged: number }
  | { kind: "slab"; buf: Uint8Array; len: number; charged: number }
  | { kind: "blob"; promise: Promise<Uint8Array>; charged: number }

/**
 * Adapt a push-based message source (`WebSocket`, `MessagePort`, `Worker`, or custom event target)
 * into a bounded `AsyncIterable<Uint8Array>`. Adds a trailing LF when a message lacks one.
 */
export function fromMessages(
  port: MessageSource,
  options: FromMessagesOptions = {},
): AsyncIterable<Uint8Array> {
  if (
    !port ||
    typeof port.addEventListener !== "function" ||
    typeof port.removeEventListener !== "function"
  ) {
    throw new ChatProtocolError(
      "fromMessages requires an object with addEventListener and removeEventListener.",
      "INVALID_OPTIONS",
    )
  }
  const maxBufferedBytes = options.maxBufferedBytes ?? CHAT_STREAM_MAX_FRAME_BYTES
  if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 1) {
    throw new ChatProtocolError("The message buffer limit maxBufferedBytes is invalid.", "INVALID_OPTIONS")
  }
  const signal = options.signal

  const queue: MessageQueueItem[] = []
  let queueHead = 0
  let bufferedBytes = 0
  let closed = false
  let iteratorClosed = false
  let failure: unknown = undefined
  let immediateFailure = false
  /** Ends the wait for a message. */
  let wake = () => {}
  /** Ends the wait for a Blob, whose bytes may never arrive. */
  const gate = createGate()

  /** What the port already sent stays in the queue. */
  const closePort = () => {
    port.removeEventListener("message", onMessage)
    port.removeEventListener("close", onClose)
    port.removeEventListener("error", onError)
    if (closed) return
    closed = true
    if (typeof port.close === "function") {
      try {
        port.close()
      } catch {
        // Already closed.
      }
    }
  }

  /** Drops the queue and ends every wait. An abort can still do this after the port closed. */
  const stop = () => {
    queue.length = queueHead = bufferedBytes = 0
    closePort()
    signal?.removeEventListener("abort", onAbort)
    gate.close()
    wake()
  }

  const closeIterator = () => {
    iteratorClosed = true
    stop()
  }

  const failImmediate = (err: unknown) => {
    // Goes before a failure of the port, which comes after its messages.
    failure = err
    immediateFailure = true
    stop()
  }

  const pushBytes = (bytes: Uint8Array) => {
    const len = bytes.byteLength
    if (len > maxBufferedBytes - bufferedBytes) {
      failImmediate(
        new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"),
      )
      return
    }
    bufferedBytes += len
    if (queueHead < queue.length && len <= MESSAGE_SLAB_BYTES) {
      const tail = queue[queue.length - 1]
      if (tail.kind === "slab" && tail.len + len <= tail.buf.byteLength) {
        tail.buf.set(bytes, tail.len)
        tail.len += len
        tail.charged += len
        wake()
        return
      }
      if (tail.kind === "bytes" && tail.bytes.byteLength + len <= MESSAGE_SLAB_BYTES) {
        const cap = Math.min(MESSAGE_SLAB_BYTES, maxBufferedBytes)
        if (tail.bytes.byteLength + len <= cap) {
          const buf = new Uint8Array(cap)
          buf.set(tail.bytes, 0)
          buf.set(bytes, tail.bytes.byteLength)
          queue[queue.length - 1] = {
            kind: "slab",
            buf,
            len: tail.bytes.byteLength + len,
            charged: tail.charged + len,
          }
          wake()
          return
        }
      }
    }
    queue.push({ kind: "bytes", bytes, charged: len })
    wake()
  }

  const onMessage = (event: MessageEventLike) => {
    if (closed || iteratorClosed || failure !== undefined) return
    const data = event?.data
    if (typeof data === "string") {
      if (data.length === 0) {
        pushBytes(LF_BYTE)
        return
      }
      const text = data.endsWith("\n") ? data : `${data}\n`
      pushBytes(UTF8_ENCODER.encode(text))
      return
    }
    if (data instanceof ArrayBuffer || Object.prototype.toString.call(data) === "[object ArrayBuffer]") {
      const view = new Uint8Array(data as ArrayBuffer)
      pushBytes(ensureTrailingLf(view, true))
      return
    }
    if (ArrayBuffer.isView(data)) {
      const view = new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
      pushBytes(ensureTrailingLf(view, true))
      return
    }
    if (isBlobLike(data)) {
      const overhead = queueHead < queue.length ? BLOB_OVERHEAD_BYTES : 0
      const charged = data.size + 1 + overhead
      if (charged > maxBufferedBytes - bufferedBytes) {
        failImmediate(
          new StreamInterruptedError("Message source exceeded maxBufferedBytes.", "STREAM_INCOMPLETE"),
        )
        return
      }
      bufferedBytes += charged
      const promise = data.arrayBuffer().then((ab) => ensureTrailingLf(new Uint8Array(ab), false))
      // After an abort or an overflow, nobody awaits it.
      promise.catch(() => {})
      queue.push({ kind: "blob", promise, charged })
      wake()
      return
    }
    failImmediate(
      new ChatProtocolError(
        `Expected message data to be string, ArrayBuffer, view, or Blob but got ${describeValueType(data)}.`,
        "INVALID_CHUNK",
      ),
    )
  }

  const onClose = (event?: MessageEventLike) => {
    closed = true
    const wasClean = event?.wasClean
    const code = event?.code
    if (
      failure === undefined &&
      (wasClean === false || (typeof code === "number" && code !== 1000 && code !== 1005))
    ) {
      const detail = typeof code === "number" ? ` (code ${code})` : ""
      failure = new StreamInterruptedError(
        `Message source closed before completion${detail}.`,
        "STREAM_INCOMPLETE",
      )
    }
    closePort()
    wake()
  }

  const onError = () => {
    if (failure === undefined) {
      failure = new StreamInterruptedError("Message source emitted an error.", "STREAM_INCOMPLETE")
    }
    closePort()
    wake()
  }

  const onAbort = () => {
    failImmediate(createAbortError(signal))
  }

  if (signal?.aborted) {
    onAbort()
  } else {
    port.addEventListener("message", onMessage)
    port.addEventListener("close", onClose)
    port.addEventListener("error", onError)
    signal?.addEventListener("abort", onAbort, { once: true })
    if (typeof port.start === "function") {
      port.start()
    }
  }

  // One for the port, because it has one queue.
  const iterator = iteratorOf(async () => {
    while (!iteratorClosed) {
      if (immediateFailure) {
        const err = failure
        closeIterator()
        throw err
      }
      if (queueHead < queue.length) {
        const item = queue[queueHead++]
        if (queueHead >= 64 && queueHead * 2 >= queue.length) {
          queue.splice(0, queueHead)
          queueHead = 0
        }
        if (item.kind === "bytes") {
          bufferedBytes -= item.charged
          return { value: item.bytes, done: false }
        }
        if (item.kind === "slab") {
          bufferedBytes -= item.charged
          return { value: item.buf.subarray(0, item.len), done: false }
        }
        let resolved: Uint8Array | typeof CLOSED
        try {
          resolved = await gate.wait(item.promise)
        } catch {
          bufferedBytes = Math.max(0, bufferedBytes - item.charged)
          closeIterator()
          throw new StreamInterruptedError("Failed to read Blob message.", "STREAM_INCOMPLETE")
        }
        bufferedBytes = Math.max(0, bufferedBytes - item.charged)
        // Closed by the consumer, or failed. The loop knows which.
        if (resolved === CLOSED || iteratorClosed || immediateFailure) continue
        return { value: resolved, done: false }
      }
      if (failure !== undefined) {
        const err = failure
        closeIterator()
        throw err
      }
      if (closed) {
        closeIterator()
        return { value: undefined, done: true }
      }
      await new Promise<void>((resolve) => {
        wake = resolve
      })
    }
    return { value: undefined, done: true }
  }, closeIterator)
  return { [Symbol.asyncIterator]: () => iterator }
}

export type FromSseOptions = {
  /** Maximum UTF-8 bytes per SSE event payload (default 8 MiB). */
  maxBytes?: number
}

/**
 * Convert a Server-Sent Events byte stream into NDJSON frames.
 * One frame per event. Comment lines become blank heartbeat lines (`\n`).
 * Handles CR, LF, CRLF, multi-line `data:` events, and a leading UTF-8 BOM.
 * Truncated lines or unterminated events at EOF raise `StreamInterruptedError` (`STREAM_INCOMPLETE`).
 * Receivers take their position from the frame itself, never from SSE `id:`.
 */
export function fromSse(
  source: AsyncIterable<Uint8Array>,
  options: FromSseOptions = {},
): AsyncIterable<Uint8Array> {
  const maxBytes = options.maxBytes ?? CHAT_STREAM_MAX_FRAME_BYTES
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) {
    throw new ChatProtocolError("The chat frame limit maxBytes is invalid.", "INVALID_OPTIONS")
  }
  const maxLineBytes = Math.min(Number.MAX_SAFE_INTEGER, maxBytes + SSE_LINE_PREFIX_ALLOWANCE)

  return {
    [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
      const iter = source[Symbol.asyncIterator]()
      let closed = false
      let innerDone = false
      let closePromise: Promise<void> | undefined
      const gate = createGate()

      let lineBuf = new Uint8Array(Math.min(maxLineBytes, INITIAL_SSE_LINE_BUFFER))
      let lineLen = 0
      let pendingCr = false
      let sawFirstLine = false
      let lastBomBytes = 0
      const dataLines: string[] = []
      let dataBytes = 0
      const outQueue: Uint8Array[] = []
      let outHead = 0
      /** Bad data. What came before it in the same chunk goes out first. */
      let failure: { error: unknown } | undefined

      const close = (): Promise<void> => {
        if (closePromise !== undefined) return closePromise
        closed = true
        failure = undefined
        outQueue.length = 0
        outHead = 0
        gate.close()
        closePromise = (async () => {
          if (!innerDone) {
            await iter.return?.().catch(() => {})
          }
        })()
        return closePromise
      }

      const appendLineBytes = (chunk: Uint8Array, start: number, end: number): void => {
        const count = end - start
        if (count === 0) return
        const required = lineLen + count
        if (required > maxLineBytes) {
          throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT")
        }
        if (required > lineBuf.byteLength) {
          const next = new Uint8Array(Math.min(maxLineBytes, Math.max(required, lineBuf.byteLength * 2)))
          next.set(lineBuf.subarray(0, lineLen))
          lineBuf = next
        }
        lineBuf.set(chunk.subarray(start, end), lineLen)
        lineLen = required
      }

      const decodeLine = (bytes: Uint8Array): string => {
        let text: string
        try {
          text = UTF8_DECODER.decode(bytes)
        } catch {
          throw new ChatProtocolError("The SSE stream returned invalid UTF-8.", "INVALID_UTF8")
        }
        lastBomBytes = 0
        if (!sawFirstLine) {
          sawFirstLine = true
          if (bytes.byteLength >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf) {
            lastBomBytes = 3
            if (text.length > 0 && text.charCodeAt(0) === 0xfeff) {
              return text.slice(1)
            }
          }
        }
        return text
      }

      const handleLine = (line: string, contentByteLen: number): void => {
        if (line.length === 0) {
          if (dataLines.length === 0) return
          const payload = dataLines.length === 1 ? dataLines[0] : dataLines.join(" ")
          dataLines.length = 0
          dataBytes = 0
          const out = UTF8_ENCODER.encode(`${payload}\n`)
          if (out.byteLength - 1 > maxBytes) {
            throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT")
          }
          outQueue.push(out)
          return
        }
        if (line.charCodeAt(0) === 58) {
          // SSE comment line -> NDJSON blank heartbeat line.
          outQueue.push(LF_BYTE)
          return
        }
        const colon = line.indexOf(":")
        const field = colon < 0 ? line : line.slice(0, colon)
        if (field === "data") {
          const hasSpace = colon >= 0 && line.charCodeAt(colon + 1) === 32
          const value = colon < 0 ? "" : hasSpace ? line.slice(colon + 2) : line.slice(colon + 1)
          const valueBytes = colon < 0 ? 0 : contentByteLen - (colon + (hasSpace ? 2 : 1))
          const added = (dataLines.length > 0 ? 1 : 0) + Math.max(0, valueBytes)
          if (dataBytes + added > maxBytes) {
            throw new ChatProtocolError("The SSE event exceeded the frame byte limit.", "FRAME_BYTE_LIMIT")
          }
          dataBytes += added
          dataLines.push(value)
        }
      }

      const processChunk = (chunk: Uint8Array): void => {
        if (!isByteChunk(chunk)) {
          throw new ChatProtocolError(
            `Expected Uint8Array chunks but got ${describeValueType(chunk)}. Convert the source with fromMessages() or fromSse().`,
            "INVALID_CHUNK",
          )
        }
        const len = chunk.byteLength
        if (len === 0) return
        let i = 0
        if (pendingCr) {
          pendingCr = false
          if (chunk[0] === 10) i = 1
        }
        let segStart = i
        while (i < len) {
          const b = chunk[i]
          if (b === 10 || b === 13) {
            let line: string
            let rawLen: number
            if (lineLen === 0) {
              rawLen = i - segStart
              if (rawLen > maxLineBytes) {
                throw new ChatProtocolError(
                  "The SSE event exceeded the frame byte limit.",
                  "FRAME_BYTE_LIMIT",
                )
              }
              lastBomBytes = 0
              line = rawLen === 0 ? "" : decodeLine(chunk.subarray(segStart, i))
              if (!sawFirstLine) sawFirstLine = true
            } else {
              appendLineBytes(chunk, segStart, i)
              rawLen = lineLen
              lineLen = 0
              line = decodeLine(lineBuf.subarray(0, rawLen))
            }
            if (b === 13) {
              if (i + 1 < len) {
                if (chunk[i + 1] === 10) i++
              } else {
                pendingCr = true
              }
            }
            segStart = i + 1
            handleLine(line, rawLen - lastBomBytes)
          }
          i++
        }
        if (segStart < len) {
          appendLineBytes(chunk, segStart, len)
        }
      }

      return iteratorOf(async () => {
        while (true) {
          if (outHead < outQueue.length) {
            const value = outQueue[outHead++]
            if (outHead === outQueue.length) {
              outQueue.length = 0
              outHead = 0
            }
            return { value, done: false }
          }
          if (failure !== undefined) {
            const { error } = failure
            failure = undefined
            await close()
            throw error
          }
          if (closed) return { value: undefined, done: true }

          let step: IteratorResult<Uint8Array> | typeof CLOSED
          try {
            step = await gate.wait(iter.next())
          } catch (err) {
            innerDone = true
            await close()
            throw err
          }
          if (step === CLOSED || closed) return { value: undefined, done: true }
          if (step.done) {
            innerDone = true
            closed = true
            if (lineLen > 0) {
              const len = lineLen
              lineLen = 0
              // A cut character is only a cut.
              try {
                new TextDecoder("utf-8", { fatal: true }).decode(lineBuf.subarray(0, len), { stream: true })
              } catch {
                throw new ChatProtocolError("The SSE stream returned invalid UTF-8.", "INVALID_UTF8")
              }
              throw new StreamInterruptedError("SSE stream ended mid-line.", "STREAM_INCOMPLETE")
            }
            if (dataLines.length > 0) {
              dataLines.length = 0
              dataBytes = 0
              throw new StreamInterruptedError(
                "SSE stream ended with an unterminated event.",
                "STREAM_INCOMPLETE",
              )
            }
            return { value: undefined, done: true }
          }
          try {
            processChunk(step.value)
          } catch (error) {
            failure = { error }
          }
        }
      }, close)
    },
  }
}

function extractSequenceId(line: string): number | undefined {
  try {
    const raw = decodeWireLine(line)
    return raw.sequence >= 1 ? raw.sequence : undefined
  } catch {
    return undefined
  }
}

/**
 * Convert an NDJSON byte stream into Server-Sent Events bytes.
 * Each frame becomes one SSE event with `id:` set to its `sequence` when present.
 * Blank heartbeat lines become SSE comment lines (`:\n\n`).
 * A source that ends inside a frame raises `StreamInterruptedError` (`STREAM_INCOMPLETE`). Bad bytes raise
 * `INVALID_UTF8`, also in a last line without LF.
 */
export function toSse(
  source: AsyncIterable<Uint8Array>,
): AsyncIterable<Uint8Array> {
  return {
    [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
      const decoder = new ChatNdjsonDecoder()
      const iter = source[Symbol.asyncIterator]()
      let closed = false
      let innerDone = false
      let closePromise: Promise<void> | undefined
      const gate = createGate()
      const outQueue: Uint8Array[] = []
      let outHead = 0
      /** Bad data. What came before it in the same chunk goes out first. */
      let failure: { error: unknown } | undefined
      /** Reads the characters of a line that has no LF yet. */
      let openLine: TextDecoder | undefined

      const close = (): Promise<void> => {
        if (closePromise !== undefined) return closePromise
        closed = true
        failure = undefined
        outQueue.length = 0
        outHead = 0
        gate.close()
        closePromise = (async () => {
          if (!innerDone) {
            await iter.return?.().catch(() => {})
          }
        })()
        return closePromise
      }

      /** Finds bad bytes in an open line, so that at the end of the source only a cut character is left. */
      const checkOpenLine = (chunk: Uint8Array): void => {
        const start = chunk.lastIndexOf(10) + 1
        if (start > 0) openLine = undefined
        if (start === chunk.byteLength) return
        openLine ??= new TextDecoder("utf-8", { fatal: true })
        try {
          openLine.decode(chunk.subarray(start), { stream: true })
        } catch {
          throw new ChatProtocolError("The chat stream returned invalid UTF-8.", "INVALID_UTF8")
        }
      }

      const formatLine = (line: string): Uint8Array => {
        if (isBlankLine(line)) {
          return UTF8_ENCODER.encode(":\n\n")
        }
        let clean = line.endsWith("\r") ? line.slice(0, -1) : line
        if (clean.indexOf("\r") >= 0) {
          clean = clean.replaceAll("\r", " ")
        }
        const seq = extractSequenceId(clean)
        const sse = seq !== undefined ? `id: ${seq}\ndata: ${clean}\n\n` : `data: ${clean}\n\n`
        return UTF8_ENCODER.encode(sse)
      }

      return iteratorOf(async () => {
        while (true) {
          if (outHead < outQueue.length) {
            const value = outQueue[outHead++]
            if (outHead === outQueue.length) {
              outQueue.length = 0
              outHead = 0
            }
            return { value, done: false }
          }
          if (failure !== undefined) {
            const { error } = failure
            failure = undefined
            await close()
            throw error
          }
          if (closed || innerDone) return { value: undefined, done: true }

          let step: IteratorResult<Uint8Array> | typeof CLOSED
          try {
            step = await gate.wait(iter.next())
          } catch (err) {
            innerDone = true
            await close()
            throw err
          }
          if (step === CLOSED || closed) return { value: undefined, done: true }
          try {
            if (step.done) {
              innerDone = true
              // Only a line without its LF is left. If it is cut, it must not become a whole event: the
              // reader would take it for a protocol error and not reconnect.
              try {
                decoder.finishEach((line) => {
                  if (!isBlankLine(line)) JSON.parse(line)
                  outQueue.push(formatLine(line))
                })
              } catch {
                throw new StreamInterruptedError("The source ended inside a frame.", "STREAM_INCOMPLETE")
              }
              if (outHead < outQueue.length) continue
              closed = true
              return { value: undefined, done: true }
            }
            decoder.pushEach(step.value, (line) => {
              outQueue.push(formatLine(line))
            })
            checkOpenLine(step.value)
          } catch (error) {
            failure = { error }
          }
        }
      }, close)
    },
  }
}

/**
 * Convert an in-process sync or async iterable of frames into NDJSON bytes via `encode()`.
 * Useful for local agents, in-memory pipelines, and tests.
 */
export function fromFrames<T>(
  frames: Iterable<Frame<T>> | AsyncIterable<Frame<T>>,
): AsyncIterable<Uint8Array> {
  return {
    [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
      const isAsync = Symbol.asyncIterator in frames
      const iter = isAsync
        ? (frames as AsyncIterable<Frame<T>>)[Symbol.asyncIterator]()
        : (frames as Iterable<Frame<T>>)[Symbol.iterator]()
      let closed = false
      let innerDone = false
      let closePromise: Promise<void> | undefined
      const gate = createGate()

      const close = (): Promise<void> => {
        if (closePromise !== undefined) return closePromise
        closed = true
        gate.close()
        closePromise = (async () => {
          if (!innerDone) {
            try {
              await iter.return?.()
            } catch {
              // It is closed anyway.
            }
          }
        })()
        return closePromise
      }

      return iteratorOf(async () => {
        if (closed) return { value: undefined, done: true }
        let step: IteratorResult<Frame<T>> | typeof CLOSED
        try {
          if (isAsync) {
            step = await gate.wait((iter as AsyncIterator<Frame<T>>).next())
            if (step === CLOSED || closed) return { value: undefined, done: true }
          } else {
            step = (iter as Iterator<Frame<T>>).next()
          }
        } catch (err) {
          innerDone = true
          await close()
          throw err
        }
        if (step.done) {
          innerDone = true
          closed = true
          return { value: undefined, done: true }
        }
        try {
          return { value: encode(step.value), done: false }
        } catch (err) {
          await close()
          throw err
        }
      }, close)
    },
  }
}
