import { ChatNdjsonDecoder, ChatProtocolError, type ChatErrorCode } from "./decoder.js"
import { checkNextSequence, classifyStreamError } from "./sequence.js"
import {
  checkpointCursor,
  decodeFrameLine,
  isBlankLine,
  type Cursor,
  type Frame,
} from "./wire.js"

export * from "./decoder.js"
export * from "./sequence.js"
export { encode, encodeBatch, type Cursor, type Frame } from "./wire.js"
export * from "./replay.js"
export * from "./multiplexer.js"
export * from "./transport.js"

export type BackpressureStrategy = "error" | "wait"

/** Observer events intentionally contain no frames, payloads, errors, or messages. */
export type StreamDiagnosticEvent =
  | { type: "backpressure_enter" | "high_water_mark"; queuedFrames: number; queuedBytes: number }
  | { type: "backpressure_exit"; queuedFrames: number; queuedBytes: number; waitMs: number }
  | { type: "recoverable_error" | "cancelled" }
  | { type: "reconnect_scheduled"; attempt: number; delayMs: number }
  | { type: "reconnect_succeeded"; attempt: number; recoveryMs: number }
  | { type: "resync_required" | "protocol_error"; code: ChatErrorCode }

export type StreamStats = {
  framesDelivered: number
  duplicatesSuppressed: number
  bytesDecoded: number
  bufferedBytes: number
  queuedFrames: number
  queuedBytes: number
  peakQueuedFrames: number
  peakQueuedBytes: number
  reconnects: number
  backpressureWaits: number
  backpressureWaitMs: number
  recoverableErrors: number
  protocolErrors: number
  resyncRequired: number
  lastRecoveryMs: number
  maxRecoveryMs: number
  totalRecoveryMs: number
}

const initialMetrics = {
  backpressureWaits: 0,
  backpressureWaitMs: 0,
  recoverableErrors: 0,
  protocolErrors: 0,
  resyncRequired: 0,
  lastRecoveryMs: 0,
  maxRecoveryMs: 0,
  totalRecoveryMs: 0,
}

export type FrameDelivery<T> = {
  frame: Frame<T>
  ack: () => Cursor
}

export type FrameStream<T> = AsyncGenerator<FrameDelivery<T>, void, unknown> & {
  stats: () => StreamStats
}

export type ReadFramesOptions<T> = {
  cursor: Cursor
  parse: (value: unknown) => T
  maxBytes?: number
  maxQueuedFrames?: number
  maxQueuedBytes?: number
  maxPendingBytes?: number
  /** Default "error". In wait mode, acknowledge independently of the next pull. */
  backpressure?: BackpressureStrategy
  /** Emit a high_water_mark event on crossing either configured threshold. */
  highWaterMarkFrames?: number
  highWaterMarkBytes?: number
  onDiagnostic?: (event: StreamDiagnosticEvent) => void
  signal?: AbortSignal
}

export type ResumableConnect = (
  cursor: Cursor,
  signal?: AbortSignal,
) => AsyncIterable<Uint8Array> | Promise<AsyncIterable<Uint8Array>>

export type ResumableReconnectInfo = {
  attempt: number
  cursor: Cursor
  error: unknown
  delayMs: number
}

export type ResumableFramesOptions<T> = ReadFramesOptions<T> & {
  /** Maximum reconnect attempts after the initial connection (default 3; 0 disables retries). */
  maxReconnects?: number
  /**
   * Decide whether an error should trigger a reconnect.
   * Default: reconnects on non-protocol, non-parser errors while `signal` is not aborted.
   */
  shouldReconnect?: (error: unknown, attempt: number, cursor: Cursor) => boolean
  /** Reconnect delay in milliseconds or `(attempt, error) => ms` (default 0). */
  backoffMs?: number | ((attempt: number, error: unknown) => number)
  /** Legacy policy hook. Unlike diagnostics, includes the original transport error. */
  onReconnect?: (info: ResumableReconnectInfo) => void
}

/** Start one reader per connection. Commit only after successful synchronous delivery. */
export function reader<T>(
  initial: Cursor,
  parse: (value: unknown) => T,
  maxBytes?: number,
  signal?: AbortSignal,
) {
  signal?.throwIfAborted()
  const decoder = new ChatNdjsonDecoder(maxBytes)
  const start = checkpointCursor(initial)
  const stream = start.stream
  let afterSequence = start.afterSequence
  let lastCursor = start.cursor
  let closed = false
  let framesDelivered = 0
  let duplicatesSuppressed = 0

  type Accept = (value: Frame<T>) => undefined

  function deliver(final: boolean, accept: Accept, bytes?: Uint8Array) {
    signal?.throwIfAborted()
    if (closed) throw new ChatProtocolError("Reader closed", "READER_CLOSED")
    closed = true
    const handleLine = (line: string) => {
      if (isBlankLine(line)) return
      const raw = decodeFrameLine(line)
      if (raw.stream !== stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
      const effectiveCursor = checkNextSequence(raw.sequence, raw.cursor, afterSequence, lastCursor)
      if (effectiveCursor === -1) {
        duplicatesSuppressed++
        return
      }
      const parsed = parse(raw.data)
      const frame: Frame<T> =
        raw.cursor !== undefined
          ? { stream, sequence: raw.sequence, cursor: raw.cursor, data: parsed }
          : { stream, sequence: raw.sequence, data: parsed }
      signal?.throwIfAborted()
      if (accept(frame) !== undefined) {
        throw new ChatProtocolError("Expected synchronous callback returning undefined", "INVALID_CALLBACK")
      }
      signal?.throwIfAborted()
      afterSequence = raw.sequence
      // Preserve the legacy cursorless wire shape; afterSequence is its implicit cursor.
      if (raw.cursor !== undefined || lastCursor !== undefined) {
        lastCursor = effectiveCursor
      }
      framesDelivered++
    }
    if (bytes !== undefined) decoder.pushEach(bytes, handleLine)
    else decoder.finishEach(handleLine)
    closed = final
  }

  return {
    cursor: (): Cursor =>
      lastCursor === undefined
        ? { stream, afterSequence }
        : { stream, afterSequence, cursor: lastCursor },
    push: (bytes: Uint8Array, accept: Accept) => deliver(false, accept, bytes),
    finish: (accept: Accept) => deliver(true, accept),
    stats: (): StreamStats => ({
      ...initialMetrics,
      framesDelivered,
      duplicatesSuppressed,
      bytesDecoded: decoder.decodedBytes,
      bufferedBytes: decoder.bufferedBytes,
      queuedFrames: 0,
      queuedBytes: 0,
      peakQueuedFrames: 0,
      peakQueuedBytes: 0,
      reconnects: 0,
    }),
  }
}

/** Pull frames lazily. Acknowledge in delivery order before leaving the loop. */
export function readFrames<T>(
  source: AsyncIterable<Uint8Array>,
  options: ReadFramesOptions<T>,
): FrameStream<T> {
  return frameStream(() => source, options, false)
}

/** Retry transport interruptions from the last successfully acknowledged cursor. */
export function readResumableFrames<T>(
  connect: ResumableConnect,
  options: ResumableFramesOptions<T>,
): FrameStream<T> {
  return frameStream(connect, options, true)
}

function validateOptions<T>(options: ResumableFramesOptions<T>, maxReconnects: number) {
  if (!options || typeof options.parse !== "function") {
    throw new ChatProtocolError("Invalid resumable stream options", "INVALID_OPTIONS")
  }
  if (!Number.isSafeInteger(maxReconnects) || maxReconnects < 0) {
    throw new ChatProtocolError("Invalid maxReconnects limit", "INVALID_OPTIONS")
  }
  if (options.backpressure !== undefined && options.backpressure !== "wait" && options.backpressure !== "error") {
    throw new ChatProtocolError("Invalid backpressure strategy", "INVALID_OPTIONS")
  }
  for (const [limit, name] of [
    [options.maxQueuedFrames, "frame queue limit"],
    [options.maxQueuedBytes, "frame queue byte limit"],
    [options.highWaterMarkFrames, "frame high water mark"],
    [options.highWaterMarkBytes, "byte high water mark"],
  ] as const) {
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1)) {
      throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
    }
  }
  if (options.backoffMs !== undefined && typeof options.backoffMs !== "function") {
    validateDelay(options.backoffMs)
  }
}

function validateDelay(ms: number) {
  if (!Number.isFinite(ms) || ms < 0) {
    throw new ChatProtocolError("Invalid reconnect backoff", "INVALID_OPTIONS")
  }
}

// One flat generator owns every connection. Only one operation can be pending at a
// time; racing each pull against one long-lived abort promise would retain callbacks.
function frameStream<T>(
  connect: ResumableConnect,
  options: ResumableFramesOptions<T>,
  resumable: boolean,
): FrameStream<T> {
  const stats: StreamStats = {
    ...initialMetrics,
    framesDelivered: 0, duplicatesSuppressed: 0, bytesDecoded: 0, bufferedBytes: 0,
    queuedFrames: 0, queuedBytes: 0, peakQueuedFrames: 0, peakQueuedBytes: 0, reconnects: 0,
  }
  let decoder: ChatNdjsonDecoder | undefined
  let input: AsyncIterator<Uint8Array> | undefined
  let wake: (() => void) | undefined
  let interrupt: ((reason: unknown) => void) | undefined
  let stopping = false
  let cancelled = false
  const stop = Symbol("iterator closed")
  const signal = options?.signal
  const diagnostic = options?.onDiagnostic

  function emit(event: StreamDiagnosticEvent) {
    // Observability must not alter delivery, retry policy or cursor advancement.
    try { diagnostic?.(event) } catch { /* observer only */ }
  }

  function reportCancellation() {
    if (cancelled) return
    cancelled = true
    emit({ type: "cancelled" })
  }

  function checkOpen() {
    signal?.throwIfAborted()
    if (stopping) throw stop
  }

  async function pending<V>(operation: Promise<V>): Promise<V> {
    try {
      return await new Promise<V>((resolve, reject) => {
        interrupt = reject
        Promise.resolve(operation).then(resolve, reject)
        checkOpen()
      })
    } finally {
      interrupt = undefined
    }
  }

  function release() {
    if (decoder) stats.bytesDecoded += decoder.decodedBytes
    decoder = undefined
    stats.queuedFrames = stats.queuedBytes = 0
  }

  async function closeInput() {
    const current = input
    input = undefined
    await current?.return?.()
  }

  function abort() {
    interrupt?.(signal!.reason)
    release()
    // Blocked async generators may never settle return(); don't wait on abort.
    void closeInput().catch(() => {})
    reportCancellation()
  }

  function reportFailure(error: unknown, parser: boolean) {
    const failure = classifyStreamError(error, signal)
    if (failure.kind === "aborted") {
      reportCancellation()
    } else if (parser || failure.kind === "protocol") {
      stats.protocolErrors++
      emit({ type: "protocol_error", code: parser ? "PARSE_ERROR" : failure.code! })
    } else if (failure.resyncRequired) {
      stats.resyncRequired++
      emit({ type: "resync_required", code: "REPLAY_WINDOW_EXPIRED" })
    } else {
      stats.recoverableErrors++
      emit({ type: "recoverable_error" })
    }
    return failure
  }

  async function* generate(): AsyncGenerator<FrameDelivery<T>, void, unknown> {
    const maxReconnects = resumable ? options?.maxReconnects ?? 3 : 0
    const {
      parse, maxQueuedFrames = 1, maxQueuedBytes = Infinity, backpressure = "error",
      highWaterMarkFrames = Infinity, highWaterMarkBytes = Infinity,
      shouldReconnect, backoffMs = 0, onReconnect,
    } = options ?? {}
    let committed: Cursor
    let recoveryStart: number | undefined
    let reported = false
    let consumer = false

    function recovered() {
      if (recoveryStart === undefined) return
      const recoveryMs = performance.now() - recoveryStart
      recoveryStart = undefined
      stats.lastRecoveryMs = recoveryMs
      stats.totalRecoveryMs += recoveryMs
      stats.maxRecoveryMs = Math.max(stats.maxRecoveryMs, recoveryMs)
      emit({ type: "reconnect_succeeded", attempt: stats.reconnects, recoveryMs })
    }

    function full(bytes: number) {
      return stats.queuedFrames >= maxQueuedFrames || stats.queuedBytes + bytes > maxQueuedBytes
    }

    async function waitForCapacity(bytes: number) {
      const start = performance.now()
      stats.backpressureWaits++
      emit({ type: "backpressure_enter", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes })
      try {
        while (stats.queuedFrames > 0 && full(bytes)) {
          checkOpen()
          await pending(new Promise<void>(resolve => { wake = resolve }))
        }
      } finally {
        wake = undefined
        const waitMs = performance.now() - start
        stats.backpressureWaitMs += waitMs
        emit({ type: "backpressure_exit", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes, waitMs })
      }
      checkOpen()
    }

    try {
      checkOpen()
      if (typeof connect !== "function") throw new ChatProtocolError("Invalid connect function", "INVALID_OPTIONS")
      validateOptions(options, maxReconnects)
      committed = checkpointCursor(options.cursor)
      const { stream } = committed
      signal?.addEventListener("abort", abort, { once: true })
      while (true) {
        checkOpen()
        let live = true
        let parser = false
        let failed = false
        let error: unknown
        let deliveredSeq = committed.afterSequence
        let deliveredCursor = committed.cursor
        let high = false
        try {
          decoder = new ChatNdjsonDecoder(options.maxBytes, options.maxPendingBytes)
          const source = connect({ ...committed }, signal)
          const opened = Symbol.asyncIterator in source ? source : await pending(source)
          checkOpen()
          const iterator = opened[Symbol.asyncIterator]()
          input = iterator
          let ended = false
          while (!ended) {
            // If even one more byte cannot fit, don't pull another chunk yet.
            if (backpressure === "wait" && full(1)) await waitForCapacity(1)
            checkOpen()
            const result = await pending(iterator.next())
            checkOpen()
            ended = !!result.done
            if (ended) input = undefined
            else decoder.enqueue(result.value)
            let line: string | undefined
            while ((line = decoder.nextLine(ended)) !== undefined) {
              if (isBlankLine(line)) continue
              const lineBytes = decoder.lastLineBytes
              const raw = decodeFrameLine(line)
              if (raw.stream !== stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
              const sequence = raw.sequence
              const next = checkNextSequence(sequence, raw.cursor, deliveredSeq, deliveredCursor)
              if (next === -1) {
                stats.duplicatesSuppressed++
                continue
              }
              if (full(lineBytes)) {
                if (backpressure === "error" && stats.queuedFrames >= maxQueuedFrames) {
                  throw new ChatProtocolError("Too many unacknowledged frames", "QUEUE_FRAME_LIMIT")
                }
                if (lineBytes > maxQueuedBytes || backpressure === "error") {
                  throw new ChatProtocolError("Too many unacknowledged bytes", "QUEUE_BYTE_LIMIT")
                }
                await waitForCapacity(lineBytes)
                checkOpen()
              }
              parser = true
              const data = parse(raw.data)
              parser = false
              checkOpen()
              const cursor = raw.cursor !== undefined || deliveredCursor !== undefined ? next : undefined
              const frame: Frame<T> = raw.cursor === undefined
                ? { stream, sequence, data }
                : { stream, sequence, cursor: raw.cursor, data }
              deliveredSeq = sequence
              deliveredCursor = cursor
              if (recoveryStart !== undefined) {
                recovered()
                checkOpen()
              }
              stats.framesDelivered++
              stats.queuedFrames++
              stats.queuedBytes += lineBytes
              if (stats.queuedFrames > stats.peakQueuedFrames) stats.peakQueuedFrames = stats.queuedFrames
              if (stats.queuedBytes > stats.peakQueuedBytes) stats.peakQueuedBytes = stats.queuedBytes
              if (!high && (stats.queuedFrames >= highWaterMarkFrames || stats.queuedBytes >= highWaterMarkBytes)) {
                high = true
                emit({ type: "high_water_mark", queuedFrames: stats.queuedFrames, queuedBytes: stats.queuedBytes })
                checkOpen()
              }
              let acked = false
              consumer = true
              yield {
                frame,
                ack() {
                  if (!acked) {
                    signal?.throwIfAborted()
                    if (!live || stopping || sequence !== committed.afterSequence + 1) {
                      throw new ChatProtocolError("Expected in-order acknowledgement on an open reader", "INVALID_ACK")
                    }
                    committed.afterSequence = sequence
                    if (cursor !== undefined) committed.cursor = cursor
                    acked = true
                    stats.queuedFrames--
                    stats.queuedBytes -= lineBytes
                    high = stats.queuedFrames >= highWaterMarkFrames || stats.queuedBytes >= highWaterMarkBytes
                    wake?.()
                  }
                  return cursor === undefined
                    ? { stream, afterSequence: sequence }
                    : { stream, afterSequence: sequence, cursor }
                },
              }
              consumer = false
              checkOpen()
            }
          }
          recovered() // A clean EOF after replay-only input also confirms recovery.
          checkOpen()
          return
        } catch (caught) {
          failed = true
          if (consumer || stopping || signal?.aborted) throw caught
          error = caught
        } finally {
          live = false
          release()
          if (input) {
            const cleanup = closeInput()
            if (signal?.aborted) void cleanup.catch(() => {})
            else if (failed) await pending(cleanup).catch(() => {})
            else await cleanup
          }
        }

        checkOpen()
        reported = true
        const failure = reportFailure(error, parser)
        if (parser || failure.kind === "aborted" || stats.reconnects >= maxReconnects ||
            !(shouldReconnect?.(error, stats.reconnects + 1, { ...committed }) ?? failure.recoverable)) {
          throw error
        }
        reported = false
        recoveryStart = performance.now()
        const attempt = ++stats.reconnects
        const delayMs = typeof backoffMs === "function" ? backoffMs(attempt, error) : backoffMs
        validateDelay(delayMs)
        emit({ type: "reconnect_scheduled", attempt, delayMs })
        checkOpen()
        onReconnect?.({ attempt, cursor: { ...committed }, error, delayMs })
        checkOpen()
        if (delayMs > 0) {
          let timer: ReturnType<typeof setTimeout> | undefined
          try {
            await pending(new Promise<void>(resolve => { timer = setTimeout(resolve, delayMs) }))
          } finally {
            clearTimeout(timer)
          }
        }
      }
    } catch (error) {
      if (error === stop) return
      if (!consumer && !reported) reportFailure(error, false)
      throw error
    } finally {
      signal?.removeEventListener("abort", abort)
    }
  }

  const gen = generate() as FrameStream<T>
  // Native generator.return() queues behind next(). Wake a blocked next() first.
  const end = gen.return.bind(gen)
  const fail = gen.throw.bind(gen)
  function stopWaiting() {
    stopping = true
    interrupt?.(stop)
  }
  gen.return = value => { stopWaiting(); return end(value) }
  gen.throw = reason => { stopWaiting(); return fail(reason) }
  gen.stats = () => ({
    ...stats,
    bytesDecoded: stats.bytesDecoded + (decoder?.decodedBytes ?? 0),
    bufferedBytes: decoder?.bufferedBytes ?? 0,
  })
  return gen
}
