import { ChatProtocolError, type ChatErrorCode, type HttpErrorDetails } from "./decoder.js"
import { eventIdOf } from "./protocol.js"
import type { Frame } from "./wire.js"

export type { ChatErrorCode, HttpErrorDetails } from "./decoder.js"
export type { Frame } from "./wire.js"

export type SequenceState = {
  lastSequence: number
  lastCursor?: number
  sawSequencedEvent: boolean
  sawUnsequencedEvent: boolean
}

export class IncompleteChatStreamError extends ChatProtocolError {
  constructor(message = "The chat stream ended without a completed answer.") {
    super(message, "SEQUENCE_GAP")
    this.name = "IncompleteChatStreamError"
  }
}

export type ReplayExpiryReason = "evicted" | "ahead" | "epoch"

/** The server can no longer replay from this checkpoint. Obtain a fresh snapshot. */
export class ReplayWindowExpiredError extends IncompleteChatStreamError {
  override readonly code = "REPLAY_WINDOW_EXPIRED" as const
  readonly resyncRequired = true
  readonly stream: string
  readonly requestedAfterSequence: number
  readonly earliestSequence: number
  readonly latestSequence: number
  /** Why the history is unavailable. "epoch" means that the cursor belongs to another run. */
  declare readonly reason?: ReplayExpiryReason
  /** Epoch of the log that answered, when it has one. */
  declare readonly epoch?: string

  constructor(info: {
    stream: string
    requestedAfterSequence: number
    earliestSequence: number
    latestSequence: number
    message?: string
    reason?: ReplayExpiryReason
    epoch?: string
  }) {
    super(info.message ?? "The requested cursor is outside the replay window.")
    this.name = "ReplayWindowExpiredError"
    this.stream = info.stream
    this.requestedAfterSequence = info.requestedAfterSequence
    this.earliestSequence = info.earliestSequence
    this.latestSequence = info.latestSequence
    if (info.reason !== undefined) this.reason = info.reason
    if (info.epoch !== undefined) this.epoch = info.epoch
  }
}

export type StreamInterruptedCode = "CONNECT_TIMEOUT" | "HTTP_STATUS" | "IDLE_TIMEOUT" | "STREAM_INCOMPLETE"

/** The connection ended early. Not a protocol error, so readers classify it as recoverable. */
export class StreamInterruptedError extends Error {
  declare readonly http?: HttpErrorDetails
  constructor(message: string, readonly code: StreamInterruptedCode, readonly retryAfterMs?: number) {
    super(message)
    this.name = "StreamInterruptedError"
  }
}

export type StreamErrorKind = "recoverable" | "resync_required" | "protocol" | "aborted"
export type StreamErrorClassification = {
  kind: StreamErrorKind
  recoverable: boolean
  resyncRequired: boolean
  code?: ChatErrorCode
}

/** Classify transport failures; application parser/consumer failures are never retried. */
export function classifyStreamError(error: unknown, signal?: AbortSignal): StreamErrorClassification {
  const code = error instanceof ChatProtocolError ? error.code : undefined
  if (signal?.aborted || code === "STREAM_CANCELLED" ||
      (error instanceof Error && error.name === "AbortError")) {
    return { kind: "aborted", recoverable: false, resyncRequired: false, ...(code && { code }) }
  }
  if (code === "REPLAY_WINDOW_EXPIRED") {
    return { kind: "resync_required", recoverable: false, resyncRequired: true, code }
  }
  if (error instanceof ChatProtocolError) {
    return { kind: "protocol", recoverable: false, resyncRequired: false, code: error.code }
  }
  return { kind: "recoverable", recoverable: true, resyncRequired: false }
}

export function isRecoverableStreamError(error: unknown, signal?: AbortSignal): boolean {
  return classifyStreamError(error, signal).recoverable
}

export function isResyncRequiredError(error: unknown): boolean {
  return classifyStreamError(error).resyncRequired
}

function validateState(state: SequenceState) {
  if (!state || !Number.isSafeInteger(state.lastSequence) || state.lastSequence < 0 ||
      typeof state.sawUnsequencedEvent !== "boolean" ||
      state.sawSequencedEvent !== (state.lastSequence > 0) ||
      (state.sawSequencedEvent && state.sawUnsequencedEvent) ||
      (state.lastCursor !== undefined && (!state.sawSequencedEvent ||
        !Number.isSafeInteger(state.lastCursor) || state.lastCursor < 1))) {
    throw new ChatProtocolError("Invalid sequence state.", "INVALID_SEQUENCE_STATE")
  }
}

export function createSequenceState(initial: Partial<SequenceState> = {}): SequenceState {
  if (!initial || typeof initial !== "object") throw new ChatProtocolError("Invalid sequence state.", "INVALID_SEQUENCE_STATE")
  const state = {
    lastSequence: 0,
    sawSequencedEvent: (initial.lastSequence ?? 0) > 0,
    sawUnsequencedEvent: false,
    ...initial,
  }
  validateState(state)
  return state
}

/**
 * Zero-allocation atomic transition check for sequenced streams whose prior
 * `(lastSequence, lastCursor)` has already been validated.
 * Returns `-1` when `sequence` is a replay (`<= lastSequence`), or the next
 * effective cursor (`>= 1`) when accepted. Throws on gaps or invalid positions.
 */
export function checkNextSequence(
  sequence: number,
  cursor: number | undefined,
  lastSequence: number,
  lastCursor: number | undefined,
): number {
  if (cursor !== undefined && (!Number.isSafeInteger(cursor) || cursor < 1)) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR")
  }
  if (!Number.isSafeInteger(sequence) || sequence < 1) {
    throw new ChatProtocolError("The chat stream returned an invalid sequence.", "INVALID_SEQUENCE")
  }
  if (sequence <= lastSequence) return -1
  if (cursor !== undefined && cursor <= (lastCursor ?? lastSequence)) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR")
  }
  if (sequence !== lastSequence + 1) {
    throw new IncompleteChatStreamError("The chat stream skipped an event.")
  }
  return cursor ?? (lastCursor !== undefined && lastCursor > sequence ? lastCursor : sequence)
}

/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export function applySequence(
  event: { sequence?: number; cursor?: number },
  state: SequenceState,
): boolean {
  validateState(state)
  if (!event || typeof event !== "object" || (event.cursor !== undefined && (event.sequence === undefined ||
      !Number.isSafeInteger(event.cursor) || event.cursor < 1))) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR")
  }
  if (event.sequence === undefined) {
    if (state.sawSequencedEvent) {
      throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.", "MIXED_SEQUENCE_MODE")
    }
    state.sawUnsequencedEvent = true
    return true
  }
  if (!Number.isSafeInteger(event.sequence) || event.sequence < 1) {
    throw new ChatProtocolError("The chat stream returned an invalid sequence.", "INVALID_SEQUENCE")
  }
  if (state.sawUnsequencedEvent) {
    throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.", "MIXED_SEQUENCE_MODE")
  }
  if (event.sequence <= state.lastSequence) return false
  if (
    event.cursor !== undefined &&
    event.cursor <= (state.lastCursor ?? state.lastSequence)
  ) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.", "INVALID_CURSOR")
  }
  if (event.sequence !== state.lastSequence + 1) {
    throw new IncompleteChatStreamError("The chat stream skipped an event.")
  }
  const lastCursor = event.cursor ?? Math.max(state.lastCursor ?? 0, event.sequence)
  state.sawSequencedEvent = true
  state.lastSequence = event.sequence
  state.lastCursor = lastCursor
  return true
}

/**
 * "new": not seen before. "duplicate": the same id at the same position. "conflict": another id, or another
 * run, at that position. "evicted": an old position that the window does not hold, so nothing is proved.
 */
export type ReplayOutcome = "new" | "duplicate" | "conflict" | "evicted"

export type ReplayCheckOptions<T> = {
  /** A stable name of the event, at most 1,024 characters, that a replay repeats. */
  eventId: (frame: Frame<T>) => string
  /** Positions to remember (default 1,024). The oldest leaves first. */
  maxEntries?: number
}

export type ReplayCheckStats = {
  entries: number
  evictions: number
  evictedThrough: number
  duplicates: number
  conflicts: number
  unverified: number
}

export type ReplayCheck<T> = {
  /** Compares, and remembers a new event. Positions up to `lastSequence` count as repeats. */
  check: (frame: Frame<T>, lastSequence?: number) => ReplayOutcome
  /** Forget every position, for a new run or after a snapshot. */
  reset: () => void
  stats: () => ReplayCheckStats
}

/** Compare repeated events of one stream with the last ones, by id. */
export function createReplayCheck<T>(options: ReplayCheckOptions<T>): ReplayCheck<T> {
  const { eventId, maxEntries = 1024 } = options ?? {} as ReplayCheckOptions<T>
  if (typeof eventId !== "function") throw new ChatProtocolError("A replay check needs eventId", "INVALID_OPTIONS")
  if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) throw new ChatProtocolError("Invalid maxEntries", "INVALID_OPTIONS")
  const ids = new Map<number, string>()
  let newest = 0, stream = "", epoch: string | undefined
  let evictions = 0, evictedThrough = 0, duplicates = 0, conflicts = 0, unverified = 0
  return {
    check(frame, lastSequence = 0) {
      const { sequence } = frame
      if (!Number.isSafeInteger(sequence) || sequence < 1 || !Number.isSafeInteger(lastSequence) || lastSequence < 0) {
        throw new ChatProtocolError("Invalid sequence", "INVALID_SEQUENCE")
      }
      if (newest > 0 && frame.stream !== stream) throw new ChatProtocolError("Wrong stream", "WRONG_STREAM")
      const id = eventIdOf(eventId, frame)
      const known = ids.get(sequence)
      if ((newest > 0 && frame.epoch !== epoch) || (known !== undefined && known !== id)) {
        conflicts++
        return "conflict"
      }
      if (known !== undefined) {
        duplicates++
        return "duplicate"
      }
      if (sequence <= Math.max(newest, lastSequence)) {
        unverified++
        return "evicted"
      }
      ids.set(sequence, id)
      newest = sequence
      stream = frame.stream
      epoch = frame.epoch
      if (ids.size > maxEntries) {
        evictedThrough = ids.keys().next().value!
        ids.delete(evictedThrough)
        evictions++
      }
      return "new"
    },
    reset() {
      ids.clear()
      newest = evictedThrough = 0
      stream = ""
      epoch = undefined
    },
    stats: () => ({ entries: ids.size, evictions, evictedThrough, duplicates, conflicts, unverified }),
  }
}
