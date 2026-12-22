import { ChatProtocolError, type ChatErrorCode } from "./decoder.js"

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

/** The server can no longer replay from this checkpoint. Obtain a fresh snapshot. */
export class ReplayWindowExpiredError extends IncompleteChatStreamError {
  override readonly code = "REPLAY_WINDOW_EXPIRED" as const
  readonly resyncRequired = true
  readonly stream: string
  readonly requestedAfterSequence: number
  readonly earliestSequence: number
  readonly latestSequence: number

  constructor(info: {
    stream: string
    requestedAfterSequence: number
    earliestSequence: number
    latestSequence: number
    message?: string
  }) {
    super(info.message ?? "The requested cursor is outside the replay window.")
    this.name = "ReplayWindowExpiredError"
    this.stream = info.stream
    this.requestedAfterSequence = info.requestedAfterSequence
    this.earliestSequence = info.earliestSequence
    this.latestSequence = info.latestSequence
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
