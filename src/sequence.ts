import { ChatProtocolError } from "./decoder.js"

export type SequenceState = {
  lastSequence: number
  lastCursor?: number
  sawSequencedEvent: boolean
  sawUnsequencedEvent: boolean
}

export class IncompleteChatStreamError extends ChatProtocolError {
  constructor(message = "The chat stream ended without a completed answer.") {
    super(message)
    this.name = "IncompleteChatStreamError"
  }
}

function validateState(state: SequenceState) {
  if (!state || !Number.isSafeInteger(state.lastSequence) || state.lastSequence < 0 ||
      typeof state.sawUnsequencedEvent !== "boolean" ||
      state.sawSequencedEvent !== (state.lastSequence > 0) ||
      (state.sawSequencedEvent && state.sawUnsequencedEvent) ||
      (state.lastCursor !== undefined && (!state.sawSequencedEvent ||
        !Number.isSafeInteger(state.lastCursor) || state.lastCursor < 1))) {
    throw new ChatProtocolError("Invalid sequence state.")
  }
}

export function createSequenceState(initial: Partial<SequenceState> = {}): SequenceState {
  if (!initial || typeof initial !== "object") throw new ChatProtocolError("Invalid sequence state.")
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
    throw new ChatProtocolError("The chat stream returned an invalid cursor.")
  }
  if (!Number.isSafeInteger(sequence) || sequence < 1) {
    throw new ChatProtocolError("The chat stream returned an invalid sequence.")
  }
  if (sequence <= lastSequence) return -1
  if (cursor !== undefined && cursor <= (lastCursor ?? lastSequence)) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.")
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
    throw new ChatProtocolError("The chat stream returned an invalid cursor.")
  }
  if (event.sequence === undefined) {
    if (state.sawSequencedEvent) {
      throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.")
    }
    state.sawUnsequencedEvent = true
    return true
  }
  if (!Number.isSafeInteger(event.sequence) || event.sequence < 1) {
    throw new ChatProtocolError("The chat stream returned an invalid sequence.")
  }
  if (state.sawUnsequencedEvent) {
    throw new ChatProtocolError("The chat stream mixed sequenced and unsequenced events.")
  }
  if (event.sequence <= state.lastSequence) return false
  if (
    event.cursor !== undefined &&
    event.cursor <= (state.lastCursor ?? state.lastSequence)
  ) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.")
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
