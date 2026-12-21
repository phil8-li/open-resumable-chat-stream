import { ChatProtocolError } from "./decoder.ts"

export type SequenceState = {
  lastSequence: number
  lastCursor?: number
  sawSequencedEvent: boolean
  sawUnsequencedEvent: boolean
}

export class IncompleteChatStreamError extends Error {
  constructor(message = "The chat stream ended without a completed answer.") {
    super(message)
    this.name = "IncompleteChatStreamError"
  }
}

/** Use a copy when acknowledgement must wait for an asynchronous consumer. */
export function applySequence(
  event: { sequence?: number; cursor?: number },
  state: SequenceState,
): boolean {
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
  state.sawSequencedEvent = true
  if (event.sequence <= state.lastSequence) return false
  if (
    event.cursor !== undefined &&
    (!Number.isSafeInteger(event.cursor) ||
      event.cursor < 1 ||
      event.cursor <= (state.lastCursor ?? 0))
  ) {
    throw new ChatProtocolError("The chat stream returned an invalid cursor.")
  }
  if (event.sequence !== state.lastSequence + 1) {
    throw new IncompleteChatStreamError("The chat stream skipped an event.")
  }
  state.lastSequence = event.sequence
  state.lastCursor = event.cursor ?? event.sequence
  return true
}
