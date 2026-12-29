import { ChatProtocolError } from "./decoder.js"
import type { ReplayExpiryReason } from "./sequence.js"
import type { Frame } from "./wire.js"

/** Changes only when a reader installs a snapshot, even if the epoch stays the same. */
export const snapshotRevision = Symbol("snapshotRevision")

export type Priority = "interactive" | "normal" | "background"

/** Receiver to sender. Plain JSON, so any channel can carry it. */
export type StreamRequest =
  /** Send this stream after the cursor. Repeating it moves the send position. */
  | { type: "open"; stream: string; afterSequence: number; cursor?: number; epoch?: string; through?: number; priority?: Priority }
  /** The receiver has room for sequences up to `through`. Only the highest value counts. */
  | { type: "window"; stream: string; through: number }
  /** Stop sending. The producer keeps running. */
  | { type: "detach"; stream: string }
  /** Stop the producer. */
  | { type: "cancel"; stream: string }

/** Sender to receiver, for one stream that cannot continue. */
export type StreamNotice = {
  kind: "expired" | "refused"
  requested: number
  earliest: number
  latest: number
  reason?: ReplayExpiryReason
  epoch?: string
}

/** Decides when to reconnect. One instance follows one connection. */
export type Retry = {
  /** Delay in ms before the next attempt, or undefined to give up. */
  next: (error: unknown) => number | undefined
  /** `newFrame` is false when bytes arrived without a new frame, for example a heartbeat. */
  progress: (newFrame: boolean) => void
  /** Replaces the timer, for example to wake early on an `online` event. */
  wait?: (delayMs: number, signal?: AbortSignal) => Promise<void>
}

/** Host code returned a promise where nobody waits for one. Its rejection must not become an unhandled one. */
export function drained(value: unknown): boolean {
  if (typeof (value as { then?: unknown } | null | undefined)?.then !== "function") return false
  Promise.resolve(value).catch(() => {})
  return true
}

export function eventIdOf<T>(eventId: (frame: Frame<T>) => string, frame: Frame<T>): string {
  const id: unknown = eventId(frame)
  if (typeof id === "string" && id !== "" && id.length <= 1024) return id
  drained(id)
  throw new ChatProtocolError("Expected eventId to return a text of 1 to 1,024 characters", "INVALID_CALLBACK")
}
