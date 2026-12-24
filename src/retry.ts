import { ChatProtocolError } from "./decoder.js"
import type { Retry } from "./protocol.js"

export type RetryOptions = {
  /** Longest wait before the first attempt (default 20). A random part of it spreads many clients. */
  firstDelayMs?: number
  /** Longest wait before the second attempt (default 500). It doubles with each attempt after that. */
  baseDelayMs?: number
  /** Longest wait before any attempt (default 30,000). */
  maxDelayMs?: number
  /** Give up after this much time awake without one byte (default 3,600,000). 0 never retries, Infinity never gives up. */
  giveUpAfterMs?: number
  now?: () => number
  random?: () => number
  /** Replaces the timer, for example to wake early on an `online` event. */
  wait?: Retry["wait"]
}

/**
 * Exponential delays with full jitter. A new frame resets everything. Bytes without a new frame reset
 * only the outage clock, so a server that crashes in a loop still sees growing delays.
 * The instance keeps state: use one for each stream.
 */
export function createRetry(options: RetryOptions = {}): Retry {
  const {
    firstDelayMs = 20, baseDelayMs = 500, maxDelayMs = 30_000, giveUpAfterMs = 3_600_000,
    now = Date.now, random = Math.random, wait,
  } = options
  for (const [name, value] of Object.entries({ firstDelayMs, baseDelayMs, maxDelayMs, giveUpAfterMs })) {
    if (typeof value !== "number" || !(value >= 0) || (value === Infinity && name !== "giveUpAfterMs")) {
      throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
    }
  }
  for (const [name, hook] of Object.entries({ now, random, ...(wait !== undefined && { wait }) })) {
    if (typeof hook !== "function") throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
  }
  const firstLimit = Math.min(firstDelayMs, maxDelayMs)
  let attempt = 0
  let awakeMs = 0
  let last: number | undefined
  let planned = 0

  return {
    next(error) {
      const time = now()
      if (last !== undefined) {
        // A device that slept through the outage must not wake up and give up at once.
        awakeMs += Math.min(Math.max(0, time - last), planned + maxDelayMs)
      }
      if (awakeMs >= giveUpAfterMs) return undefined
      last = time
      attempt++
      planned = random() * (attempt === 1 ? firstLimit : Math.min(maxDelayMs, baseDelayMs * 2 ** Math.min(attempt - 2, 50)))
      const after = (error as { retryAfterMs?: unknown } | null | undefined)?.retryAfterMs
      if (typeof after === "number" && after >= 0 && after < Infinity) {
        planned = Math.max(planned, after + random() * firstLimit)
      }
      // Timers drop the fraction, so 0.5 and 1.5 both wait 1 ms and that millisecond gets twice the clients.
      // A longer timer than this fires at once, and "Retry-After" can ask for it.
      planned = Math.min(Math.ceil(planned), 2 ** 31 - 1)
      return planned
    },
    progress(newFrame) {
      if (newFrame) attempt = 0
      awakeMs = 0
      last = undefined
    },
    ...(wait && { wait }),
  }
}

/**
 * Reader options for a task that runs for hours: `readResumableFrames(connect, { ...longRunning(), cursor, parse })`.
 * The server must mark the last event with `end`. Without it, every clean close is an interruption.
 */
export function longRunning(options?: RetryOptions) {
  return {
    completion: "end" as const,
    retry: createRetry(options),
    idleTimeoutMs: 45_000,
    connectTimeoutMs: 15_000,
    keepDeliveries: true,
  }
}
