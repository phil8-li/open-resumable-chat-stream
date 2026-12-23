import type { Retry } from "./protocol.js";
export type RetryOptions = {
    /** Longest wait before the first attempt (default 20). A random part of it spreads many clients. */
    firstDelayMs?: number;
    /** Longest wait before the second attempt (default 500). It doubles with each attempt after that. */
    baseDelayMs?: number;
    /** Longest wait before any attempt (default 30,000). */
    maxDelayMs?: number;
    /** Give up after this much time awake without one byte (default 3,600,000). 0 never retries, Infinity never gives up. */
    giveUpAfterMs?: number;
    now?: () => number;
    random?: () => number;
    /** Replaces the timer, for example to wake early on an `online` event. */
    wait?: Retry["wait"];
};
/**
 * Exponential delays with full jitter. A new frame resets everything. Bytes without a new frame reset
 * only the outage clock, so a server that crashes in a loop still sees growing delays.
 * The instance keeps state: use one for each stream.
 */
export declare function createRetry(options?: RetryOptions): Retry;
/**
 * Reader options for a task that runs for hours: `readResumableFrames(connect, { ...longRunning(), cursor, parse })`.
 * The server must mark the last event with `end`. Without it, every clean close is an interruption.
 */
export declare function longRunning(options?: RetryOptions): {
    completion: "end";
    retry: Retry;
    idleTimeoutMs: number;
    connectTimeoutMs: number;
    keepDeliveries: boolean;
};
