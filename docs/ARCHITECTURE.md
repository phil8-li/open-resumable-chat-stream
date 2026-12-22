# Architecture

## Source of truth

Start in `src/decoder.ts`, `src/sequence.ts`, `src/wire.ts`, `src/replay.ts`, `src/multiplexer.ts`, `src/transport.ts`, and `src/index.ts`.

- `/decoder` is the bounded strict UTF-8 NDJSON reader (`ChatNdjsonDecoder`) with an offset cursor, zero-copy complete-line fast path, optimistic batch decoding for multi-line chunks, non-generator callbacks (`pushEach` / `finishEach` / `nextLine`), and stable `ChatErrorCode` codes on `ChatProtocolError`.
- `/sequence` validates ordered delivery and monotonic cursors independently of any transport (`createSequenceState`, `applySequence`, `checkNextSequence`), defines `IncompleteChatStreamError` and `ReplayWindowExpiredError` (`resyncRequired: true`), and classifies failures via `classifyStreamError`, `isRecoverableStreamError`, and `isResyncRequiredError`. Log cursors may skip positions; delivery sequence numbers must be consecutive.
- `/replay` provides `createReplayBuffer`, an O(1) circular ring buffer storing private pre-encoded NDJSON bytes with frame-count and byte caps, exact `evictedBefore()` reporting, `replayAfter()`, and `replayOrThrow()` (which throws `ReplayWindowExpiredError` when requested history has been evicted or lies ahead of the log).
- `/multiplexer` provides `createStreamMultiplexer`, an O(1) N-stream demultiplexer with isolated cursors, bounded per-stream queues, optional `onStreamError` fault isolation, independent per-stream cancellation (`cancel(stream)`, `isCancelled(stream)`, per-stream `AbortSignal` on `register`), bounded FIFO cancellation tombstones (`maxCancelledStreams`) so late frames never stall sibling streams, and payload-free `onDiagnostic` / `stats()`.
- `/transport` provides `createMemoryTransport`, a deterministic seeded fault-injecting in-memory NDJSON fixture (not a production transport or authorization boundary) covering arbitrary UTF-8 splits, blank lines, duplicates, out-of-order frames, dropped frames, stale cursors, oversized/malformed/invalid-UTF-8 lines, mid-frame disconnects, replay window expiry, and isolated simulated `networkWaitMs`.
- Root (`/`) re-exports all subpaths and provides `encode`, `encodeBatch`, `reader`, `readFrames`, and `readResumableFrames` (backed by a single flat abortable generator with optional `backpressure: "wait"`, `highWaterMarkFrames` / `highWaterMarkBytes`, `maxPendingBytes`, and strictly payload-free `onDiagnostic` & `stats()`).

## Consumer boundary, dedup window, and durability

- **Host ownership**: The host owns stream authorization, durable persistence, transport lifecycle, and retry limits. `applySequence` advances its argument; `reader`, `readFrames`, `readResumableFrames`, and `createStreamMultiplexer` validate atomically and commit cursors only after delivery/acknowledgement succeeds.
- **Deduplication window**: Replay suppression is strictly sequence-monotonic (`sequence <= lastSequence` is ignored without comparing historical payloads). Server-side replay history is bounded by `maxFrames` / `maxBytes`; cursors outside the retained window raise `ReplayWindowExpiredError` so the host performs a full snapshot resync instead of silently losing frames. Multiplexer cancellation tombstones are bounded FIFO (`maxCancelledStreams`, default `max(4096, 4 * maxStreams)`).
- **Persistence responsibility & no cross-process exactly-once**: `ack()` updates only in-memory state and returns an immutable checkpoint copy. Call `ack()` only after durable persistence completes. Across process crashes or multiple consumers, delivery is **at-least-once**, never cross-process exactly-once—make side effects idempotent keyed by `(stream, sequence)` or commit effects and checkpoints in one atomic transaction.
- **Payload-free telemetry**: `stats()`, `onDiagnostic`, and `ChatProtocolError` messages never include frame payload data.

## Composition and compatibility

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.

Treat the exported contract as the integration point. Keep optional adapters separate from the core. Wire framing and cursor shapes remain 100% backwards-compatible; new options (`backpressure`, `onDiagnostic`, `maxPendingBytes`, `maxCancelledStreams`, per-stream `signal`) are opt-in and can be rolled back without changing stored cursors or NDJSON logs.
