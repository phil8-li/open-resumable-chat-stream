# Architecture

## Source of truth

Start in `src/decoder.ts`, `src/sequence.ts`, `src/wire.ts`, `src/replay.ts`, `src/multiplexer.ts`, and `src/index.ts`.

- `/decoder` is the bounded strict UTF-8 NDJSON reader with an offset cursor, zero-copy complete-line fast path, optimistic batch decoding for multi-line chunks, and non-generator callbacks (`pushEach` / `finishEach` / `nextLine`).
- `/sequence` validates ordered delivery and monotonic cursors independently of any transport (`createSequenceState`, `applySequence`, `checkNextSequence`). Log cursors may skip positions; delivery sequence numbers must be consecutive.
- `/replay` provides `createReplayBuffer`, an O(1) circular ring buffer storing pre-encoded NDJSON frames with frame-count and byte caps and exact eviction boundary reporting.
- `/multiplexer` provides `createStreamMultiplexer`, an O(1) N-stream demultiplexer with isolated cursors, bounded per-stream queues, and optional per-stream fault isolation.
- Root (`/`) re-exports all subpaths and provides `encode`, `encodeBatch`, `reader`, `readFrames`, and `readResumableFrames`.

## Consumer boundary

The host owns stream authorization, durable persistence, transport lifecycle, and retry policy. `applySequence` advances its argument; `reader`, `readFrames`, `readResumableFrames`, and `createStreamMultiplexer` validate atomically and commit cursors only after delivery/acknowledgement succeeds. Telemetry (`stats()`) reports numeric counters only and never includes payload data.

## Composition

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.

Treat the exported contract as the integration point. Keep optional adapters separate from the core. A breaking change needs a migration example and a way to read existing data.
