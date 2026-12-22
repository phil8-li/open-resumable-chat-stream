# Open Resumable Chat Stream

Open-source (MIT) dependency-free TypeScript library (@phil8-li/open-resumable-chat-stream) by Haoyang (Phil) Li (phil8-li) for resuming NDJSON chat streams after disconnects. Ships six entry points (root, /decoder, /sequence, /replay, /multiplexer, /transport) with strict split UTF-8 decoding, duplicate suppression, gap and replay-window expiry checks, opt-in pull-based backpressure and payload-free diagnostics, bounded O(1) replay buffers, and N-stream demultiplexing with isolated cancellation while keeping transport, auth, and durable storage in the host.

- Canonical site: https://phil8-li.github.io/open-resumable-chat-stream/
- Repository: https://github.com/phil8-li/open-resumable-chat-stream
- Package: `@phil8-li/open-resumable-chat-stream` (v0.1.0)
- License: MIT
- Author: Haoyang (Phil) Li (phil8-li)
- Agent setup runbook: https://phil8-li.github.io/open-resumable-chat-stream/setup.md
- Comparison & FAQ: https://phil8-li.github.io/open-resumable-chat-stream/compare/

## Verified facts

- **Runtime dependencies**: 0 (TypeScript dev-only; 33.4 kB packed tarball across 17 files)
- **Automated tests**: 70/70 passing in `test.mjs` (split UTF-8, ordered replay, crash-before-ack, backpressure, abort, live HTTP replay, 50,000-frame eviction, 100-stream multiplexing, 200,000-frame reconnect stress)
- **Measured throughput** (Linux x86_64, Node v24.23.0 isolated ABBA alternating suite (bench-compare.mjs, n=11, warmup=2)):
  - `ChatNdjsonDecoder` (16 KiB chunks): 4.24M frames/s (5.79M frames/s in bench.mjs)
  - `ChatNdjsonDecoder` (random ~125 B splits): 1.74M frames/s
  - `reader()` (16 KiB chunks): 1.59M frames/s (+24.4% vs c199ba8e)
  - `encodeBatch()`: 2.43M frames/s (+189.2% throughput, -34.0% peak heap vs c199ba8e)
  - `createStreamMultiplexer`: 1.66M frames/s (+55.6% throughput, -6.6% peak heap; 100 streams x 1,000 frames)
  - 10,000-frame random-split reconnects: 49.6 ms (+26.1% vs c199ba8e; 42.8 ms with encodeBatch, 18 forced reconnects)
- **Entry points**: 6 subpath exports exposing 22 runtime symbols

## Capabilities

- Strict UTF-8 NDJSON framing across arbitrary byte cuts (down to 1-byte chunks) with per-line BOM parity and an 8 MiB default frame cap
- Atomic sequence and cursor checks that skip replayed frames, throw IncompleteChatStreamError on gaps, and reject cursor regressions with ChatProtocolError
- Crash-safe async delivery via readFrames and readResumableFrames where checkpoints commit only on ordered ack() calls
- O(1) bounded circular ring-buffer replay log (createReplayBuffer) with exact gap and evictedBefore() boundary reporting
- O(1) N-stream demultiplexer (createStreamMultiplexer) with isolated cursors, allowlisting, and bounded per-stream queues
- Zero runtime dependencies and payload-free numeric stats() telemetry targeting Node.js 22+ and ES-module browsers

## Entry points

- `@phil8-li/open-resumable-chat-stream` — Direct UTF-8 wire encoder, flat abortable sync/async stream readers, opt-in wait-mode backpressure, payload-free diagnostics & stats() (encode, encodeBatch, reader, readFrames, readResumableFrames + all subpath re-exports (22 runtime symbols))
- `@phil8-li/open-resumable-chat-stream/decoder` — Bounded strict UTF-8 NDJSON decoder with zero-copy fast path, optimistic batch decoding, pushEach/nextLine, and stable ChatErrorCode values (ChatNdjsonDecoder, ChatProtocolError, CHAT_STREAM_MAX_FRAME_BYTES)
- `@phil8-li/open-resumable-chat-stream/sequence` — Transport-agnostic atomic validation for consecutive sequences, monotonic log cursors, replay suppression, and recoverable/resync/protocol error classification (IncompleteChatStreamError, ReplayWindowExpiredError, classifyStreamError, isRecoverableStreamError, isResyncRequiredError, createSequenceState, applySequence, checkNextSequence)
- `@phil8-li/open-resumable-chat-stream/replay` — O(1) circular ring buffer storing private pre-encoded NDJSON frames with frame/byte caps, evictedBefore() reporting, and replayOrThrow() (createReplayBuffer, DEFAULT_REPLAY_MAX_FRAMES)
- `@phil8-li/open-resumable-chat-stream/multiplexer` — O(1) N-stream demultiplexer with isolated cursors, bounded per-stream queues, independent per-stream cancellation & FIFO tombstones, and onStreamError (createStreamMultiplexer, DEFAULT_MAX_STREAMS, DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM)
- `@phil8-li/open-resumable-chat-stream/transport` — Deterministic seeded fault-injecting in-memory NDJSON transport fixture for UTF-8 splits, blank lines, duplicates, gaps, disconnects, and replay window expiry (createMemoryTransport)

## Quickstart

```sh
npm install github:phil8-li/open-resumable-chat-stream
```

Or clone and verify all 70 tests locally:

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm run typecheck && npm test
node example.mjs
```

## Wire errors and recovery

- `IncompleteChatStreamError` (subclass of `ChatProtocolError`): sequence gap detected. Reconnect from the last durable checkpoint or fetch a fresh snapshot if history expired.
- `ChatProtocolError`: wrong stream, invalid sequence/cursor, cursor regression, mixed sequenced/unsequenced modes, invalid JSON or UTF-8, oversized frame, invalid callback, stream limit, or unacknowledged window exceeded. Fix the producer or consumer; never skip the bad frame; discard failed readers/decoders.
- `AbortSignal` / transport error: stop the current connection and retry from durable state with a fresh signal. `readResumableFrames` never retries protocol, parser, or abort errors by default.
