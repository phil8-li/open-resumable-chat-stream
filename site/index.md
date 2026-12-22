# Open Resumable Chat Stream

Open-source (MIT) dependency-free TypeScript library (@phil8-li/open-resumable-chat-stream) by Haoyang (Phil) Li (phil8-li) for resuming NDJSON chat streams after disconnects. Ships five entry points (root, /decoder, /sequence, /replay, /multiplexer) with strict split UTF-8 decoding, duplicate suppression, gap and cursor regression checks, bounded O(1) replay buffers, and N-stream demultiplexing while keeping transport, auth, and durable storage in the host.

- Canonical site: https://phil8-li.github.io/open-resumable-chat-stream/
- Repository: https://github.com/phil8-li/open-resumable-chat-stream
- Package: `@phil8-li/open-resumable-chat-stream` (v0.1.0)
- License: MIT
- Author: Haoyang (Phil) Li (phil8-li)
- Agent setup runbook: https://phil8-li.github.io/open-resumable-chat-stream/setup.md
- Comparison & FAQ: https://phil8-li.github.io/open-resumable-chat-stream/compare/

## Verified facts

- **Runtime dependencies**: 0 (TypeScript dev-only; 20.9 kB packed tarball across 15 files)
- **Automated tests**: 36/36 passing in `test.mjs` (split UTF-8, ordered replay, crash-before-ack, backpressure, abort, live HTTP replay, 50,000-frame eviction, 100-stream multiplexing, 200,000-frame reconnect stress)
- **Measured throughput** (Linux x86_64, Node v24.23.0 in-memory fixture (bench.mjs)):
  - `ChatNdjsonDecoder` (16 KiB chunks): 5.60M frames/s
  - `ChatNdjsonDecoder` (random ~125 B splits): 1.95M frames/s
  - `reader()` (16 KiB chunks): 1.44M frames/s
  - `encodeBatch()`: 1.10M frames/s
  - `createStreamMultiplexer`: 1.06M frames/s (100 streams x 1,000 frames, peakQueuedFrames: 1)
  - 10,000-frame random-split reconnects: 59.02 ms (52.03 ms with encodeBatch, 18 forced reconnects)
- **Entry points**: 5 subpath exports exposing 17 runtime symbols

## Capabilities

- Strict UTF-8 NDJSON framing across arbitrary byte cuts (down to 1-byte chunks) with per-line BOM parity and an 8 MiB default frame cap
- Atomic sequence and cursor checks that skip replayed frames, throw IncompleteChatStreamError on gaps, and reject cursor regressions with ChatProtocolError
- Crash-safe async delivery via readFrames and readResumableFrames where checkpoints commit only on ordered ack() calls
- O(1) bounded circular ring-buffer replay log (createReplayBuffer) with exact gap and evictedBefore() boundary reporting
- O(1) N-stream demultiplexer (createStreamMultiplexer) with isolated cursors, allowlisting, and bounded per-stream queues
- Zero runtime dependencies and payload-free numeric stats() telemetry targeting Node.js 22+ and ES-module browsers

## Entry points

- `@phil8-li/open-resumable-chat-stream` — Full wire encoder, sync/async stream readers, automatic host-driven reconnects, and payload-free stats() (encode, encodeBatch, reader, readFrames, readResumableFrames + all subpath re-exports (17 runtime symbols))
- `@phil8-li/open-resumable-chat-stream/decoder` — Bounded strict UTF-8 NDJSON decoder with zero-copy fast path, optimistic batch decoding, and pushEach/nextLine (ChatNdjsonDecoder, ChatProtocolError, CHAT_STREAM_MAX_FRAME_BYTES)
- `@phil8-li/open-resumable-chat-stream/sequence` — Transport-agnostic atomic validation for consecutive sequences, monotonic log cursors, and replay suppression (IncompleteChatStreamError, createSequenceState, applySequence, checkNextSequence)
- `@phil8-li/open-resumable-chat-stream/replay` — O(1) circular ring buffer storing private pre-encoded NDJSON frames with frame/byte caps and evictedBefore() reporting (createReplayBuffer, DEFAULT_REPLAY_MAX_FRAMES)
- `@phil8-li/open-resumable-chat-stream/multiplexer` — O(1) N-stream demultiplexer with isolated cursors, per-stream bounded queues, and optional onStreamError fault isolation (createStreamMultiplexer, DEFAULT_MAX_STREAMS, DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM)

## Quickstart

```sh
npm install github:phil8-li/open-resumable-chat-stream
```

Or clone and verify all 36 tests locally:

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
