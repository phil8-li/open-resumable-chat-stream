# Verification

Use Node 24 and npm from the repository root. The package targets Node 22+; CI uses Node 24.

```sh
npm ci
npm run build && npm run typecheck && npm test
node example.mjs
node examples/browser-readable-stream.mjs
node examples/node-async-consumer.mjs
npm run stress
node bench.mjs
npm pack --dry-run && sh test-pack.sh
node site/aeo-gen.mjs --check
git diff --exit-code -- dist
```

- **Unit & robustness tests (`npm test`, 77 tests)**:
  - [test.mjs](../test.mjs) (41 tests) covers ordered replay, protocol error types and unchanged state, partial UTF-8, per-line BOM stripping parity, shared decoder recovery and batch fallback, opt-in pending byte budgets, `encode` mutating-getter / boundary-integer / 65,536-BMP-code-unit / prototype-pollution / standalone-buffer invariants, `encodeBatch` byte parity, `checkNextSequence`, canonical wire fast-path rejection, early iteration exit and buffer release, crash before ack, abort while waiting for bytes or reconnect backoff, `.throw()` consumer-error isolation in `readResumableFrames`, `maxQueuedFrames` and `maxQueuedBytes` backpressure, payload-free `stats()` telemetry, `readResumableFrames` reconnect recovery (unit and live loopback HTTP), `createReplayBuffer` reentrancy guard, primitive fast-path JSON parity, chunked `>64 KiB` replay, mutation isolation, exact cursor recovery and 50,000-frame ring-buffer eviction, `createStreamMultiplexer` callback reentrancy/close checks, stream isolation and 100-stream × 1,000-frame partial-reconnect stress, and a 200,000-frame random-split reconnect stress test.
  - [test-robustness.mjs](../test-robustness.mjs) (36 tests) covers deterministic `createMemoryTransport` splits (`1byte`, `mid-utf8`, `random`, `fixed`), blank lines, duplicates, one-shot faults (`out-of-order`, `drop`, `stale-cursor`, `oversized`, `invalid-utf8`, `malformed-json`, `disconnect`), `ReplayWindowExpiredError` lower and future boundaries, `createReplayBuffer.replayOrThrow`, default 1,024-frame + dual frame/byte caps, caught-up vs gap distinction, end-to-end snapshot-recovery deduplication (including overlap + concurrent eviction races), `classifyStreamError` / `isRecoverableStreamError` / `isResyncRequiredError`, durable-ack-only cursor advancement, `backpressure: "wait"` frame and byte gating, immediate `QUEUE_BYTE_LIMIT` rejection for oversized frames (`> maxQueuedBytes`) without stalling when `queuedFrames > 0`, exact `maxQueuedBytes` boundary waiting, high-water diagnostics, abort/return/throw wakeup (with and without `AbortSignal`), single-listener abort hoisting, payload-free diagnostic assertions, multiplexer recovery after recoverable `QUEUE_FRAME_LIMIT`/`QUEUE_BYTE_LIMIT`/`PENDING_BYTE_LIMIT`/`PENDING_CHUNK_LIMIT`/`STREAM_LIMIT`/`UNKNOWN_STREAM` errors, terminal wire-error & abort decoder-byte cleanup, independent per-stream multiplexer cancellation (`cancel`, per-stream `AbortSignal`, bounded FIFO tombstones, and undelivered-frame `ack()` protection), and the `answers` integration contract (NDJSON UTF-8 markdown deltas & GenUI surface events across reconnects).
- **Platform-decoupled examples**:
  - [examples/browser-readable-stream.mjs](../examples/browser-readable-stream.mjs) runs purely on Web Standards (`ReadableStream`, `TextEncoder`, `AbortController`, zero `node:*` imports / zero `Buffer`).
  - [examples/node-async-consumer.mjs](../examples/node-async-consumer.mjs) exercises slow atomic temp-file+rename disk checkpoints, reconnect recovery, `replayOrThrow` resync handling, fatal protocol rejection, and mid-write cancellation + resume.
- **Standalone stress, 1M-frame & 100ms RTT suites (`npm run stress`, `node --expose-gc stress.mjs --challenge`)**:
  - [stress.mjs](../stress.mjs) runs outside CI to exercise 100,000 fixed-seed frames across 100 concurrent logical streams with 1,000 total interruptions (10 per stream), real 100 ms slow-consumer persistence under `backpressure: "wait"`, multi-stream independent cancellation, out-of-window replay eviction (`ReplayWindowExpiredError`), strict bound checks (`bufferedBytes`, `queuedFrames`, `queuedBytes`), isolated protocol vs wait timings, and raw-byte multi-connection minimal failure reproducer capture & replay (`--emit-repro`). With `--challenge`, it additionally runs the 1,000,000-frame full stress load (dual frame/byte caps, slow consumers, oversized frame rejections, expired-cursor resync), 100 concurrent resumable streams × 10,000 frames (1,000,000 frames / 10,000 total reconnects, 100 per stream), and the loopback HTTP 100 ms RTT 100-frame backlog catch-up benchmark (single-window 100 ms delay and 3×100 ms server-paced chunk delivery).
- **Alternating benchmarks & identical-event-log parity (`bench-compare.mjs`, `bench.mjs`)**:
  - [bench-compare.mjs](../bench-compare.mjs) spawns isolated per-group child processes (`--expose-gc`) in ABBA counterbalanced alternating order against a baseline checkout (`--baseline <dir> --candidate <dir> --runs 11 --warmup 2`), reporting warmup, sample size, median, P95, throughput, peak heap, peak ArrayBuffers, RSS, `dist/` & `.tgz` artifact sizes, and running an identical multi-fault event-log parity suite.
  - [bench.mjs](../bench.mjs) provides a quick local smoke benchmark. Timing and memory are observations, not hard CI thresholds.
- **Archive verification (`sh test-pack.sh`)**:
  - [test-pack.sh](../test-pack.sh) builds the real tarball, installs it offline in a new temporary directory, runs `example.mjs` by package name, typechecks installed `.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`, and `/transport` declarations with `--strict --exactOptionalPropertyTypes --noUncheckedIndexedAccess --module nodenext`, and executes runtime checks across all exports. CI also checks tracked `dist` for drift.
