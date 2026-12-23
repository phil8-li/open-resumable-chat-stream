# Open Resumable Chat Stream handoff

Read [requirements](REQUIREMENTS.md), [architecture](ARCHITECTURE.md) and the [roadmap](ROADMAP.md). Start with [sequence](../src/sequence.ts), [decoder](../src/decoder.ts), [wire](../src/wire.ts), [replay](../src/replay.ts), [multiplexer](../src/multiplexer.ts), [transport](../src/transport.ts) and [index](../src/index.ts). Apply transitions atomically until delivery/acknowledgement succeeds. Checkpoint per authorized stream; after a disconnect replay the last committed frame and continue with the next one.

## Operational boundaries & migration

- **Deduplication & retention window**: Sequence deduplication ignores `sequence <= lastSequence` monotonically without comparing historical payloads. `createReplayBuffer` retains a bounded ring (`maxFrames` / `maxBytes`); checkpoints outside the retained window raise `ReplayWindowExpiredError` (`code: "REPLAY_WINDOW_EXPIRED"`, `resyncRequired: true`) via `replayOrThrow()` / `createMemoryTransport`. Multiplexer cancellation tombstones are bounded FIFO (`maxCancelledStreams`, default `max(4096, 4 * maxStreams)`).
- **Persistence responsibility**: `ack()` commits only in memory. Persist durable state first, then call `ack()`. Across process crashes or multiple consumers, delivery is **at-least-once**, never cross-process exactly-once—use `(stream, sequence)` idempotency keys or atomic DB transactions.
- **Migration & rollback**: Wire format, stored cursors, and all existing entrypoints (`.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`, `/transport`) are 100% backwards-compatible. Rollback requires only reverting to `75de6a8` (or removing opt-in usage of `backpressure: "wait"`, `onDiagnostic`, `mux.cancel`, `replayOrThrow`, `/transport` to revert to `c199ba8e` / `13ac959`).

## Verification record

Linux x86_64 (64-vCPU, 117 GiB RAM), Node v24.23.0, TypeScript 5.9.3, zero runtime dependencies. With dependencies already installed:

```sh
npm run build && npm run typecheck && npm test
node example.mjs && node examples/browser-readable-stream.mjs && node examples/node-async-consumer.mjs
npm run stress
node --expose-gc stress.mjs --challenge
node bench.mjs
node bench-compare.mjs --baseline <baseline-dir> --candidate . --runs 11 --warmup 2
npm pack --dry-run && sh test-pack.sh
node site/aeo-gen.mjs --check && node site/check.mjs && node site/aeo-audit.mjs
git diff --exit-code -- dist
```

- **Hardening fixes (vs baseline `75de6a8`)**:
  - `src/multiplexer.ts`: Fixed `processLines` setting `finished = true` before `try`, which permanently bricked the multiplexer (`READER_CLOSED`) after any recoverable error (`QUEUE_FRAME_LIMIT`, `QUEUE_BYTE_LIMIT`, `PENDING_BYTE_LIMIT`, `PENDING_CHUNK_LIMIT`, `STREAM_LIMIT`, `UNKNOWN_STREAM`, or per-stream errors). Added a bounded 1-line `deferredLine` retry stash (accounted in `stats().bufferedBytes`) for transient queue backpressure (`QUEUE_FRAME_LIMIT`, and `QUEUE_BYTE_LIMIT` when `lineBytes <= maxQueuedBytesPerStream`) so draining/acking (or cancelling) and flushing (`push(new Uint8Array(0))` or next chunk / `finish()`) preserves exact wire order across multi-frame batches and split trailing frames without `SEQUENCE_GAP`; non-backpressure per-stream errors without `onStreamError` consume the offending line (use `onStreamError` for batch isolation or reconnect/replay from `cursors()`). Attached a detached-on-close/finish `{ once: true }` abort listener plus post-`onFrame` signal checks so both idle and in-callback mux-level `AbortSignal` aborts, `close()`, and terminal wire/decoder errors fail closed and release all buffered/queued bytes immediately (`bufferedBytes === 0`, `queuedBytes === 0`, 0 leaked listeners). Added `slotMutationEpoch` to skip redundant post-`parse` map lookups and guarded mux-level aborts from being swallowed by `onStreamError`.
  - `src/index.ts`: Fixed `frameStream` (`backpressure: "wait"`) checking `lineBytes > maxQueuedBytes` *after* `await waitForCapacity(lineBytes)`, which previously stalled waiting for prior `ack()` calls and emitted spurious `backpressure_enter`/`backpressure_exit` events on oversized frames that could never fit. Oversized frames now fail immediately with `QUEUE_BYTE_LIMIT` (`backpressureWaits === 0`).
  - `src/replay.ts` & `src/wire.ts`: Read `afterSequence` once in `replayOrThrow`, expanded `REPLAY_DECODE_SCRATCH_BYTES` to 64 KiB, and added a 1-slot repeated-stream decode prefix cache in `tryDecodeCanonicalStringFrame` (activated only on consecutive identical stream names to avoid multi-stream allocation churn).
- **Tests**: **77/77 passing** on Node v24.23.0 (`test.mjs`: 41, `test-robustness.mjs`: 36), adding coverage for multiplexer recovery after `QUEUE_FRAME_LIMIT`/`QUEUE_BYTE_LIMIT`/`PENDING_BYTE_LIMIT`/`PENDING_CHUNK_LIMIT`/`STREAM_LIMIT`/`UNKNOWN_STREAM`, terminal wire/abort decoder-byte release, immediate wait-mode `QUEUE_BYTE_LIMIT` rejection when `queuedFrames > 0` plus exact `maxQueuedBytes` boundary waiting, default 1,024-frame & dual frame/byte replay limits, caught-up vs gap distinction, end-to-end snapshot-recovery deduplication (with overlap replay and concurrent eviction races), and the `answers` integration contract (NDJSON UTF-8 markdown deltas & GenUI surface events across reconnects).
- **Standalone & challenge stress (`npm run stress` & `node --expose-gc stress.mjs --challenge`, seed `0x51eed100`)**:
  - Scenario A (concurrent): 100,000 frames / 100 concurrent logical streams / 1,000 reconnects — `missing=0`, `dup=0`, `bpWaits=22`, `peakBuf=253 B`, `peakQ=2` (`156 B`), `protocolCpu=473.77 ms` (211k f/s).
  - Scenario B: real 100 ms slow consumer (`consumerWait=501.79 ms`, `networkWait=143.60 ms`, `protocolCpu=2.32 ms`), multi-chunk `backpressure: "wait"` (`bpWaits=10`, `pullGated=true`), mid-write abort + resume, and multi-stream independent cancellation.
  - Scenario C: exact `maxFrames` / `maxBytes` (`peak=511 B <= 512 B`) retention boundaries, `replayOrThrow()`, post-resync continuation, and `createMemoryTransport` expiry (`reconnects=0`).
  - Scenario D (1M-frame full load): **1,000,000 frames** in 1,292–1,392 ms (718k–774k f/s), 49 reconnects, 98 duplicates suppressed, `missing=0`, `dup=0`, dual replay caps enforced (`1024/1024` frames, `4029/4096 B`), 11 atomic oversized replay rejections + 11 decoder rejections, 5 expired-cursor resync checks (`ReplayWindowExpiredError`), slow consumer bounded, heap growth after GC `+0.31–0.45 MiB`.
  - Scenario E (100 concurrent streams scaled): **100 concurrent `readResumableFrames` streams × 10,000 frames = 1,000,000 frames / 10,000 total reconnects (100 serial reconnects/stream)** in 2,806–2,950 ms (339k–356k f/s), 10,000 overlap duplicates suppressed, `missing=0`, `dup=0`, heap growth after GC `+0.06–0.11 MiB`.
  - Scenario F (local 100 ms RTT catch-up benchmark, 100-frame backlog over loopback HTTP, target `p95 <= 1,000 ms`):
    - Single-window HTTP (single request with 100 ms injected server-side delay, `n=100`, warmup=2): `p50=102.21 ms`, **`p95=103.12 ms`**, `p99=104.44 ms`, `max=105.09 ms` (first-frame recovery `p95=102.75 ms`) — **PASS**.
    - Paced 3-chunk HTTP (single request with three 100 ms server-injected chunk delays, not 3 measured round trips; `n=20`, warmup=2): `p50=302.10 ms`, **`p95=303.13 ms`**, `max=304.03 ms` (`p99` omitted for `n < 100`) — **PASS**.
  - Minimal failure reproducer self-test: verified raw-byte multi-attempt (`readResumableFrames`, `INVALID_UTF8`) and single-attempt (`readFrames`, `SEQUENCE_GAP`) round-trips.
- **Packaging & site checks**: `npm pack --dry-run` (17 files, 34.7 kB packed, 150.4 kB unpacked, `"sideEffects": false`), `sh test-pack.sh` offline tarball install (`--strict --exactOptionalPropertyTypes --noUncheckedIndexedAccess --module nodenext` across all 6 exports), `site/aeo-gen.mjs --check`, `site/check.mjs` (9/9), and `site/aeo-audit.mjs` (22/22) all passed.
- **Isolated ABBA benchmark parity vs baseline `75de6a8`** (`bench-compare.mjs --runs 11 --warmup 2`, seed `0x51eed`, `--expose-gc`): 10/10 identical event-log parity PASSED (`wireHash=615096f1...`); median throughput preserved across all 12 benchmarks (`replay_append_50k` -5.26%, `resumable_50k_protocol` -5.31%, `encodeBatch_200k` -3.53%, `reconnects_10k_same_api` -1.89%, `multiplexer_100x1000` heap -2.19%, `reader_random_200k` heap -2.87%). Historical baseline vs `c199ba8e` comparison remains in README.md.

Unverified: real browser engines (Safari/Firefox/Chromium DOM beyond Web Standards run in Node 22/24), macOS/Windows OSes, remote GitHub Actions CI, production transports, and external databases. The replay server is a loopback fixture only. No crash-proof cross-process exactly-once side effects are promised.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
