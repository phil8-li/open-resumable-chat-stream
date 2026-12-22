# Open Resumable Chat Stream handoff

Read [requirements](REQUIREMENTS.md), [architecture](ARCHITECTURE.md) and the [roadmap](ROADMAP.md). Start with [sequence](../src/sequence.ts), [decoder](../src/decoder.ts), [wire](../src/wire.ts), [replay](../src/replay.ts), [multiplexer](../src/multiplexer.ts), [transport](../src/transport.ts) and [index](../src/index.ts). Apply transitions atomically until delivery/acknowledgement succeeds. Checkpoint per authorized stream; after a disconnect replay the last committed frame and continue with the next one.

## Operational boundaries & migration

- **Deduplication & retention window**: Sequence deduplication ignores `sequence <= lastSequence` monotonically without comparing historical payloads. `createReplayBuffer` retains a bounded ring (`maxFrames` / `maxBytes`); checkpoints outside the retained window raise `ReplayWindowExpiredError` (`code: "REPLAY_WINDOW_EXPIRED"`, `resyncRequired: true`) via `replayOrThrow()` / `createMemoryTransport`. Multiplexer cancellation tombstones are bounded FIFO (`maxCancelledStreams`, default `max(4096, 4 * maxStreams)`).
- **Persistence responsibility**: `ack()` commits only in memory. Persist durable state first, then call `ack()`. Across process crashes or multiple consumers, delivery is **at-least-once**, never cross-process exactly-once—use `(stream, sequence)` idempotency keys or atomic DB transactions.
- **Migration & rollback**: Wire format, stored cursors, and all existing entrypoints (`.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`) are 100% backwards-compatible. Rollback requires only removing opt-in usage of new options (`backpressure: "wait"`, `onDiagnostic`, `mux.cancel`, `replayOrThrow`, `/transport`) and reverting to `c199ba8e` / `13ac959`.

## Verification record

Linux x86_64, Node v24.23.0 (plus Node v22.23.2 test verification), TypeScript 5.9.3, zero runtime dependencies. With dependencies already installed:

```sh
npm run build && npm run typecheck && npm test
node example.mjs && node examples/browser-readable-stream.mjs && node examples/node-async-consumer.mjs
npm run stress
node bench.mjs
node bench-compare.mjs --baseline <baseline-dir> --candidate . --runs 11 --warmup 2
npm pack --dry-run && sh test-pack.sh
node site/aeo-gen.mjs --check
git diff --exit-code -- dist
```

- **Tests**: **70/70 passing** on both Node v24.23.0 and Node v22.23.2 (`test.mjs`: 41, `test-robustness.mjs`: 29), covering split UTF-8, per-line BOM parity, 65,536-BMP-code-unit / surrogate / boundary-int / getter / prototype-pollution encode parity, canonical decode rejection, deterministic `createMemoryTransport` faults (`disconnect`, `duplicate`, `out-of-order`, `drop`, `stale-cursor`, `oversized`, `invalid-utf8`, `malformed-json`), `ReplayWindowExpiredError` lower/future boundaries and `replayOrThrow`, `classifyStreamError`, `backpressure: "wait"` frame/byte pull-gating, payload-free `onDiagnostic` + `stats()`, hang-free `return()`/`throw()`/abort wakeup, independent per-stream multiplexer cancellation (`cancel`, per-stream `AbortSignal`, bounded FIFO tombstones, undelivered-frame `ack()` protection), live loopback HTTP recovery, 50k ring-buffer eviction, 100-stream × 1k-frame mux, and 200k random-split reconnect stress.
- **Standalone stress (`npm run stress`, seed `0x51eed100`)**:
  - Scenario A: 100,000 frames / 100 logical streams / 1,000 reconnects — `missing=0`, `dup=0`, `bpWaits=25`, `peakBuf=250 B`, `peakQueued=2` (`156 B`), `protocolCpu=311.23 ms` vs `fixtureGen=115.03 ms` (321,303 f/s).
  - Scenario B: real 100 ms slow consumer (`consumerWait=501.52 ms`, `networkWait=142.28 ms`, `protocolCpu=2.25 ms`), multi-chunk `backpressure: "wait"` (`bpWaits=10`, `pullGated=true`), mid-write abort + resume, and multi-stream independent cancellation.
  - Scenario C: exact `maxFrames` / `maxBytes` (`peak=511 B <= 512 B`) retention boundaries, `replayOrThrow()`, post-resync continuation, and `createMemoryTransport` expiry (`reconnects=0`).
  - Minimal failure reproducer self-test: verified raw-byte multi-attempt (`readResumableFrames`, `INVALID_UTF8`) and single-attempt (`readFrames`, `SEQUENCE_GAP`) round-trips.
- **Packaging**: `npm pack --dry-run` (17 files, 33.4 kB packed, 143.9 kB unpacked, `"sideEffects": false`) and `sh test-pack.sh` offline tarball install verified `--strict --exactOptionalPropertyTypes --noUncheckedIndexedAccess --module nodenext` declarations and runtime behavior for `.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`, and `/transport`.
- **Measured before-vs-after alternating benchmarks** (`bench-compare.mjs`, ABBA counterbalanced per-group isolated processes, `--expose-gc`, warmup=2, `n=11`, seed `0x51eed`, baseline `c199ba8e` vs candidate, Linux x86_64 Node v24.23.0; 10/10 identical event-log parity PASSED):
  - **`encodeBatch_200k` (16.16 MiB wire)**: 238.4 ms → **82.4 ms** (P95 250.3 → 92.2 ms, 2.43M f/s, **+189.2%**), peak heap 65.2 → **43.0 MiB (-34.0%)**, RSS 227.3 → **138.9 MiB (-38.9%)**.
  - **`encode_200k` (standalone `Uint8Array`)**: 359.0 ms → **206.5 ms** (P95 367.8 → 216.6 ms, 969k f/s, **+73.9%**), peak heap 113.7 → **84.2 MiB (-26.0%)**, RSS 315.3 → **264.9 MiB (-16.0%)**.
  - **`replay_append_50k`**: 233.2 ms → **121.7 ms** (P95 275.9 → 134.7 ms, 411k f/s, **+91.5%**), peak heap 19.5 → **19.2 MiB (-1.6%)**.
  - **`replay_read_50k`**: 99.0 ms → **54.6 ms** (P95 125.3 → 66.4 ms, 916k f/s, **+81.5%**), peak heap 18.8 → 19.0 MiB (+0.6%).
  - **`multiplexer_100x1000`**: 93.9 ms → **60.3 ms** (P95 105.0 → 71.3 ms, 1.66M f/s, **+55.6%**), peak heap 23.4 → **21.9 MiB (-6.6%)**, RSS 124.4 → **119.6 MiB (-3.8%)**.
  - **`reconnects_10k_same_api`**: 62.5 ms → **49.6 ms** (P95 81.1 → 51.2 ms, 202k f/s, **+26.1%**), peak heap 9.8 → 9.8 MiB (+0.5%).
  - **`reconnects_10k_batch`**: 48.7 ms → **42.8 ms** (P95 72.5 → 52.4 ms, 234k f/s, **+13.8%**), peak heap 9.9 → **9.8 MiB (-1.7%)**.
  - **`reader_16k_200k` / `reader_random_200k`**: 156.6 → **125.8 ms (+24.4%, heap -0.7%)** / 235.9 → **201.0 ms (+17.4%, heap -2.6%)**.
  - **`decoder_16k_200k` / `decoder_random_200k`**: 46.2 → 47.1 ms (-2.0%, P95 51.9 → 48.8 ms, heap +0.1%) / 117.8 → **114.8 ms (+2.7%, heap +0.1%)**.
  - **`resumable_50k_protocol` (49 reconnects)**: 131.6 ms → **112.6 ms** (P95 162.2 → 141.6 ms, **+16.9%**), peak heap 14.7 → 15.6 MiB (+6.3%, +0.9 MiB).

Unverified: real browser engines (Safari/Firefox/Chromium DOM beyond Web Standards run in Node 22/24), macOS/Windows OSes, remote GitHub Actions CI, production transports, and external databases. The replay server is a loopback fixture only. No crash-proof cross-process exactly-once side effects are promised.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
