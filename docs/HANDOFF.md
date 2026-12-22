# Open Resumable Chat Stream handoff

Read [requirements](REQUIREMENTS.md), [architecture](ARCHITECTURE.md) and the [roadmap](ROADMAP.md). Start with [sequence](../src/sequence.ts), [decoder](../src/decoder.ts), [wire](../src/wire.ts), [replay](../src/replay.ts), [multiplexer](../src/multiplexer.ts) and [index](../src/index.ts). Apply transitions atomically until delivery/acknowledgement succeeds. Checkpoint per authorized stream; after a disconnect replay the last committed frame and continue with the next one. Use idempotent host handling for crashes before persistence.

## Verification record

Linux x86_64, Node v24.23.0, TypeScript 5.9.3, zero runtime dependencies. With dependencies already installed:

```sh
npm run build && npm run typecheck && npm test && node example.mjs && node bench.mjs && npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

- **Tests**: 36/36 passing (up from 18 in Round 1), including live loopback HTTP tests for both `readFrames` and `readResumableFrames`, reentrancy/mutation/getter/BOM/cleanup hardening tests, 50,000-frame ring-buffer eviction, 100 concurrent multiplexed streams × 1,000 interleaved frames with partial reconnects, and 200,000-frame random-split reconnect stress.
- **Packaging**: `npm pack --dry-run` (15 files, 20.7 kB packed) and `sh test-pack.sh` offline tarball install verified strict NodeNext TypeScript declarations (including `--exactOptionalPropertyTypes --noUncheckedIndexedAccess` on `dist/*.d.ts`) and runtime behavior for root, `/decoder`, `/sequence`, `/replay`, and `/multiplexer`.
- **Measured before-vs-after benchmarks** (explicit `--baseline` `e6bd901` vs current, Linux x86_64, Node v24.23.0):
  - **10,000-frame random splits + 18 reconnects (median of 3)**: 60.85 ms → 59.02 ms (**1.03x**, same API) and 52.03 ms (**1.17x** with `encodeBatch`); mean recovery 1.41 ms → 1.33 ms (0.74 ms batched); sampled peak heap 15.61 MiB → 10.68 MiB.
  - **200,000-frame throughput (16.16 MiB wire)**:
    - `encode()` (standalone owned `Uint8Array`): 375.37 ms (533k f/s) → 341.52 ms (586k f/s) = **1.10x**
    - `encodeBatch()` vs baseline `encode()`: 375.37 ms → 181.64 ms (1.10M f/s) = **2.07x**
    - `ChatNdjsonDecoder` 16 KiB chunks: 123.32 ms (1.62M f/s) → 35.73 ms (5.60M f/s) = **3.45x**
    - `ChatNdjsonDecoder` random ~125 B splits: 154.87 ms (1.29M f/s) → 102.53 ms (1.95M f/s) = **1.51x**
    - `reader()` 16 KiB chunks: 290.38 ms (689k f/s) → 138.94 ms (1.44M f/s) = **2.09x**
    - `reader()` random ~125 B splits: 318.02 ms (629k f/s) → 226.25 ms (884k f/s) = **1.41x**
  - **100 concurrent multiplexed streams × 1,000 frames (100,000 frames)**: 94.42 ms (**1.06M frames/s**), `peakQueuedFrames: 1`, 6.11 MiB decoded.

Unverified: Node 22, other OSes, remote CI, production transports and durable storage. The replay server is a loopback fixture only. No crash-proof exactly-once side effects are promised.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
