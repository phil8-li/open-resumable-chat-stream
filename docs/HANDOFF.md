# Open Resumable Chat Stream handoff

Read [requirements](REQUIREMENTS.md), [architecture](ARCHITECTURE.md) and the [roadmap](ROADMAP.md). Start with [sequence](../src/sequence.ts), [decoder](../src/decoder.ts), [wire](../src/wire.ts), [replay](../src/replay.ts), [multiplexer](../src/multiplexer.ts) and [index](../src/index.ts). Apply transitions atomically until delivery/acknowledgement succeeds. Checkpoint per authorized stream; after a disconnect replay the last committed frame and continue with the next one. Use idempotent host handling for crashes before persistence.

## Verification record

Linux x86_64, Node v24.23.0, TypeScript 5.9.3, zero runtime dependencies. With dependencies already installed:

```sh
npm run build && npm run typecheck && npm test && node example.mjs && node bench.mjs && npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

- **Tests**: 31/31 passing (up from 18 in Round 1), including live loopback HTTP tests for both `readFrames` and `readResumableFrames`, 50,000-frame ring-buffer eviction, 100 concurrent multiplexed streams × 1,000 interleaved frames with partial reconnects, and 200,000-frame random-split reconnect stress.
- **Packaging**: `npm pack --dry-run` (15 files, 18.6 kB packed) and `sh test-pack.sh` offline tarball install verified strict NodeNext TypeScript declarations and runtime behavior for root, `/decoder`, `/sequence`, `/replay`, and `/multiplexer`.
- **Measured before-vs-after benchmarks** (baseline `e6bd901` vs current, Linux x86_64, Node v24.23.0):
  - **10,000-frame random splits + 18 reconnects (median of 3)**: 57.46 ms → 43.54 ms (**1.32x**, same API) and 42.19 ms (**1.36x** with `encodeBatch`); mean recovery 1.35 ms → 0.76 ms (0.67 ms batched); sampled peak heap 10.88 MiB → 10.38 MiB.
  - **200,000-frame throughput (16.16 MiB wire)**:
    - `encode()`: 575.25 ms (348k f/s) → 289.26 ms (691k f/s) = **1.99x**
    - `encodeBatch()` vs baseline `encode()`: 575.25 ms → 187.48 ms (1.07M f/s) = **3.07x**
    - `ChatNdjsonDecoder` 16 KiB chunks: 111.50 ms (1.79M f/s) → 35.77 ms (5.59M f/s) = **3.12x**
    - `ChatNdjsonDecoder` random ~125 B splits: 151.91 ms (1.32M f/s) → 112.33 ms (1.78M f/s) = **1.35x**
    - `reader()` 16 KiB chunks: 276.45 ms (723k f/s) → 136.06 ms (1.47M f/s) = **2.03x**
    - `reader()` random ~125 B splits: 324.78 ms (616k f/s) → 227.58 ms (879k f/s) = **1.43x**
  - **100 concurrent multiplexed streams × 1,000 frames (100,000 frames)**: 79.55 ms (**1.26M frames/s**), `peakQueuedFrames: 1`, 6.11 MiB decoded.

Unverified: Node 22, other OSes, remote CI, production transports and durable storage. The replay server is a loopback fixture only. No crash-proof exactly-once side effects are promised.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
