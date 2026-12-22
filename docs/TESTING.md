# Verification

Use Node 24 and npm from the repository root. The package targets Node 22+; CI uses Node 24.

```sh
npm ci
npm run build && npm run typecheck && npm test
node example.mjs
node bench.mjs
npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

[Tests](../test.mjs) (31 tests) cover ordered replay, protocol error types and unchanged state, partial UTF-8, shared decoder recovery and batch fallback, pending byte budgets, `encode` edge cases, `encodeBatch` byte parity, `checkNextSequence`, early iteration exit, crash before ack, abort while waiting for bytes or reconnect backoff, `maxQueuedFrames` and `maxQueuedBytes` backpressure, payload-free `stats()` telemetry, `readResumableFrames` reconnect recovery (unit and live loopback HTTP), `createReplayBuffer` exact cursor recovery and 50,000-frame ring-buffer eviction, `createStreamMultiplexer` isolation and 100-stream × 1,000-frame partial-reconnect stress, and a 200,000-frame random-split reconnect stress test.

[Benchmarks](../bench.mjs) measure the 10,000-frame seeded random-split reconnect workload, 200,000-frame high-throughput encode/decode/reader throughput (random splits and 16 KiB chunks), and 100 concurrent multiplexed streams (100,000 frames). Pass `--baseline <path-to-dist/index.js>` (or `BENCH_BASELINE`) for apples-to-apples before-vs-after comparison. Timing and memory are observations, not hard CI thresholds.

[Archive verification](../test-pack.sh) builds the real tarball, installs it offline in a new temporary directory and runs the example by package name. It uses the checkout's TypeScript compiler for strict NodeNext resolution of the installed root, `/decoder`, `/sequence`, `/replay`, and `/multiplexer` declarations, then exercises all exports at runtime. CI also checks tracked `dist` for drift.
