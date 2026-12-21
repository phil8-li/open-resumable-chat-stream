# Open Resumable Chat Stream handoff

Read [requirements](REQUIREMENTS.md), [architecture](ARCHITECTURE.md) and the [roadmap](ROADMAP.md). Start with [sequence](../src/sequence.ts), [decoder](../src/decoder.ts) and [reader](../src/index.ts). Apply transitions to a copy until delivery succeeds. Checkpoint per authorized stream; after a disconnect replay the last committed frame and continue with the next one. Use idempotent host handling for crashes before persistence.

## Verification record

Implementation `f4709c6e3152156a6b7c129014435b204108b2c0` (base `2ab1e77`), Linux x86_64, Node v24.23.0, TypeScript 5.9.3. With dependencies already installed:

```sh
npm run typecheck && npm test && node example.mjs && node bench.mjs && npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

The implementation passed 16 tests (baseline 4); the review follow-up passed 18 tests, adding cursor parity across reconnects and producer cleanup failure coverage. The suite includes the loopback disconnect test. The example, dry run, offline installation, public imports and strict declaration checks passed. See [testing](TESTING.md) for fresh setup.

Seed `0x51eed`: 10,000 exact ordered deliveries, 18 synthetic reconnects, 110.47 ms elapsed, 1.36 ms mean / 2.61 ms maximum from catching a disconnect to first new acknowledgement (includes regenerating replay data). Process peak RSS 69.14 MiB; sampled peak heap used 7.43 MiB, sampled every 100 deliveries. No network, storage or backoff time in this benchmark.

Unverified: Node 22, other OSes, remote CI, production transports and durable storage. The server is a loopback fixture only. No crash-proof exactly-once side effects are promised.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
