# Roadmap

## P0 · Ordered replay — implemented

[Sequence validation](../src/sequence.ts), [strict decoding](../src/decoder.ts), [wire encoding](../src/wire.ts) and [readers](../src/index.ts) share protocol errors. [Tests](../test.mjs) cover the exact `(1,10), (2,14), (2,14), (3,21)` log, atomic failures, missing cursors, both mixed modes, early iteration exit and corrupt input. Replay suppresses old sequence numbers; it does not compare historical payloads.

## P1 · Interaction and failure — implemented

[readFrames](../src/index.ts) offers ordered acknowledgements, bounded outstanding delivery (`maxQueuedFrames` and `maxQueuedBytes`), payload-free `stats()` telemetry, and abort. [readResumableFrames](../src/index.ts) adds host-pluggable automatic reconnects from the last acknowledged cursor with configurable `maxReconnects`, `shouldReconnect`, abortable `backoffMs`, and fail-closed defaults on protocol/parser errors. Durable storage, idempotent effects, authorization and transport cancellation remain host responsibilities.

## P2 · Reproducible recovery — implemented locally

[Replay server](../examples/replay-server.mjs), [seeded harness](../bench.mjs) and [HTTP and 10,000-frame tests](../test.mjs) exercise deterministic failures.

## P3 · 10x throughput, replay log & multiplexing — implemented

- Zero-copy offset-cursor [ChatNdjsonDecoder](../src/decoder.ts) with hoisted `TextDecoder`, batch multi-line UTF-8 decoding, pending byte-budget enforcement, and non-generator `pushEach` / `finishEach` / `nextLine` hot paths.
- Zero-reparse `encode()` and `encodeBatch()` in [wire.ts](../src/wire.ts), plus zero-allocation `checkNextSequence` transitions in [sequence.ts](../src/sequence.ts).
- Bounded O(1) circular ring-buffer replay log ([createReplayBuffer](../src/replay.ts), `./replay` export) tested across 50,000 frames of continuous eviction.
- O(1) N-stream demultiplexer ([createStreamMultiplexer](../src/multiplexer.ts), `./multiplexer` export) stress-tested across 100 concurrent streams × 1,000 interleaved frames with partial reconnects, alongside a 200,000-frame random-split reconnect stress test.
- [Results](HANDOFF.md) measure synthetic local work, not production network latency or long-running memory use.
