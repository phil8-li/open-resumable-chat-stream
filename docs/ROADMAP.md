# Roadmap

## P0 · Ordered replay — implemented

[Sequence validation](../src/sequence.ts), [strict decoding](../src/decoder.ts) and [readers](../src/index.ts) share protocol errors. [Tests](../test.mjs) cover the exact `(1,10), (2,14), (2,14), (3,21)` log, atomic failures, missing cursors, both mixed modes, early iteration exit and corrupt input. Replay suppresses old sequence numbers; it does not compare historical payloads.

## P1 · Interaction and failure — implemented

[readFrames](../src/index.ts) offers ordered acknowledgements, bounded outstanding delivery and abort. [Crash, backpressure and stalled-pull tests](../test.mjs) verify recovery. Durable storage, idempotent effects, retry policy, authorization and transport cancellation remain host responsibilities.

## P2 · Reproducible recovery — implemented locally

[Replay server](../examples/replay-server.mjs), [seeded harness](../bench.mjs) and [HTTP and 10,000-frame tests](../test.mjs) exercise deterministic failures. [Results](HANDOFF.md) measure synthetic local work, not production network latency or long-running memory use.
