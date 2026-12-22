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

## P4 · Fault transport, opt-in backpressure, isolated cancel & wire/replay fast paths — implemented

- **Deterministic fault transport** ([src/transport.ts](../src/transport.ts), `./transport` export): `createMemoryTransport` reproduces arbitrary UTF-8 cuts, blank lines, duplicates, out-of-order/dropped/stale-cursor/oversized/corrupt faults, mid-frame disconnects, and replay window expiry with isolated simulated `networkWaitMs`.
- **Error classification & resync contract** ([src/sequence.ts](../src/sequence.ts), [src/replay.ts](../src/replay.ts)): stable `ChatErrorCode` codes, `ReplayWindowExpiredError`, `replayOrThrow()`, and `classifyStreamError` / `isRecoverableStreamError` / `isResyncRequiredError` cleanly separate recoverable interruptions, resync-required eviction, fatal protocol errors, and aborts.
- **Flat resumable reader, wait-mode backpressure & payload-free diagnostics** ([src/index.ts](../src/index.ts)): single flat generator across `readFrames`/`readResumableFrames`, hoisted single abort listener, opt-in `backpressure: "wait"`, `highWaterMarkFrames`/`highWaterMarkBytes`, `maxPendingBytes`, and payload-free `onDiagnostic` + recovery timing metrics.
- **Independent per-stream multiplexer cancellation** ([src/multiplexer.ts](../src/multiplexer.ts)): `register(cursor, { signal })`, `cancel(stream)`, `isCancelled(stream)`, bounded FIFO tombstones (`maxCancelledStreams`) dropping late frames without disturbing sibling streams, and undelivered-frame `ack()` protection.
- **Direct UTF-8 wire & replay fast paths** ([src/wire.ts](../src/wire.ts), [src/decoder.ts](../src/decoder.ts), [src/replay.ts](../src/replay.ts)): direct UTF-8 encoding, `ArrayBuffer.prototype.transfer()` batch sizing, zero-allocation SIMD canonical decode check, primitive `append` fast path, and chunked `replayAfter` decoding.
- **Platform-decoupled examples, stress & alternating parity suite**: Web Standards [browser example](../examples/browser-readable-stream.mjs), atomic-disk [Node example](../examples/node-async-consumer.mjs), 100k-frame / 100-stream / 1,000-interruption / 100 ms slow-consumer [stress.mjs](../stress.mjs) with raw-byte minimal reproducer, and ABBA isolated-process [bench-compare.mjs](../bench-compare.mjs).

## Explicit non-goals & operational boundaries

- **No cross-process exactly-once**: Delivery across crashes or multiple processes is at-least-once; hosts own durable storage and `(stream, sequence)` idempotency or atomic DB transactions.
- **Finite dedup & retention windows**: Sequence deduplication ignores `sequence <= lastSequence` without storing historical payloads; replay history is bounded by `maxFrames`/`maxBytes` (older cursors explicitly require snapshot resync); cancelled-stream tombstones are bounded FIFO.
- **Zero wire/cursor breaking changes**: All extensions are opt-in and backwards-compatible; rolling back requires only removing optional flags.
- [Results](HANDOFF.md) measure synthetic local work, not production network latency or long-running memory use.
