# Changelog

There are no tags and no npm releases. A version is a commit on `main`.

## Unreleased

All 0.1.0 and 0.2.1 defaults, wire lines, stored cursors and `applySequence` behavior remain unchanged. Every addition is opt-in.

### Added

- [A chat reply profile](examples/reply-profile/README.md) with a small reader and recorded replies. Each reply has an expected result for testing readers in any language.
- **`/durable`: `consumeTwoPhase` and `settlePending`.** Optional `validate -> apply -> ack()` consumer for effects outside a shared atomic store. Separates transport retries (handled by the reader or session) from `rejected`, `unknown` and `stale` outcomes, returns a plain-JSON `PendingEvent` for reconciliation before reopening the same run, passes deep-cloned nested cursors to `apply`, and exports `Acceptance`, `PendingEvent`, `TwoPhaseResult`, `TwoPhaseSource` and `TwoPhaseOptions`. [Two-phase consumption](docs/RECOVERY.md#two-phase-consumption-without-a-database)
- **`/durable`: `consumeDisplayed`.** Shows each event, then saves its position, then calls `ack()`, for the deliveries of the readers and for any stream of `{ sequence, cursor? }` events. A failed `display` or `save` stops it at the last saved position and is never tried again. With `retry`, a source of your own opens again after a broken connection. Exports `DisplayEvent`, `DisplayEvents`, `DisplaySource`, `DisplayOptions` and `DisplayResult`. Delivery is at least once. [Show, then save](docs/RECOVERY.md#show-then-save)
- **`/sequence` and readers: `createReplayCheck`, `replay` and `onReplayMismatch`.** Optional bounded replay consistency check for `readFrames` and `readResumableFrames`, keyed by a synchronous host `eventId` (1 to 1,024 UTF-16 code units, default `maxEntries` 1,024). Distinguishes `"new"`, `"duplicate"`, `"conflict"` and `"evicted"`, adds `ChatProtocolError` codes `REPLAY_CONFLICT` and `REPLAY_UNVERIFIED` (thrown before `shouldReconnect` in strict mode), and exports `ReplayCheck`, `ReplayCheckOptions`, `ReplayCheckStats`, `ReplayOutcome` and `ReplayMismatch`. [Bounded replay consistency](docs/RECOVERY.md#bounded-replay-consistency)
- **`/adapters`: opt-in `errorDetails` on `fetchFrames` and `HttpErrorDetails`.** Off by default (bodies cancelled unread with exact 0.2.1 behavior). When enabled, keeps up to 16 KiB within 1 s of refused HTTP responses, enforces header-over-body precedence for status, `Retry-After` and HTML refusal, extracts RFC 9457 `problem+json`, nested or flat JSON error fields and safe plain text into `error.http`, refuses HTML and stream payloads, and exports `HttpErrorDetails` from `/decoder`, `/sequence`, `/adapters` and the root. [Error response bodies](docs/TRANSPORTS.md#error-response-bodies-errordetails)
- **`FrameReader.committed()`.** Returns a copy of the starting cursor, last acknowledgement or latest snapshot cursor. Optional on `FrameReader<T>` (`committed?: () => Cursor`) so existing hand-written fakes keep compiling; always set on `readFrames` and `readResumableFrames`.
- **`/durable`: `openDurableLog`.** A log that continues the same run after a restart. You give `initial`, `apply` and a store. It stores each event before a sender can see it, saves the state from time to time, and after a restart applies only the lines after the saved state: at most `snapshotEveryFrames` (4,096 by default), unless one event has more parts than the limit. `checkpoint()` is the snapshot for a client that was away for too long. A store is a `CheckpointStore` with three more functions. [The example](examples/file-durable-recovery.mjs) has one on plain files, with Node.js built-ins only. Exports `DurableLog`, `DurableLogOptions`, `DurableLogStats` and `DurableLogStore`. [Recover by itself](docs/SERVER.md#recover-by-itself-opendurablelog)

### Fixed

- `consumeDisplayed` rejects checkpoints beyond the delivered sequence and checks copied multipart frames using their part count.
- HTTP previews skip empty chunks when checking for truncation. Structured error labels retain their original markup checks independently of message filtering.
- `consumeDisplayed` checks both sequence and log cursor at reader startup and rejects backward deliveries and reused explicit log cursors. An explicit `onResync` replaces the saved position even when the epoch is unchanged or absent. Ordinary events now follow the last delivery without repeating it.
- HTTP error details require a letter in messages, refuse a less-than sign unless a space follows it, and embedded JSON lines, stop at 16 KiB for unusable previews and ignore two-digit years and invalid calendar dates in `Retry-After`.
- Recovery rejects checkpoints without a cursor. File cleanup matches only the requested stream’s temporary checkpoints.
- Clarified replay after a crash, restoring displayed rows, undetected changes to valid events and the snapshot limit for multipart events.

- **Unhandled promise rejections from synchronous callbacks.** Rejected promises returned where a synchronous value is expected are drained before failing in `consumeDurable` (`apply`), `reader` (`accept`), `eventId`, `replay.check`, `replay.reset` and `onReplayMismatch`, and drained and ignored in the `onCommit` observer.
- **`session.open` abort signal after stream end arrives.** Keeping the per-stream `signal` listener active until buffered deliveries finish draining ensures aborting while an earlier event is still in flight stops remaining queued events and invalidates pending acknowledgements.

### Changed

- **Browser demo, authorization and `ack()` warnings, and packed README quickstart check.** Added the standalone open-and-view Web Streams page `examples/browser-readable-stream.html` (staged with the site in `examples/` and linked from `README.md`), made `resolve` authorization and `ack()` queue-only warnings explicit in `README.md`, `site/setup.md`, examples and docs, and added a check in `test-pack.sh` that runs the verbatim README quick start against the installed archive in an empty directory.

## 0.2.1

Types and documents only. The compiled JavaScript is the same as in 0.2.0.

- Each entry exports the types that its own signatures use, for example `Cursor` from `/replay`, and `StreamRequest` and `Retry` from `/session`. Before, only the root entry had them.
- The API page says what the fault `stale-cursor` of `createMemoryTransport` does, and how to test an expired window.
- Each CI job has a time limit.

## 0.2.0

Long tasks, many tasks on one connection, and a server side. Code for 0.1.0 runs without a change; the new behavior is a set of options. [How to upgrade and go back](docs/MIGRATION.md)

### Added

- **Recovery for long tasks.** `longRunning()` and `createRetry()`: random and growing delays, up to an hour without a byte, limits for silence and for connecting, and a stream that is complete only after its last event. New options of the readers: `completion`, `retry`, `idleTimeoutMs`, `connectTimeoutMs`, `closeTimeoutMs`, `keepDeliveries`, `onResync`, and `Infinity` for `maxReconnects`. New: `reader.ended()`, `delivery.cursor` and the diagnostic `connected`. [Recovery](docs/RECOVERY.md)
- **`/durable`: `consumeDurable`.** Your state and its cursor are one write, so a crash loses and repeats nothing in that state.
- **`/session`: `createStreamSession`.** Many streams over one connection that repairs itself, one async iterator for each. [Many streams](docs/MULTIPLEXING.md)
- **Isolation in the multiplexer.** `isolate`, `maxQueuedBytes`, `onRequest`, `ready()`, `reconnect()`, `resync()`, `ended()`, and priorities. A stopped reader costs the others nothing and loses nothing.
- **Logs that survive a restart.** `createReplayBuffer` takes `epoch`, `after`, `maxFrameBytes` and `maxValueBytes`, and has `end()`, `page()`, `truncate()`, `restore()` and `subscribe()`. [Server](docs/SERVER.md)
- **`/sender`: `createFairSender`, `parseStreamRequest`.** One sender for each connection, with priorities, fair turns, windows, heartbeats and notices. It holds no payload.
- **Large values in parts.** A log cuts them, every reader joins them, and a chat event waits for at most a few pages.
- **`/adapters`: `fetchFrames`, `fromReadableStream`, `fromMessages`, `fromSse`, `toSse`, `fromFrames`.** `fetchFrames` checks the HTTP status. [Transports](docs/TRANSPORTS.md)
- **`/events`: `parseEvent`, `isKnownEvent`** and 12 event types. [Events](docs/EVENTS.md)
- Error class `StreamInterruptedError` with the codes `STREAM_INCOMPLETE`, `IDLE_TIMEOUT`, `CONNECT_TIMEOUT` and `HTTP_STATUS`. New codes of `ChatProtocolError`: `STREAM_ENDED`, `INVALID_CHUNK`, `REQUEST_REJECTED`. `ReplayWindowExpiredError` has `reason` and `epoch`.
- `ChatNdjsonDecoder.detach()`. `createMemoryTransport` has the option `epoch` and the faults `silence` and `close`.
- `bench-isolation.mjs`, two examples, and the commands `test:smoke`, `test:regression`, `test:integration`, `test:compatibility`, `test:performance`, `test:stress` and `test:soak`.

### Changed

- The multiplexer needs about 0.68 of the CPU time for text and 0.80 to 0.85 for objects, and `readFrames` about 0.64, on a development machine. [All numbers, and what became slower](docs/PERFORMANCE.md)
- An idle stream in the multiplexer no longer keeps 64 KB alive, and a kept string no longer holds its whole chunk.
- A bundle with the same functions is about twice as large.
- `ChatNdjsonDecoder` alone takes twice the time for lines of 5,000 characters and more.
- Types: `MultiplexedDelivery`, `MultiplexerStats` and `StreamSlotStats` have new required fields. Only code that builds them by hand notices. [Types](docs/MIGRATION.md#types)
- `lastRecoveryMs` covers a whole outage, not only its last attempt.
- The message of every `INVALID_OPTIONS` names the option.
- CI runs on Node.js 22, 24 and 26, on Linux and macOS, with the examples and the installed package.

### Fixed

- A source that never closes blocked the reconnect for ever. Now the reader waits 500 ms.
- One bad byte in a large chunk made the decoder read the chunk again for each line.
- A chunk that is text or an `ArrayBuffer` was treated as a network error and tried four times. Now it is `INVALID_CHUNK`.
- After an error of the multiplexer, unread bytes stayed in the caller's buffer. A caller that reused its buffer changed them.
- The sample for `connect` returned the body of a failed response, so an empty 503 looked like a finished stream.
- `stress.mjs` and the benchmarks reported the peak memory on macOS 1,024 times too small.

### Known in 0.1.0, and gone only with the new options

The old defaults did not change, so these remain without `epoch`, `end`, `longRunning()` and `isolate`: a restarted server continues an old stream with new events, a connection that closes early looks like the end, three breaks use up the retries for the life of a stream, all clients reconnect in the same instant, and one full stream stops the others or loses events.

## 0.1.0

The first version: a strict NDJSON decoder, order and gap checks, `reader`, `readFrames`, `readResumableFrames` with `ack()`, a bounded replay buffer, a multiplexer with separate cancels, and a memory transport for tests.
