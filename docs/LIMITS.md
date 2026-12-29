# Limits and failure modes

Every buffer has a limit, and every limit has an answer. Nothing is dropped without an error, a counter or a notice.

- [Limits](#limits)
- [Errors](#errors) and what to do
- [Known limitations](#known-limitations)

## Limits

| What | Option | Default | At the limit |
| --- | --- | --- | --- |
| **Reader** | | | |
| One line, or one value in parts | `maxBytes` | 8 MiB | `FRAME_BYTE_LIMIT` |
| Events without `ack()` | `maxQueuedFrames` | 1 | `QUEUE_FRAME_LIMIT`, or waits with `backpressure: "wait"` |
| Their bytes | `maxQueuedBytes` | off | `QUEUE_BYTE_LIMIT`, or waits. An event that can never fit always fails. |
| Reconnects without `retry` | `maxReconnects` | 3 for the life of the stream | throws the last error |
| Outage with `createRetry()` | `giveUpAfterMs` | 60 minutes without one byte | throws the last error |
| Silence, connect, close | `idleTimeoutMs`, `connectTimeoutMs`, `closeTimeoutMs` | off, off, 500 ms; `longRunning()` sets 45 s and 15 s | reconnects |
| Event IDs in `createReplayCheck` | `maxEntries` | 1,024 | Evicts the oldest position and advances `evictedThrough`; repeats outside the window return `"evicted"` (unverified) |
| Length of an `eventId` | none | 1 to 1,024 UTF-16 code units | `INVALID_CALLBACK` outside this range (or when not a string) |
| Events that `consumeDurable` applied and did not save | 2 x `saveEveryFrames` | 128 | the reader waits for the save |
| Events that `consumeDisplayed` showed and did not save | none | 1 | the next event waits for `save` |
| **Session and multiplexer** | | | with `isolate`, which a session always uses |
| Events without `ack()`, each stream | `maxQueuedFramesPerStream` | 64 | the stream parks |
| Their bytes, each stream | `maxQueuedBytesPerStream` | off | the stream parks |
| Bytes of all streams, with unfinished values | `maxQueuedBytes` | 32 MiB with `isolate`, else off | the stream parks. A value that can never fit fails its stream with `QUEUE_BYTE_LIMIT`. |
| One line | `maxBytes` | 8 MiB | `FRAME_BYTE_LIMIT`, the connection stops |
| One value in parts | `maxBytes` | 8 MiB | `FRAME_BYTE_LIMIT`, the stream fails |
| Live streams | `maxStreams` | 1,024 | `STREAM_LIMIT` |
| Names of cancelled streams, and as many of ended ones | `maxCancelledStreams` | 4 x `maxStreams`, at least 4,096 | forgets the oldest name |
| Silence, connect or one `send`, close | the options of the session | 45 s, 15 s, 500 ms | reconnects |
| **Log** | | | |
| Lines | `maxFrames` | 1,024 | drops the oldest value. A value with more parts than this throws `FRAME_BYTE_LIMIT`. |
| Bytes | `maxBytes` | off | the same |
| Bytes of one line | `maxFrameBytes` | off, at least 1,024 | cuts the value into parts |
| Bytes of one value, with all its parts | `maxValueBytes` | 8 MiB with `epoch`, else off | `append` and `end` throw `FRAME_BYTE_LIMIT` |
| **Sender** | | | |
| Streams of one connection | `maxStreams` | 1,024 | refuses the stream |
| One page | `pageBytes` | 32 KiB | the next page. A longer line goes out whole. |
| Heartbeat | `heartbeatMs` | 15 s, at most 2^31 - 1, 0 is off | sends an empty line |
| Stream name in a request | | 1,024 characters | `INVALID_FRAME` |
| **Durable log** | | | |
| Lines after the saved state, so what a restart applies | `snapshotEveryFrames` | 4,096 | the store gets no more lines until the save is done. One value in more parts than this still passes. |
| Their bytes | `snapshotEveryBytes` | 64 MiB | the same |
| Bytes that the store does not have yet | `maxPendingBytes` | 32 MiB | `append` rejects with `QUEUE_BYTE_LIMIT` and changes nothing |
| Lines in memory | `maxFrames` | 1,024 | drops the oldest value from memory. A client that needs it gets `checkpoint()`. |
| **Adapters** | | | |
| Messages that wait in `fromMessages` | `maxBufferedBytes` | 8 MiB | closes the port, `STREAM_INCOMPLETE` |
| One SSE event | `maxBytes` | 8 MiB | `FRAME_BYTE_LIMIT` |
| Body of a refused response, with `errorDetails` | `errorDetails` | 16 KiB | cut, `truncated` |
| Time to read a refused response body | `errorDetails` | 1 s | uses only complete JSON |

Every timer waits at most 2^31 - 1 ms (24.8 days), because a longer one fires at once.

## Errors

`classifyStreamError(error, signal).kind` sorts every error into one of four groups:

| `kind` | Error | What the readers do | What you do |
| --- | --- | --- | --- |
| `recoverable` | `StreamInterruptedError`, a failed `fetch`, any other error | reconnect, as the options say | Nothing, until the retry gives up. Then show "offline" and let the user start again from the stored cursor. |
| `resync_required` | `ReplayWindowExpiredError` | call `onResync` or `snapshot`, else throw | Load a snapshot, replace the state, continue from its cursor. |
| `protocol` | other `ChatProtocolError` | throw, never retry | See the code below. Never skip the bad event. |
| `aborted` | your `signal`, `AbortError` | stop | Nothing. |

Errors of your `parse`, `consumeDurable` `apply`, `consumeDisplayed` `display`, `save` and loop body are thrown to you unchanged. Nobody retries them. (In `consumeTwoPhase`, errors from `eventId`, `validate`, `apply` and `ack()` are returned in `result.error` instead of thrown.) The function does not know them, so `classifyStreamError` calls them `recoverable`: test for your own errors first.

### Interruptions

| Code of `StreamInterruptedError` | Meaning | If it repeats |
| --- | --- | --- |
| `STREAM_INCOMPLETE` | The input ended before the stream did, or in the middle of an event | The server does not call `log.end()`, or it answers 204. Or a proxy closes long responses. |
| `IDLE_TIMEOUT` | No byte for `idleTimeoutMs` | The server sends no heartbeat, or a proxy holds it back. |
| `CONNECT_TIMEOUT` | `connect` or one `send` took too long | The server does not send its headers at once. Call `flushHeaders()`. |
| `HTTP_STATUS` | 408, 425, 429, 5xx, or an HTML page | Look at the server. `retryAfterMs` has its `Retry-After` (or a body retry hint with `errorDetails`). With `errorDetails`, `error.http` has safe server details. |

### Codes of `ChatProtocolError`

| Code | Meaning | What you do |
| --- | --- | --- |
| `REPLAY_CONFLICT` | A repeated position carries a different `eventId` (or a different `epoch` when calling `createReplayCheck` directly or reusing it across runs without `reset()`; in a reader, normal epoch changes raise `REPLAY_WINDOW_EXPIRED` first) | Stops the reader before `shouldReconnect` (never retried). A conflict never sets `end`, even if `onReplayMismatch` returns `"continue"`. Check the history, or resync and reset on a new run. |
| `REPLAY_UNVERIFIED` | A repeat cannot be compared: evicted from the window, after a restart with an empty window, or a repeated value in parts | Stops the reader before `shouldReconnect` (never retried). Restarting exactly at the end of a finished stream with an empty window triggers this on the repeated final frame; return `"continue"` from `onReplayMismatch` (for `outcome: "evicted"` and `dropped: true`) to accept that `end` marker, or load a snapshot. Unacknowledged redeliveries (`dropped: false`) always stop even when returning `"continue"`. |
| `REPLAY_WINDOW_EXPIRED` | The history after the cursor is gone. `reason`: `evicted`, `ahead` or `epoch` | Snapshot. If `evicted` is frequent, keep more in the log. |
| `REQUEST_REJECTED` | The server refused: a 4xx, or a `refused` notice | Sign in again, or tell the user (with `errorDetails`, `error.http` has safe server details). A retry does not help. |
| `SEQUENCE_GAP` | An event is missing (`IncompleteChatStreamError`) | The sender skipped one. Load a snapshot, and repair the sender. |
| `STREAM_ENDED` | An event after the last one | Append nothing after `end()`. A new run needs a new `epoch`. |
| `WRONG_STREAM` | A line or a cursor of another stream | Repair the route on the server. Use a session for a shared connection. |
| `INVALID_CURSOR` | A damaged cursor, one of another stream, or a log position that does not grow | Check what you store. In a log, leave the argument `cursor` out. |
| `INVALID_FRAME` | A line without the right fields, parts out of order, or a bad request of a client | An older reader and a server with parts? See [MIGRATION.md](MIGRATION.md). |
| `INVALID_JSON`, `INVALID_UTF8` | The bytes are not what a sender wrote | Look for a proxy or a log message in the response. |
| `FRAME_BYTE_LIMIT` | One line or value is larger than `maxBytes` or the log | Send a reference to the file, or raise the limit on both sides. |
| `QUEUE_FRAME_LIMIT`, `QUEUE_BYTE_LIMIT` | You hold more events than allowed, or one value never fits. In `openDurableLog`: too many bytes wait for the store | Call `ack()`, use `backpressure: "wait"` or `isolate`, or raise the limit. Await `append`. |
| `INVALID_ACK` | Out of order, or the connection or stream of this event is over | Acknowledge in order. Use `keepDeliveries` to acknowledge across a reconnect. |
| `INVALID_CHUNK` | The source gives text or another type | Use an [adapter](TRANSPORTS.md). |
| `INVALID_OPTIONS` | A wrong option, or `connect` returned no source | Repair the call. The message names the option. |
| `INVALID_CALLBACK` | `accept` returned a value, durable `apply` or `initial`, or `replay.reset`, returned a promise, `eventId` did not return 1 to 1,024 characters, or `replay.check` / two-phase `apply` returned an invalid value | Keep `accept`, durable `apply`, `eventId`, `replay.check` and `replay.reset` synchronous; return a valid value (two-phase `apply` may be async and must resolve to `"accepted"`, `"rejected"` or `"unknown"`). |
| `STREAM_LIMIT` | More live streams than `maxStreams` | Close some, or raise the limit. |
| `UNKNOWN_STREAM` | A name that is not registered | `register()` it, or it ended. |
| `STREAM_CANCELLED` | You cancelled this stream. `kind` is `aborted`. | Nothing. |
| `READER_CLOSED` | The object is closed or failed before | Create a new one. |
| `DECODER_FAILED` | The decoder failed before | Create a new one. |
| `PENDING_CHUNK_LIMIT`, `PENDING_BYTE_LIMIT` | Unread chunks wait already | Read the lines before you push more. |
| `INVALID_SEQUENCE`, `INVALID_SEQUENCE_STATE`, `MIXED_SEQUENCE_MODE` | Only from `/sequence` and `ack(stream, sequence)`: a bad number, a bad state, or events with and without a sequence | Repair the caller. |
| `PROTOCOL_ERROR` | The default code. Here: a call of `push` or `append` from inside itself | Call it later. |
| `PARSE_ERROR` | Only in diagnostics: your `parse` threw | The error itself reaches you. |

## Known limitations

- **A restart is invisible without an `epoch`.** Two runs with the same numbers look like one.
- **Delivery is at least once.** An effect outside the state that you store with the cursor can repeat. [States](ARCHITECTURE.md#states-of-an-event)
- **`replay` works only in `readFrames` and `readResumableFrames`.** `createStreamSession` and `createStreamMultiplexer` do not accept `replay` because they drop repeats earlier.
- **Repeated values in parts are not re-joined.** With `replay`, a repeated multi-part value reports `"evicted"` without calling `parse` or `replay.check`.
- **Keep `maxEntries` at least as large as unacknowledged queued frames.** If an unacknowledged event leaves `createReplayCheck` before a reconnect redelivers it (`dropped: false`), the reader stops with `REPLAY_UNVERIFIED` and `onReplayMismatch` cannot override it.
- **`consumeDisplayed` shows an event again when the process dies before `save` finished.** Write to a place with the id of the event, and do not append. It awaits `display` and `save` also after an abort. [What to do](RECOVERY.md#when-the-same-event-comes-again)
- **`consumeTwoPhase` awaits `apply` even after abort.** It has no `signal` option; enforce a host timeout inside `apply` and return `"unknown"` if the call can hang.
- **The log is in the memory of one process.** Several server processes need one owner for each stream, or shared storage that you write.
- **`openDurableLog` has no lock.** One process owns a stream and its files. Two of them damage what is stored.
- **`openDurableLog` stops at the first failed write or save.** Every later call rejects with that error. It is not known if the event was stored: open the log again and look at `checkpoint().cursor`.
- **A start reads all kept lines at once:** those that the state does not cover, and those of the log in memory. With the defaults and the file store of the example, a run of 1,000,000 events with 1,000 restarts on real files read at most 4,771.
- **One consumer for each stream and store.** Two `consumeDurable` calls with one store overwrite each other.
- **Two refusals in a row stop the reader.** If the server refuses the cursor of a snapshot, `ReplayWindowExpiredError` reaches you also with `onResync` or `snapshot`. This prevents endless snapshots. A second restart is no such case when the connection in between brought an event, or stayed open for 500 ms, also without a byte. If the server restarts faster than that, start the call again.
- **Without an `epoch`, a log takes a value that is too large for a default reader.** Set `maxValueBytes`, or an `epoch`.
- **A stored line can be lost if you send first.** The library cannot see your storage. [The safe order](SERVER.md#continue-the-same-run)
- **A lost `open` or `window`** can leave a stream waiting. If a request fails, start a new connection. A session does.
- **Two `resync()` calls in one round trip,** the second without an `epoch`, can take a line of the oldest run.
- **`JSON.parse` runs in one piece.** A value of several megabytes blocks the thread while it is parsed. Use `attachment` references for files.
- **Timers belong to the process.** A browser slows them in a background tab, and a sleeping device stops them. The idle limit compares wall-clock time, so a dead connection is replaced soon after the device wakes. This is by design and not tested on a device.
- **On macOS, `fsync` does not flush the cache of the drive.** The crash tests kill the process, not the power.
- **`ChatNdjsonDecoder` alone is slower for long lines than in 0.1.0.** [Numbers](PERFORMANCE.md#what-became-slower-or-larger)
- What was not tested at all is in [COMPATIBILITY.md](COMPATIBILITY.md).
