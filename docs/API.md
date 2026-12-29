# API reference

Every public name, by entry point. The root entry `@phil8-li/open-resumable-chat-stream` exports all of them. Each entry also works alone, for example `@phil8-li/open-resumable-chat-stream/replay`, and exports the types that its own signatures use. The package has ES modules and TypeScript declarations, and `sideEffects` is `false`.

Wrong options throw `ChatProtocolError` with the code `INVALID_OPTIONS`. [LIMITS.md](LIMITS.md) lists all limits and error codes with what to do.

- [Shared types](#shared-types)
- [Readers](#readers), [retry](#retry), [`/durable`](#durable)
- [`/session`](#session), [`/multiplexer`](#multiplexer)
- [`/replay`](#replay), [`/sender`](#sender), [encoders](#encoders)
- [`/adapters`](#adapters), [`/events`](#events)
- [`/decoder`](#decoder), [`/sequence`](#sequence), [`/transport`](#transport)

## Shared types

```ts
type StreamEnd = "completed" | "failed" | "cancelled"
type Frame<T> = { stream: string; sequence: number; cursor?: number; epoch?: string; parts?: number; end?: StreamEnd; data: T }
type Cursor = { stream: string; afterSequence: number; cursor?: number; epoch?: string }
type Priority = "interactive" | "normal" | "background"
type StreamRequest =
  | { type: "open"; stream: string; afterSequence: number; cursor?: number; epoch?: string; through?: number; priority?: Priority }
  | { type: "window"; stream: string; through: number }
  | { type: "detach"; stream: string }
  | { type: "cancel"; stream: string }
type StreamNotice = {
  kind: "expired" | "refused"; requested: number; earliest: number; latest: number
  reason?: ReplayExpiryReason; epoch?: string
}
```

A `Cursor` is plain JSON. Store it whole. `sequence` counts the events of one stream from 1. The number `cursor` is optional: it is the position in a log that also holds other things, so it can skip numbers.

## Readers

Root entry only. They read one stream.

```ts
function readFrames<T>(source: AsyncIterable<Uint8Array>, options: ReadFramesOptions<T>): FrameReader<T>
function readResumableFrames<T>(connect: ResumableConnect, options: ResumableFramesOptions<T>): FrameReader<T>
type ResumableConnect = (cursor: Cursor, signal?: AbortSignal) => AsyncIterable<Uint8Array> | Promise<AsyncIterable<Uint8Array>>
```

`readFrames` reads one connection. `readResumableFrames` calls `connect` again after an interruption. Both return an async generator:

| Member | Meaning |
| --- | --- |
| `for await (const { frame, cursor, ack } of reader)` | `frame` is a `Frame<T>`. For joined deliveries, `parts` counts the wire lines and `sequence` identifies the last one. `cursor` is the checkpoint of this event: store it in the same write as its effect. `ack()` moves the position in memory and returns the same checkpoint. |
| `ended()` | `"completed"`, `"failed"` or `"cancelled"` after the last event, else `undefined`. |
| `committed()` | A copy of the starting cursor, last acknowledgement or latest snapshot, whichever came last. Optional on `FrameReader<T>` (`committed?: () => Cursor`) so hand-written fakes keep compiling; `readFrames` and `readResumableFrames` always set it. |
| `stats()` | A `StreamStats` object. |

Acknowledge in the order of delivery. `cursor` is a getter, so `{ ...delivery }` does not copy it.

Options of both (`ReadFramesOptions`):

| Option | Default | Meaning |
| --- | --- | --- |
| `cursor` | required | Where to start. `{ stream, afterSequence: 0 }` is the beginning. |
| `parse` | required | Checks and converts `data`. Synchronous. Its errors are thrown to you and never retried. |
| `replay` | none | A `ReplayCheck<T>` for this stream (`readFrames` and `readResumableFrames` only; not `createStreamSession` or `createStreamMultiplexer`). Single-frame repeats also go through `parse`; repeated values in parts are not re-joined and report `"evicted"`. `onResync` calls `reset()` automatically. |
| `onReplayMismatch` | stop | Receives a `ReplayMismatch`. Without it (or for any return value other than synchronous `"continue"`), the reader throws `REPLAY_CONFLICT` or `REPLAY_UNVERIFIED` before `shouldReconnect`. Returning `"continue"` skips a repeat only when `dropped: true`; an unacknowledged redelivery (`dropped: false`) always stops. A continued `"evicted"` repeat may set `ended()`; a `"conflict"` never does. |
| `signal` | none | Stops everything at once. |
| `maxBytes` | 8 MiB | One line, and one value in parts. |
| `maxQueuedFrames`, `maxQueuedBytes` | 1, off | Events that you may hold without `ack()`. |
| `backpressure` | `"error"` | `"error"`: a pull beyond the limit throws. `"wait"`: the pull waits for an `ack()`. |
| `highWaterMarkFrames`, `highWaterMarkBytes` | off | Report the diagnostic `high_water_mark`. |
| `maxPendingBytes` | off | Unread input of one chunk. |
| `onDiagnostic` | none | Receives `StreamDiagnosticEvent` objects. They hold no payload. |
| `completion`, `idleTimeoutMs`, `closeTimeoutMs` | | [RECOVERY.md](RECOVERY.md#a-long-task-in-one-live-process) |

`readResumableFrames` adds these (`ResumableFramesOptions`):

| Option | Default | Meaning |
| --- | --- | --- |
| `retry`, `connectTimeoutMs`, `keepDeliveries`, `onResync` | | [RECOVERY.md](RECOVERY.md#a-long-task-in-one-live-process) |
| `maxReconnects` | 3 | Reconnects for the whole life of the stream. Not together with `retry`. |
| `backoffMs` | 0 | Milliseconds, or `(attempt, error) => milliseconds`. Not together with `retry`. |
| `shouldReconnect` | non-protocol, non-parser errors | `(error, attempt, cursor) => boolean`. Use `error => error instanceof StreamInterruptedError` for explicit transport interruptions only. Strict replay mismatches stop before this hook runs. |
| `onReconnect` | none | Receives a `ResumableReconnectInfo`, with the original error. |

```ts
function reader<T>(initial: Cursor, parse: (value: unknown) => T, maxBytes?: number, signal?: AbortSignal):
  { cursor(): Cursor; push(bytes: Uint8Array, accept: (frame: Frame<T>) => undefined): void;
    finish(accept: (frame: Frame<T>) => undefined): void; stats(): StreamStats }
```

`reader` is the synchronous form for one connection. The position moves when `accept` returns `undefined`. Call `finish` only after a clean end of the input.

```ts
type ReplayMismatch = {
  outcome: "conflict" | "evicted"
  /** False on redelivery of an unacknowledged event. A mismatch there always stops the reader. */
  dropped: boolean
  stream: string
  sequence: number
  epoch?: string
}
```

Types: `FrameReader<T>` is what the readers return. `FrameStream<T>` and `FrameDelivery<T>` are the types of 0.1.0, where `cursor` is optional and `ended()` is absent. `BackpressureStrategy` is `"error" | "wait"`.

`StreamStats` has `framesDelivered`, `duplicatesSuppressed`, `bytesDecoded`, `bufferedBytes`, `queuedFrames`, `queuedBytes`, `peakQueuedFrames`, `peakQueuedBytes`, `reconnects`, `backpressureWaits`, `backpressureWaitMs`, `recoverableErrors`, `protocolErrors`, `resyncRequired`, `lastRecoveryMs`, `maxRecoveryMs` and `totalRecoveryMs`. One outage with several attempts is one recovery time.

`StreamDiagnosticEvent` has a `type`: `backpressure_enter`, `backpressure_exit`, `high_water_mark`, `recoverable_error`, `cancelled`, `reconnect_scheduled`, `connected`, `reconnect_succeeded`, `resync_required` or `protocol_error`. The last two have a `code`. `connected` comes with the first bytes of a connection, only with `retry` and in a session; `reconnect_succeeded` with the first new event after a break. [What to show](RECOVERY.md#show-the-state-of-the-connection) The code `PARSE_ERROR` occurs only there.

## Retry

Root entry only.

```ts
function createRetry(options?: RetryOptions): Retry
function longRunning(options?: RetryOptions): { completion: "end"; retry: Retry; idleTimeoutMs: number; connectTimeoutMs: number; keepDeliveries: boolean }
type Retry = {
  next(error: unknown): number | undefined
  progress(newFrame: boolean): void
  wait?(delayMs: number, signal?: AbortSignal): Promise<void>
}
```

`next` returns the delay in milliseconds, or `undefined` to give up. Another result stops with `INVALID_OPTIONS`, and an error from `next` or `progress` reaches you without a retry. Create one object for each stream or session, because it keeps state. [How the delays grow](RECOVERY.md#retry)

| `RetryOptions` | Default | Meaning |
| --- | --- | --- |
| `firstDelayMs` | 20 | Longest wait before the first attempt. |
| `baseDelayMs` | 500 | Longest wait before the second. It doubles after that. |
| `maxDelayMs` | 30,000 | Longest wait before any attempt. |
| `giveUpAfterMs` | 3,600,000 | Time awake without one byte. 0 never retries, `Infinity` never gives up. |
| `now`, `random`, `wait` | `Date.now`, `Math.random`, a timer | Replace them in tests, or to wake early. |

## `/durable`

```ts
function consumeDurable<T, S>(options: DurableOptions<T, S>): Promise<Checkpoint<S>>
type Checkpoint<S> = { state: S; cursor: Cursor; end?: StreamEnd }
type CheckpointStore<S> = {
  load(stream: string): Promise<Checkpoint<S> | undefined>
  save(stream: string, checkpoint: Checkpoint<S>): Promise<void>
}
```

Follows one stream to its end and keeps your state and its cursor in one write. [Rules, crashes and stores](RECOVERY.md#survive-a-crash-consumedurable)

| `DurableOptions` | Default | Meaning |
| --- | --- | --- |
| `stream`, `connect`, `parse`, `store` | required | The name, the two functions of `readResumableFrames`, and your storage. |
| `initial` | required | `() => state` before the first event. |
| `apply` | required | `(state, frame) => next state`. Synchronous. Does not change the old state. |
| `snapshot` | none | `(error, signal) => Promise<{ state, cursor }>` when the server lost the history. Without it, that error is thrown. |
| `saveEveryFrames`, `saveEveryMs` | 64, 1,000 | When to save. |
| `onState` | none | `(checkpoint, "applied" \| "committed")`. |

The other options of `readResumableFrames` work too, except `cursor`, `keepDeliveries`, `onResync`, `backpressure` and `maxQueuedFrames`, which it sets itself.

### Show, then save

```ts
function consumeDisplayed<E extends DisplayEvent | FrameDelivery<unknown>>(
  source: DisplaySource<E>,
  options: DisplayOptions<E extends FrameDelivery<infer T> ? Frame<T> : E>,
): Promise<DisplayResult>
type DisplayEvent = { sequence: number; cursor?: number }
type DisplayEvents<E> = AsyncIterable<E> | Iterable<E>
type DisplaySource<E> =
  | DisplayEvents<E>
  | ((cursor: Cursor, signal?: AbortSignal) => DisplayEvents<E> | Promise<DisplayEvents<E>>)
type DisplayResult = { cursor: Cursor; end?: StreamEnd }
```

For each event: `display`, then `save`, then `ack()` if there is one. The position moves only after `display` succeeded. An error of `display`, `save` or `ack()` is thrown unchanged and never tried again. Call it again with the saved cursor to continue. If the process stops between `display` and `save`, the event comes again: delivery is at least once. [Guide, and what to do about a repeat](RECOVERY.md#show-then-save)

| `DisplayOptions` | Default | Meaning |
| --- | --- | --- |
| `display` | required | `(event, cursor) => unknown`. A promise is awaited. `cursor` is the position after this event. |
| `save` | required | `(cursor, event) => unknown`. Stores the position. A promise is awaited. If you store nothing, write `save: () => {}`. |
| `cursor` | required, except for a reader | The last saved position. An open reader knows its own, so you can leave this out. If you pass it and the reader starts somewhere else, `INVALID_CURSOR` is thrown. |
| `retry` | none | A [`Retry`](#retry). Opens a function source again after an error that `classifyStreamError` calls recoverable. Any other source with it throws `INVALID_OPTIONS`. |
| `signal` | none | Goes to a function source, and is checked before each event. It does not interrupt `display`, `save` or a source that ignores it. |

There are two kinds of events, and each one is recognized by its shape:

- **A delivery** has `frame` and `ack`: from `readFrames`, `readResumableFrames`, a session stream or a multiplexer. `display` gets the `Frame`. The position is the `cursor` of the delivery. One at or before the current position, or of another run, throws `INVALID_CURSOR`.
- **An ordinary event** has `sequence`, and `cursor` if you have a log position. `display` gets your object unchanged. Repeats are skipped. `SEQUENCE_GAP`, `INVALID_SEQUENCE` and `INVALID_CURSOR` stop it. The fields `stream`, `epoch` and `end` count when they have the types of a `Frame`.

`end` in the result comes from the last event or from the source. Without it, the source ended and did not say how.

### Effects outside the checkpoint

```ts
function consumeTwoPhase<T>(source: TwoPhaseSource<T>, options: TwoPhaseOptions<T>): Promise<TwoPhaseResult>
function settlePending(pending: PendingEvent, outcome: "applied" | "not_applied"): Cursor
type Acceptance = "accepted" | "rejected" | "unknown"
type PendingEvent = {
  stream: string
  epoch?: string
  sequence: number
  eventId?: string
  cursor: Cursor
  committed: Cursor
}
type TwoPhaseResult =
  | { status: "finished"; committed: Cursor; end?: StreamEnd }
  | { status: "rejected" | "unknown" | "stale"; pending: PendingEvent; error?: unknown }
type TwoPhaseSource<T> = AsyncIterable<Required<FrameDelivery<T>>> & {
  readonly committed?: () => Cursor
  readonly ended?: StreamEnd | undefined | (() => StreamEnd | undefined)
}
type TwoPhaseOptions<T> = {
  cursor?: Cursor
  validate?: (frame: Frame<T>) => boolean | Promise<boolean>
  apply: (frame: Frame<T>, pending: PendingEvent) => Acceptance | Promise<Acceptance>
  eventId?: (frame: Frame<T>) => string
  onCommit?: (cursor: Cursor) => void
}
```

`TwoPhaseSource<T>` is a reader, a session stream, or any async iterable of deliveries with `frame`, `cursor` and `ack`. When `source.committed` is present (both readers set it), `consumeTwoPhase` reads it before each event (following snapshots) and ignores `options.cursor`; every other source must pass `cursor`. Passing explicit `null` for `validate`, `eventId` or `onCommit` throws `INVALID_OPTIONS`. A frame of another stream throws `WRONG_STREAM`; a frame at or before the current cursor's `afterSequence` or in another `epoch` throws `INVALID_CURSOR` before `apply` (a starting cursor that is too low cannot be detected).

For each event:

1. Optional `eventId(frame)` returns a stable string of 1 to 1,024 UTF-16 code units synchronously. Optional `validate(frame)` must return or resolve to `true`. Any failure here (including `INVALID_CALLBACK` from `eventId`) gives `status: "rejected"` without calling `apply`.
2. `apply(frame, pending)` receives a deep copy of `pending` (including both nested `cursor` and `committed` cursors) and returns an `Acceptance` or a promise of one. A throw, rejection or invalid answer (`INVALID_CALLBACK`) maps to `status: "unknown"`, even if the effect might not have started. `consumeTwoPhase` awaits `apply` even after abort; enforce a host timeout inside `apply` and return `"unknown"` if the call can hang. In strict TypeScript, annotate async `apply` handlers with `: Promise<Acceptance>` (or return `"accepted" as const`) to avoid widening to `Promise<string>`.
3. Only `"accepted"` calls `ack()`, then optional `onCommit(cursor)` observes a copy of the acknowledged cursor (observer errors and returned promise rejections are ignored). A failed `ack()` gives `status: "stale"`.

Stream errors are thrown; an error while closing the source after a stop does not hide the `rejected`, `unknown` or `stale` result. When the source finishes, `end` comes from the last frame or `source.ended` (even when no new event arrived). `PendingEvent` is plain JSON. Reconcile the effect **before reopening the same run**. `settlePending` returns a fresh copy of `pending.cursor` for `"applied"` or `pending.committed` for `"not_applied"`; it does not write to storage or check whether a new run has started. [Guide and failure table](RECOVERY.md#two-phase-consumption-without-a-database)

### A log that survives a restart

```ts
function openDurableLog<T, S>(options: DurableLogOptions<T, S>): Promise<DurableLog<T, S>>
type DurableLogStore<S> = CheckpointStore<S> & {
  readLines(stream: string): Promise<Uint8Array>
  appendLines(stream: string, lines: Uint8Array, through: number): Promise<void>
  forgetLines(stream: string, through: number): Promise<void>
}
```

The server side of `consumeDurable`: it stores each event, saves your state, and continues the same run after a restart. [Guide](SERVER.md#recover-by-itself-opendurablelog)

| `DurableLogOptions` | Default | Meaning |
| --- | --- | --- |
| `stream`, `store` | required | The name, and your storage. |
| `initial` | required | `() => state` before the first event. |
| `apply` | required | `(state, frame) => next state`. Synchronous. Changes neither the old state nor the event. Runs again for some events after a restart. |
| `snapshotEveryFrames` | 4,096 | A save starts at half this limit. A restart can exceed it when one event has more parts than the limit. |
| `snapshotEveryBytes` | 64 MiB | The same for the bytes of these lines. |
| `maxPendingBytes` | 32 MiB | Bytes given to `append` that the store does not have yet. |
| `epoch` | a random UUID | The name of a new run. A stored run keeps its own. |
| `maxFrames`, `maxBytes`, `maxFrameBytes`, `maxValueBytes` | as `/replay` | The log in memory. |

| `DurableLog` | Meaning |
| --- | --- |
| `append(data, cursor?)`, `end(data, end?, cursor?)` | Resolve with the `Cursor` of the event when the store has it. Then the senders see it. Await them, or handle their errors. |
| `log` | A `SenderLog` for `resolve` of a sender, or for `log.page()`. Only for reading. |
| `checkpoint()` | `Checkpoint<S>`: the state and the cursor that it covers. Only stored events count. |
| `stats()` | `DurableLogStats`: `restoredFrames` and `replayedFrames` of the last start, `unsavedFrames`, `unsavedBytes`, `pendingBytes`, `snapshots`. |
| `close()` | Finishes the writes and saves the state. The next start then applies nothing. Throws the error of a write that failed. |

| `DurableLogStore` | Must | May |
| --- | --- | --- |
| `load`, `save` | as a [`CheckpointStore`](RECOVERY.md#stores) | |
| `readLines` | give all kept lines in order, without an append that a crash cut | |
| `appendLines` | store all lines or none, and resolve when they survive a crash | use `through`, the last sequence, as a key: one row of a table for each call |
| `forgetLines` | remove the lines up to `through`, the oldest first | keep more than asked |

`save` can run beside the other calls. Nothing else overlaps.

## `/session`

```ts
function createStreamSession<T>(options: SessionOptions<T>): StreamSession<T>
type StreamLink = { source: AsyncIterable<Uint8Array>; send(request: StreamRequest): void | Promise<void> }
```

Many streams over one connection that repairs itself. [Guide](MULTIPLEXING.md#session)

| `SessionOptions` | Default | Meaning |
| --- | --- | --- |
| `connect` | required | `(requests, signal) => StreamLink`. Send `requests` first, in this order. |
| `parse` | required | `(value, stream) => event`. |
| `retry` | required | For example `createRetry()`. |
| `idleTimeoutMs`, `connectTimeoutMs`, `closeTimeoutMs` | 45,000, 15,000, 500 | Longest silence, longest `connect` or one `send`, longest close. |
| `maxStreams`, `maxQueuedFramesPerStream`, `maxQueuedBytes`, `maxBytes` | as `/multiplexer` | |
| `onDiagnostic`, `signal` | none | |

| `StreamSession` | Meaning |
| --- | --- |
| `open(cursor, { priority?, signal? })` | Returns a `SessionStream<T>`: an async iterator of `{ stream, frame, cursor, ack }`, with `stream`, `ended` and `cancel(reason?)`. |
| `stats()` | `MultiplexerStats` with `reconnects` and `connected`. |
| `close()` | Closes the connection and ends every iterator. The producers keep running. |

## `/multiplexer`

```ts
function createStreamMultiplexer<T>(options: StreamMultiplexerOptions<T>): StreamMultiplexer<T>
const DEFAULT_MAX_STREAMS = 1024
const DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM = 64
const DEFAULT_MAX_QUEUED_BYTES = 33_554_432
```

The synchronous core of a session, for a host that owns the connection. [Guide](MULTIPLEXING.md#multiplexer)

| `StreamMultiplexerOptions` | Default | Meaning |
| --- | --- | --- |
| `parse` | required | `(value, stream) => event`. |
| `isolate` | `false` | Use `true`. No stream can stop another one. Needs `onStreamError`. |
| `onStreamError` | none | `(stream, error)`. With `isolate`, one call when a stream fails. |
| `onRequest` | none | `(request)` for the sender. Needs `isolate`. |
| `cursors` | none | Streams to register at the start. |
| `allowDynamicStreams` | `true` | An unknown name on the wire starts a new stream. |
| `maxStreams`, `maxQueuedFramesPerStream`, `maxQueuedBytesPerStream`, `maxQueuedBytes`, `maxCancelledStreams`, `maxBytes`, `maxPendingBytes` | | [LIMITS.md](LIMITS.md#limits) |
| `onDiagnostic`, `signal` | none | `MultiplexerDiagnosticEvent`: `cancelled` or `cancelled_frame_dropped`, with the stream name. |

| `StreamMultiplexer` | Meaning |
| --- | --- |
| `register(cursor, { signal?, priority? })` | Start a stream. |
| `push(bytes, onFrame?)` | Read bytes. Returns the number of new events. |
| `ready()`, `drain(stream)` | The streams with events that `onFrame` did not take, and those events. |
| `ack(stream, sequence?)` | Same as `delivery.ack()`, for the oldest open event. |
| `reconnect()` | Start a new connection. Returns the requests to send first. |
| `resync(cursor)` | Continue one stream from another position. |
| `cancel(stream, reason?)`, `isCancelled(stream)` | Stop a stream and its producer. |
| `unregister(stream)` | Stop listening. The producer keeps running. |
| `cursor(stream)`, `cursors()`, `ended(stream)` | Checkpoints of one stream and of all live streams, and how a stream ended. |
| `finish(onFrame?)` | The input ended cleanly. |
| `close()` | Release everything. |
| `stats()`, `stats(stream)` | `MultiplexerStats`, `StreamSlotStats`. |

`MultiplexedDelivery<T>` is `{ stream, frame, cursor, ack }`. `cursor` is a getter.

`StreamSlotStats` has `stream`, `state` (`StreamSlotState`: `"live"`, `"parked"`, `"rejoining"` or `"failed"`), `framesDelivered`, `duplicatesSuppressed`, `queuedFrames`, `queuedBytes`, `heldBytes`, `peakQueuedFrames`, `peakQueuedBytes`, `committedSequence` and `deliveredSequence`.

`MultiplexerStats` has `activeStreams`, `totalStreamsCreated`, `peakActiveStreams`, `endedStreams`, `failedStreams`, `parkedStreams`, `cancelledStreams`, `framesDelivered`, `duplicatesSuppressed`, `parkedFramesDropped`, `cancelledFramesDropped`, `bytesDecoded`, `bufferedBytes`, `queuedBytes`, `heldBytes`, `peakQueuedBytes` and `peakQueuedFrames`.

## `/replay`

```ts
function createReplayBuffer<T>(options: ReplayBufferOptions): ReplayBuffer<T>
const DEFAULT_REPLAY_MAX_FRAMES = 1024
```

The log of one stream, in memory. [Guide](SERVER.md)

| `ReplayBufferOptions` | Default | Meaning |
| --- | --- | --- |
| `stream` | required | The name. |
| `epoch` | none | Identity of this run: 1 to 64 characters of `A-Z a-z 0-9 . _ : -`. Always set it. |
| `maxFrames`, `maxBytes` | 1,024, off | What the log keeps. |
| `maxFrameBytes` | off | Cut larger values into parts. At least 1,024. 16,384 is a good value. |
| `maxValueBytes` | 8 MiB with `epoch`, else off | The largest value for `append` and `end`, on the wire with all its parts. Not above `maxBytes` of the readers. |
| `after` | 0 | Start after this sequence or `Cursor`. |

| `ReplayBuffer` | Meaning |
| --- | --- |
| `append(data, cursor?)` | Adds an event. Returns a `ReplayEntry<T>`: `{ frame, encoded, bytes }`. |
| `end(data, end?, cursor?)` | Adds the last event. `end` is `"completed"` by default. |
| `page(after, limits?)` | One `Uint8Array` with the next lines. `ReplayPageLimits`: `maxBytes`, `maxFrames`, `through`. `ReplayPage`: `bytes`, `after`, `frames`, `more`, `gap`, `reason`, `earliestSequence`, `latestSequence`. |
| `replayAfter(after)`, `replayOrThrow(after)` | The next events as objects and bytes (`ReplayResult<T>`). `gap: true`, or `ReplayWindowExpiredError`, when they are gone. |
| `truncate(through)` | Forgets events that a snapshot covers. Returns their number. |
| `restore(bytes)` | Fills an empty log from stored lines. Returns a `ReplayRestoreResult`: `{ frames, droppedBytes }`. |
| `subscribe(fn)` | Calls `fn` after each change. Returns the function that stops it. |
| `latestCursor()`, `evictedBefore()`, `size`, `epoch`, `ended` | The end of the log, the first kept sequence after an eviction (else 0), and the state. |
| `stats()` | `ReplayBufferStats`: `stream`, `size`, `maxFrames`, `bytes`, `maxBytes`, `totalAppended`, `totalEvicted`, `evictedBefore`, `latestSequence`, `peakFrames`, `peakBytes`. |

## `/sender`

```ts
function createFairSender(options: FairSenderOptions): FairSender
function parseStreamRequest(value: unknown): StreamRequest
type SenderLog = Pick<ReplayBuffer<unknown>, "size" | "epoch" | "ended" | "page" | "subscribe" | "stats">
```

One sender for each connection. It reads from shared logs and holds no payload. `parseStreamRequest` checks JSON from a client and never repeats the input in its error. [Guide](SERVER.md#scheduling-and-flow-control)

| `FairSenderOptions` | Default | Meaning |
| --- | --- | --- |
| `resolve` | required | `(stream) => SenderLog \| undefined`. Check here who may read the stream. |
| `onCancel` | none | `(stream)` when the client asks to stop the producer. |
| `maxStreams`, `pageBytes`, `heartbeatMs` | 1,024, 32,768, 15,000 | |
| `closeWhenDone` | `false` | Finish when every opened stream has ended and is sent. |
| `signal` | none | |

| `FairSender` | Meaning |
| --- | --- |
| `for await (const page of sender)` | Pages of bytes, and heartbeats. One iterator at a time. |
| `take(maxBytes?)` | The next page without waiting, or `undefined`. |
| `request(request)` | A request of the client. |
| `stats()` | `FairSenderStats`: `streams`, `ready`, `blocked`, `bytesSent`, `framesSent`, `notices`, `heldBytes`. |
| `close()` | Release everything. |

## Encoders

Root entry only.

```ts
function encode<T>(frame: Frame<T>): Uint8Array
function encodeBatch<T>(frames: Iterable<Frame<T>>): Uint8Array
```

One line, or many lines in one buffer. A log calls them for you. `data` must be a JSON value.

## `/adapters`

```ts
function fetchFrames(options: FetchFramesOptions): (cursor: Cursor, signal?: AbortSignal) => Promise<AsyncIterable<Uint8Array>>
function fromReadableStream(stream: ReadableStream<Uint8Array>): AsyncIterable<Uint8Array>
function fromMessages(port: MessageSource, options?: FromMessagesOptions): AsyncIterable<Uint8Array>
function fromSse(source: AsyncIterable<Uint8Array>, options?: FromSseOptions): AsyncIterable<Uint8Array>
function toSse(source: AsyncIterable<Uint8Array>): AsyncIterable<Uint8Array>
function fromFrames<T>(frames: Iterable<Frame<T>> | AsyncIterable<Frame<T>>): AsyncIterable<Uint8Array>
```

`FetchFramesOptions` is `{ request, fetch?, maxBytes?, errorDetails? }`. `request(cursor, signal)` returns a `FetchFramesRequest`: `{ url, init? }`. With `errorDetails: true`, refused HTTP responses attach `HttpErrorDetails` to `error.http` (re-exported here, from `/decoder` and `/sequence`). `FromMessagesOptions` is `{ maxBufferedBytes?, signal? }`. `FromSseOptions` is `{ maxBytes? }`. `MessageSource` and `MessageEventLike` describe the parts of a `WebSocket`, `MessagePort` or `Worker` that are used. [Rules of each adapter](TRANSPORTS.md)

## `/events`

```ts
function parseEvent(value: unknown): StreamEvent | UnknownEvent
function isKnownEvent(event: StreamEvent | UnknownEvent): event is StreamEvent
```

Optional event types for `data`. [All 12 types](EVENTS.md)

## `/decoder`

```ts
class ChatNdjsonDecoder {
  constructor(maxFrameBytes?: number, maxPendingBytes?: number)
  push(chunk: Uint8Array): Generator<string>
  finish(): Generator<string>
  pushEach(chunk: Uint8Array, onLine: (line: string) => void): void
  finishEach(onLine: (line: string) => void): void
  enqueue(chunk: Uint8Array): void
  nextLine(final?: boolean): string | undefined
  detach(): void
  readonly decodedBytes: number; readonly bufferedBytes: number; readonly lastLineBytes: number
}
type HttpErrorDetails = {
  status: number
  body: "json" | "text" | "html" | "empty" | "unusable"
  message?: string
  code?: string | number
  type?: string
  truncated?: true
}
class ChatProtocolError extends Error {
  constructor(message: string, code?: ChatErrorCode)
  readonly code: ChatErrorCode
  readonly http?: HttpErrorDetails
}
const CHAT_STREAM_MAX_FRAME_BYTES = 8_388_608
```

Bytes to lines, for a host that parses the lines itself. The readers do not need it. Read each generator to its end before you reuse the chunk, or call `detach()`. At most two unread chunks can wait. `ChatErrorCode` is the union of the codes in [LIMITS.md](LIMITS.md#errors).

## `/sequence`

```ts
class IncompleteChatStreamError extends ChatProtocolError {}
class ReplayWindowExpiredError extends IncompleteChatStreamError {
  readonly stream: string; readonly requestedAfterSequence: number; readonly earliestSequence: number; readonly latestSequence: number
  readonly reason?: ReplayExpiryReason; readonly epoch?: string; readonly resyncRequired: true
}
class StreamInterruptedError extends Error {
  constructor(message: string, code: StreamInterruptedCode, retryAfterMs?: number)
  readonly code: StreamInterruptedCode; readonly retryAfterMs?: number; readonly http?: HttpErrorDetails
}
type ReplayExpiryReason = "evicted" | "ahead" | "epoch"
type StreamInterruptedCode = "CONNECT_TIMEOUT" | "HTTP_STATUS" | "IDLE_TIMEOUT" | "STREAM_INCOMPLETE"

function classifyStreamError(error: unknown, signal?: AbortSignal): StreamErrorClassification
function isRecoverableStreamError(error: unknown, signal?: AbortSignal): boolean
function isResyncRequiredError(error: unknown): boolean
type StreamErrorClassification = { kind: StreamErrorKind; recoverable: boolean; resyncRequired: boolean; code?: ChatErrorCode }
type StreamErrorKind = "recoverable" | "resync_required" | "protocol" | "aborted"

function createSequenceState(initial?: Partial<SequenceState>): SequenceState
function applySequence(event: { sequence?: number; cursor?: number }, state: SequenceState): boolean
function checkNextSequence(sequence: number, cursor: number | undefined, lastSequence: number, lastCursor: number | undefined): number
type SequenceState = { lastSequence: number; lastCursor?: number; sawSequencedEvent: boolean; sawUnsequencedEvent: boolean }
```

The last three functions are the order rule alone, for a host with its own wire format. `applySequence` changes its argument and returns `false` for a repeated event. `checkNextSequence` changes nothing and returns -1 for a repeated event.

At the end of a run the server can repeat its last frame just to signal `end`. With an empty replay window this stops the reader with `REPLAY_UNVERIFIED` by default. Explicitly continuing an `evicted` repeat accepts that end marker without counting a match. A `conflict` never sets the end.

```ts
function createReplayCheck<T>(options: ReplayCheckOptions<T>): ReplayCheck<T>
type ReplayOutcome = "new" | "duplicate" | "conflict" | "evicted"
type ReplayCheckOptions<T> = { eventId: (frame: Frame<T>) => string; maxEntries?: number }
type ReplayCheckStats = {
  entries: number; evictions: number; evictedThrough: number; duplicates: number; conflicts: number; unverified: number
}
type ReplayCheck<T> = {
  check: (frame: Frame<T>, lastSequence?: number) => ReplayOutcome
  reset: () => void
  stats: () => ReplayCheckStats
}
```

`createReplayCheck` remembers event IDs for one stream and epoch. Supply synchronous `eventId(frame)` (1 to 1,024 UTF-16 code units) and optionally `maxEntries` (default 1,024). The oldest position leaves first. Both `check` and `reset` must be synchronous; if a custom implementation returns a promise, the reader drains its rejection and throws `INVALID_CALLBACK`.

- `check(frame, lastSequence = 0)` validates `sequence` and `lastSequence` (`INVALID_SEQUENCE`) and stream identity (`WRONG_STREAM`) before changing state. It returns `"new"` (remembered), `"duplicate"` (same ID), `"conflict"` (different ID, or different epoch when called standalone or reused without `reset()`; readers raise `REPLAY_WINDOW_EXPIRED` for epoch changes before calling `check()`), or `"evicted"` (an older position with no entry, including after restart). Positions through `lastSequence` count as repeats. This does not check gaps.
- `reset()` clears stored positions, `evictedThrough`, and the stream and epoch binding while keeping lifetime counters. Call it when starting a new run; keep the check for redelivery of the same run.
- `stats()` returns `ReplayCheckStats`. [Guide and restart rules](RECOVERY.md#bounded-replay-consistency)

## `/transport`

```ts
function createMemoryTransport<T>(options: MemoryTransportOptions<T>): MemoryTransport
```

A test fixture with a fixed seed: it cuts, repeats, drops, delays and breaks a stream in memory. It is not a transport for production.

| `MemoryTransportOptions` | Default | Meaning |
| --- | --- | --- |
| `frames` | required | The events, in order within each stream. |
| `faults` | none | `MemoryTransportFault` objects: `{ stream, sequence, type, bytes? }`. Types: `disconnect`, `duplicate`, `out-of-order`, `drop`, `stale-cursor`, `oversized`, `invalid-utf8`, `malformed-json`, `silence`, `close`. Each happens once. `stale-cursor` sends a cursor that goes back, so the reader stops with `INVALID_CURSOR`. To test an expired window and `onResync`, set `replayWindowFrames` or connect with another `epoch`. |
| `split`, `chunkBytes`, `seed` | `"fixed"`, 16 KiB, 1 | How to cut the bytes: `"1byte"`, `"mid-utf8"`, `"random"` or `"fixed"`. |
| `epoch`, `replayWindowFrames`, `replayOverlap`, `blankLines`, `networkDelayMs` | off | Run identity, kept history, repeated events, heartbeats, delay for each chunk. |

`MemoryTransport` has `connect(cursor, signal?)` and `open(cursor, signal?)` for one stream, `openMultiplexed(cursors, signal?)`, and `stats()` with `MemoryTransportStats`: `connections`, `chunksSent`, `bytesSent`, `faultsInjected`, `disconnects`, `networkWaitMs`.
