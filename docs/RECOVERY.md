# Recovery

How one reader follows a task that runs for hours: through drops, silent sockets, server restarts, long outages and crashes of its own process.

The defaults of `readResumableFrames` are those of 0.1.0: three reconnects for the life of the stream, no delay, and a clean close means "done". They fit a short answer. For a long task, use `longRunning()`.

## A long task in one live process

```js
import { fetchFrames, longRunning, readResumableFrames } from "@phil8-li/open-resumable-chat-stream"

const stream = readResumableFrames(
  fetchFrames({
    request: ({ afterSequence, epoch }) => ({
      url: `/stream?${new URLSearchParams({ after: afterSequence, ...(epoch && { epoch }) })}`,
    }),
  }),
  {
    ...longRunning(),
    cursor: { stream: "task-7", afterSequence: 0 },
    parse: value => value,
    async onResync() {
      const { state, cursor } = await fetchSnapshot()
      replaceState(state)
      return cursor
    },
    signal,
  },
)
for await (const { frame, ack } of stream) {
  applyToState(frame.data)
  ack() // only frees the place in the queue. It saves nothing: to survive a crash, store state and cursor before it
}
console.log(stream.ended()) // "completed", "failed" or "cancelled"
```

`fetchFrames` [sorts the HTTP errors](TRANSPORTS.md#status-code-classification). In a `connect` of your own, check the status. Throw `StreamInterruptedError` with the code `HTTP_STATUS` for a status that a retry can fix, and `ChatProtocolError` with the code `REQUEST_REJECTED` for one that it cannot, for example 401 or 404. If you return the body of a failed response, an empty one looks like a stream that is done.

**The server must do two things.** It puts `end` on the last event, and it puts an `epoch` on every event. Without `end`, `longRunning()` treats each clean close as an interruption and reconnects until its retry gives up. Without `epoch`, nobody can see that a restarted server counts from 1 again.

`longRunning(retryOptions)` is only a set of options. You can use each one alone:

| Option | `longRunning()` | Default | Effect |
| --- | --- | --- | --- |
| `completion` | `"end"` | `"eof"` | `"end"`: only an event with `end` completes the stream. Any other end of input raises `STREAM_INCOMPLETE` and reconnects. A last line without a line feed counts when it is whole. If it has bytes that are not UTF-8, the error is `INVALID_UTF8`, and nobody retries it. A cut inside a character is only a cut. |
| `retry` | `createRetry()` | none | Decides delays and when to give up. Replaces `maxReconnects` and `backoffMs`; do not set both. |
| `idleTimeoutMs` | 45,000 | off | Longest time without a byte while the reader waits. A heartbeat (an empty line) counts as a byte. Send one every 15 s. |
| `connectTimeoutMs` | 15,000 | off | Longest wait for the promise of `connect`. If `connect` is an async generator, the wait for its first byte counts as idle time. |
| `keepDeliveries` | `true` | `false` | A reconnect continues after the last event received, and open `ack()` calls stay valid. |
| `closeTimeoutMs` | 500 | 500 | Longest wait for the source to close. Always on. Your abort ends the wait. |
| `onResync` | none | none | Replaces the state when the server cannot continue from the cursor. |
| `maxReconnects` | none | 3 | Also accepts `Infinity`. |

With `retry`, `idleTimeoutMs` or `connectTimeoutMs`, `connect` gets a signal of its own for each connection. It aborts on a timeout, on your own abort and when the connection is over. Pass it to `fetch`: a blocked source can only close through it.

`readFrames` takes `completion`, `idleTimeoutMs` and `closeTimeoutMs`. It cannot reconnect, so it throws the `StreamInterruptedError`.

## Retry

`createRetry()` waits a random time up to a limit. The limit is 20 ms for the first attempt, 500 ms for the second, and doubles up to 30 s.

- The random part spreads clients that lost the same server.
- A new event resets the delays. Bytes without a new event, such as a heartbeat, reset only the outage clock. So a server that accepts connections and then fails still sees growing delays.
- An error with `retryAfterMs` sets a lower bound, for example from a `Retry-After` header.
- It gives up after 60 minutes awake without one byte (`giveUpAfterMs`) and throws the last error. With `giveUpAfterMs: 0` it never retries. Time in which the device sleeps counts only as one short step.
- `wait(delayMs, signal)` replaces the timer. Use it to wake early on an `online` event.

The object keeps state. Create one for each stream.

`parse` errors, errors in your loop and protocol errors are never retried.

### Show the state of the connection

`onDiagnostic` reports each change, so an interface can say "reconnecting" and stop saying it at the right time:

| Event | Show |
| --- | --- |
| `recoverable_error`, `reconnect_scheduled` | The connection is broken. The next attempt starts after `delayMs`. |
| `connected` | Bytes arrive again, also when they are only a heartbeat. With `retry`, and in a session. |
| `reconnect_succeeded` | The first new event after the break is here. A quiet task can take minutes for it, and `recoveryMs` and `lastRecoveryMs` count until then. |

A sender gives its first heartbeat after 15 seconds. If the server writes one empty line right after its headers, `connected` comes at once.

## A new run or a lost history

`ReplayWindowExpiredError` means that the server cannot continue from this cursor. `reason` says why:

| `reason` | Meaning |
| --- | --- |
| `"evicted"` | The server no longer keeps the events after the cursor. |
| `"ahead"` | The cursor is past the last event. The server lost events, or it is another log. |
| `"epoch"` | The cursor belongs to another run, or the server stopped sending an epoch. |

With `onResync`, fetch a snapshot, replace your state, and return the cursor that the snapshot covers. The reader connects again at once. Deliveries that are still open become invalid. If the server refuses the new cursor too, the error is thrown, so a server that refuses every snapshot does not cause an endless loop. Another snapshot is allowed after a new event, or after a connection that worked for 500 ms: it brought bytes, such as a heartbeat, after that time, or it broke after that time, also without a byte. So a quiet task survives any number of server restarts that are further apart. A connection that drops at once does not count, and neither does a server that is slow to refuse. If the hook itself fails with a transport error, that error follows the retry policy, and the hook runs again after the next refusal.

A cursor without an epoch accepts any run. It takes the epoch of the first new event. A cursor with an epoch refuses events without one. To go back to a server without epochs, delete `epoch` from the stored cursor. On a server with [`openDurableLog`](SERVER.md#recover-by-itself-opendurablelog), a restart keeps the run, and `checkpoint()` is the snapshot.

## Large values in parts

A server can cut a large value into parts, one sequence each. The reader joins them and calls `parse` once. One value gives one delivery and one checkpoint. A checkpoint never points inside a value.

- With `keepDeliveries`, a live process continues after the last part it received.
- Without it, and after a crash, the value starts again at its first part.
- `maxBytes` limits all parts of one value together (8 MiB by default). `maxQueuedBytes` does too.
- `stats().bufferedBytes` includes the parts that wait.

## Survive a crash: `consumeDurable`

`ack()` moves a position in memory. After a crash, only what you stored counts. `consumeDurable` stores the state and its cursor in **one** write.

```js
import { consumeDurable, longRunning } from "@phil8-li/open-resumable-chat-stream"

const { state, end } = await consumeDurable({
  ...longRunning(),
  stream: "task-7",
  connect,
  parse: value => value,
  store, // load(stream) and save(stream, checkpoint)
  initial: () => ({ text: "" }),
  apply: (state, frame) => ({ ...state, text: state.text + frame.data }),
  snapshot: async () => fetchSnapshot(), // { state, cursor }
  signal,
})
```

- It loads the checkpoint, or starts with `initial()` at sequence 0. A checkpoint of another stream, or one with an invalid cursor or `end`, raises `INVALID_CURSOR`. If the stored checkpoint has a valid `end`, it returns without a connection.
- `apply` is synchronous and returns the next state. It must not change the old one, because that one can still be on its way to the store.
- It saves after 64 events (`saveEveryFrames`), 1 second after the first event that is not saved (`saveEveryMs`), or at the end. A save runs beside the stream, one at a time. At most two batches wait in memory; then the reader stops pulling. When the queue is full, by events or by `maxQueuedBytes`, it saves at once.
- `onState(checkpoint, "applied")` runs after `apply`. `onState(checkpoint, "committed")` runs after `save` resolved.
- A snapshot is saved before the first event after it.
- An error of `apply` or `save` stops the consumer. Nothing retries them. Call `consumeDurable` again to continue from the last checkpoint.
- It settles only after the write in progress settled, so a second call does not race with an old write. If `save` never settles, neither does this call. Put a time limit into the store if it can hang.
- Run one consumer for each stream and store. Two of them overwrite each other.

### What a crash leaves

| The process dies | Stored state | After a restart |
| --- | --- | --- |
| before `apply` | last checkpoint | the event arrives again and is applied |
| after `apply`, before `save` | last checkpoint | the same: its effect was only in memory |
| during `save` | the old or the new checkpoint | continues from the one that is there |
| after `save`, before `ack` | the new checkpoint | continues after it |

Delivery is **at least once**. The stored state has the effect of each event once, because state and cursor change together. This says nothing about effects outside that state. An e-mail or a request to another service can happen twice. Use `(stream, epoch, sequence)` as its idempotency key.

### Your own transaction

If your effects go into a database, you do not need `consumeDurable`. Each delivery shows the checkpoint before you acknowledge it:

```js
for await (const { frame, cursor, ack } of stream) {
  await db.transaction(async tx => {
    await tx.insertEvent(frame)
    await tx.saveCursor(cursor)
  })
  ack()
}
```

`cursor` is a getter, so `{ ...delivery }` does not copy it. In TypeScript, `readFrames` and `readResumableFrames` return a `FrameReader<T>`, where `cursor` and `ended()` are always present. The older types `FrameDelivery` and `FrameStream` do not require them, so code that builds these types itself still compiles.

### Stores

A `CheckpointStore` has two functions. `load` returns the checkpoint or `undefined`. `save` replaces it in one atomic step and resolves when the new one survives a crash. A damaged checkpoint must reject, not return `undefined`: `undefined` means "start at the beginning". Leave `end` out while the stream runs; `null` is not valid.

[examples/file-durable-recovery.mjs](../examples/file-durable-recovery.mjs) has a file store, `createFileStore`: write a temporary file, fsync it, rename it, fsync the folder. [examples/node-async-consumer.mjs](../examples/node-async-consumer.mjs) uses it. The tests kill a real process 100 times at the four points of the table above.

An IndexedDB store for a browser. The test suite does not run this recipe. It passed one manual check in headless Chromium 153 on macOS: the browser was killed 10 times during a stream of 5,000 events, and the final state had each event once. Other browsers are not checked. The database needs an object store named `checkpoints`:

```js
const run = (db, mode, action) => new Promise((resolve, reject) => {
  const tx = db.transaction("checkpoints", mode, { durability: "strict" })
  const request = action(tx.objectStore("checkpoints"))
  tx.oncomplete = () => resolve(request.result)
  tx.onabort = () => reject(tx.error)
})
const store = {
  load: stream => run(db, "readonly", table => table.get(stream)),
  save: (stream, checkpoint) => run(db, "readwrite", table => table.put(checkpoint, stream)),
}
```

## Show, then save

A cursor alone cannot rebuild a screen after a refresh. Restore the displayed rows before resuming from the saved cursor. The examples below assume you can do that. If the rows exist only in memory, save them and the cursor in one write with `consumeDurable`, or replay from the beginning if the history is still available. The rule is simple and easy to get wrong: the position may move only after the display worked. `consumeDisplayed` keeps it, for a reader of this package and for any stream of `{ sequence }` events that you have already.

This is the whole client. `showNote` is your own function, and it can return a promise:

```js
import { consumeDisplayed, fetchFrames, longRunning, readResumableFrames } from "@phil8-li/open-resumable-chat-stream"

const cursor = JSON.parse(localStorage.getItem("notes-1")) ?? { stream: "notes-1", afterSequence: 0 }
const request = ({ afterSequence, epoch }) => ({ url: `/notes?${new URLSearchParams({ after: afterSequence, ...(epoch && { epoch }) })}` })
const connect = fetchFrames({ request })
await consumeDisplayed(readResumableFrames(connect, { ...longRunning(), cursor, parse: value => value }), {
  display: frame => showNote(frame.data),
  save: next => localStorage.setItem("notes-1", JSON.stringify(next)),
})
```

An ordinary stream works too. Here `openNotes(cursor)` is your function. It gives `{ sequence, id, text }` after the cursor, as an array, an iterable, an async iterable, or a promise of one:

```js
import { consumeDisplayed } from "@phil8-li/open-resumable-chat-stream"

await consumeDisplayed(openNotes, {
  cursor: JSON.parse(localStorage.getItem("notes-1")) ?? { stream: "notes-1", afterSequence: 0 },
  display: note => rows.set(note.id, note.text), // by id: a note that comes again replaces its own row
  save: cursor => localStorage.setItem("notes-1", JSON.stringify(cursor)),
})
```

For each event it waits for `display(event, cursor)`, then for `save(cursor, event)`, and then it calls `ack()` if the source has one. Nothing else moves the position.

- **`display` throws or rejects:** it stops at once. It does not save, does not acknowledge, and does not try again. You get the same error object. The same holds for `save`.
- **To continue,** call it again with the saved cursor. The first event is the first one that is not saved. A stop closes the source, so open a new reader or iterable for it. A function is called again.
- **An ordinary stream** follows the receive rules of the readers. A repeated event is not shown again, a missing one throws `SEQUENCE_GAP`, and numbers start at 1. A source that always starts at event 1 is fine.
- **A broken connection:** a reader connects again by itself. For your own function, pass `retry: createRetry()`. It opens the source again at the saved position. It never repeats a failed `display` or `save`, and a refusal (`REQUEST_REJECTED`) or a protocol error stops it.
- **A clean end of an ordinary stream** means that it is complete. If your source can close early without an error, throw from it, or use a reader with `completion: "end"`.
- **An abort** of `signal` during `display` still saves the event that was shown, and then stops.
- **After a snapshot,** `save` runs with the next event. If your `onResync` replaces what is on the screen, save its cursor there.

### When the same event comes again

Between "shown" and "saved" the process can die, or `save` can fail. The event comes again after a new start. **Delivery is at least once**, and no order of the two steps can change that: to save first would lose the event instead.

| The process stops | Shown | Saved | After a new start |
| --- | --- | --- | --- |
| before or during `display` | no, or half | no | the event comes again |
| after `display`, before `save` finished | yes | no, or yes | the event can come again: **use its id** |
| after `save` | yes | yes | the next event comes |

So write a `display` that does no harm the second time. Give each event a place with its name, as `rows.set(note.id, …)` does above, and never append. In a page, look for the element with that id before you create one. Without an id of your own, use `(stream, epoch, sequence)`.

For state that you store, use [`consumeDurable`](#survive-a-crash-consumedurable): state and cursor are one write. If the effect is a call to another system and you must find out what happened to it, use [`consumeTwoPhase`](#two-phase-consumption-without-a-database). [examples/display-confirmed.mjs](../examples/display-confirmed.mjs) shows the loop that `consumeDisplayed` replaces.

## Two-phase consumption without a database

`consumeDurable` and a database transaction both rely on writing state and `cursor` in one atomic step. When an event drives an effect outside a shared transaction—such as an external HTTP API, a message queue, or a device—choose the helper that matches your storage boundary:

- **`consumeDurable`**: one stream whose state fits in an atomic `CheckpointStore.save`.
- **Your own transaction**: the target database can write the effect and `delivery.cursor` together before `ack()`.
- **`consumeTwoPhase` and `settlePending`**: no atomic transaction with the target.

`consumeTwoPhase` processes one event at a time in three steps: **`validate` -> `apply` -> `commit` (`ack()`)**. It separates transport interruptions from application outcomes:

- **Transport errors** stay with the reader or session, which reconnects according to its policy. Non-recoverable stream errors (and protocol or replay errors) are thrown by `consumeTwoPhase`.
- **Consumer outcomes** (`status: "rejected"`, `"unknown"`, or `"stale"`) are returned in the result, never thrown to the reader, **never auto-retried**, and **never advance the committed cursor**. Unlike `consumeDurable` (which throws `apply` errors), `consumeTwoPhase` returns errors thrown by `eventId`, `validate`, `apply`, and `ack()` in `result.error`.

For each delivery:

1. Optional `eventId(frame)` runs synchronously and must return 1 to 1,024 UTF-16 code units. Optional `validate(frame)` runs next and must return or resolve to `true`. Any failure here returns `{ status: "rejected", pending, error? }` without calling `apply`.
2. `apply(frame, pending)` performs the effect and returns `"accepted"`, `"rejected"`, or `"unknown"`. Any throw, rejection, or other return value maps to `status: "unknown"`, because the consumer cannot prove the effect did not happen. `consumeTwoPhase` passes a copy of `pending` (including both nested cursors) to `apply`, so mutating it cannot corrupt the returned settlement choices.
3. Only `"accepted"` calls `ack()`. If `ack()` fails (for example `INVALID_ACK` after a reconnect without `keepDeliveries`, an epoch switch, or an abort), the result is `status: "stale"`. Once `ack()` succeeds, optional `onCommit(cursor)` observes the new cursor; its errors are ignored.

**Host timeouts inside `apply`.** `consumeTwoPhase` does not accept an `AbortSignal` and waits for `apply` to settle even if the reader's `signal` aborts. If an external call can hang, enforce a timeout inside `apply` and return `"unknown"`.

**Reconciliation with `settlePending`.** On `"rejected"`, `"unknown"`, or `"stale"`, `result.pending` is plain JSON (`stream`, `sequence`, optional `epoch` and `eventId`, candidate `cursor`, and prior `committed` cursor), so you can serialize and persist it across restarts. Reconcile the target **before reopening a new reader on that run**: call `settlePending(pending, "applied")` only when confirmed complete, and `"not_applied"` only when confirmed absent and incapable of later completion (leave `pending` unresolved and do not reopen while a write may still be in flight). A `PendingEvent` is only valid for the run (`epoch`) it names; if a newer run has started, discard it for cursor selection and resync from a snapshot instead.

**Explicit-transport-only reconnects.** By default, `readResumableFrames` reconnects on any non-protocol, non-parser error (including a failed `connect`), matching 0.1.0. Pass `shouldReconnect: error => error instanceof StreamInterruptedError` to reconnect only on explicit transport interruptions.

### External side-effect boundary

Delivery is **at least once**. `consumeTwoPhase` never guarantees external exactly-once execution; it makes the gap between effect and acknowledgement explicit. Always pass `(stream, epoch, sequence)` (or your stable `eventId`) as the idempotency key to the external target.

| Failure point | Committed position | External effect state | Consumer status | Required host action |
| --- | --- | --- | --- | --- |
| Before `validate` (transport, protocol, replay, abort, or cursor mismatch) | unchanged | not started | throws (after reader retries recoverable errors) | Reader retries recoverable transport errors; otherwise inspect the error or resync and reopen from the last committed cursor. |
| During `validate` (not `true`, throw/reject) or invalid `eventId` | unchanged | not started | `rejected` (`error` if thrown or invalid `eventId`) | Never auto-retried. Fix or dead-letter the event, then resume on the same run with `settlePending(pending, "not_applied")` or `"applied"`. |
| Before side effect inside `apply`, returns `"rejected"` | unchanged | not started | `rejected` | Never auto-retried. Inspect and decide whether to retry or skip via `settlePending` on the same run. |
| Before side effect inside `apply`, throws or rejects | unchanged | not started (unknown to library) | `unknown` (with `error`) | Check the target (or catch and return `"rejected"` when certain the call did not start), then settle with `settlePending` before reopening the same run. |
| After side effect or receipt lost (returns `"unknown"`, throws/rejects, invalid return, or host timeout) | unchanged | applied or in flight | `unknown` (`error` if thrown or invalid return) | Query the target using `(stream, epoch, sequence)` before reopening the same run. Call `settlePending(pending, "applied")` only when confirmed complete, and `"not_applied"` only when confirmed absent and incapable of later completion (not still in flight after a timeout); otherwise keep `pending` and do not reopen. |
| During `ack()` (epoch switch, snapshot, stale delivery, or abort) | unchanged (or snapshot cursor) | applied | `stale` (with `error`) | Same run: resume from `settlePending(pending, "applied")`. New run/epoch: load a snapshot for the new run and reconcile using `(stream, epoch, sequence)`. |
| After `ack()` / committed | advanced to `pending.cursor` | applied | continues (`finished` at end) | None while live. If your process crashes before saving the cursor from `onCommit`, expect redelivery and deduplicate with `(stream, epoch, sequence)`. |

## Bounded replay consistency

By default, readers trust sequence numbers and drop repeats without comparing payloads. Pass `replay: createReplayCheck({ eventId, maxEntries })` to `readFrames` or `readResumableFrames` to verify repeated positions against a bounded window of recent IDs (default `maxEntries`: 1,024, oldest evicted first). `eventId(frame)` is synchronous and must return a stable string of 1 to 1,024 UTF-16 code units.

For a repeated position, the check reports:

- **`"duplicate"`**: the same `eventId` and `epoch` as originally recorded.
- **`"conflict"`**: a different `eventId` at that position (or a different `epoch` when calling `check()` directly or reusing a checker across runs without `reset()`; inside a reader, an epoch mismatch normally raises `REPLAY_WINDOW_EXPIRED` before the replay check runs).
- **`"evicted"`**: an older position no longer in the window (for example after eviction or a fresh process start). It is never treated as equal.

In **strict mode** (the default, when `onReplayMismatch` is omitted), any `"conflict"` or `"evicted"` stops the reader with `REPLAY_CONFLICT` or `REPLAY_UNVERIFIED` **before `shouldReconnect`** is called, so it is never retried. With `onReplayMismatch`, returning `"continue"` synchronously skips the repeat **only when `dropped: true`** (a repeat the reader was already dropping). Any other return value stops with the strict error. On an unacknowledged redelivery (`dropped: false`), the callback still runs for observability, but the reader always stops so the replay window stays consistent with delivered events.

Keep these rules in mind:

- **Restarting at the end of a finished stream.** A server sends its last frame again so the reader can learn `end`. After a restart the replay window is empty, so that repeat is `"evicted"` and strict mode stops with `REPLAY_UNVERIFIED`. Return `"continue"` from `onReplayMismatch` when `outcome === "evicted" && dropped` to accept that `end` marker. A `"conflict"` never sets `end`, even if you return `"continue"`.
- **Readers only.** `replay` works in `readFrames` and `readResumableFrames` (not `createStreamSession` or `createStreamMultiplexer`, which drop repeats earlier).
- **Window size and resets.** Keep `maxEntries` at least as large as the number of unacknowledged frames you hold (`maxQueuedFrames`); otherwise a redelivery after a reconnect can be reported as `"evicted"` with `dropped: false` and stop the reader. `onResync` calls `replay.reset()` automatically; call `replay.reset()` yourself when opening a new run (`epoch`). Keep the same instance across retries or `not_applied` redeliveries of the same run.
- **Values in parts.** Repeated multi-part values are not re-joined or parsed again; they report `"evicted"`.

```js
import {
  StreamInterruptedError,
  consumeTwoPhase,
  createReplayCheck,
  longRunning,
  readResumableFrames,
  settlePending,
} from "@phil8-li/open-resumable-chat-stream"

const replay = createReplayCheck({ eventId: frame => frame.data.id })
const open = start => readResumableFrames(connect, {
  ...longRunning(),
  cursor: start,
  parse: value => value,
  replay,
  shouldReconnect: error => error instanceof StreamInterruptedError,
  onReplayMismatch: ({ outcome, dropped }) => outcome === "evicted" && dropped ? "continue" : "stop",
})

let cursor = { stream: "station-north", afterSequence: 0 }
const consumerOptions = {
  eventId: frame => frame.data.id,
  validate: frame => Number.isFinite(frame.data.tempC),
  async apply(frame, pending) {
    // Persist `pending` (plain JSON) if the process may crash before the call settles.
    return await publishReading(pending, frame.data) // "accepted" | "rejected" | "unknown"
  },
  onCommit(next) { cursor = next },
}

let result = await consumeTwoPhase(open(cursor), consumerOptions)
if (result.status === "unknown") {
  // Check the target independently by pending identity; leave `result` pending if unresolved.
  const outcome = await checkReadingRecorded(result.pending) // "applied" | "not_applied" | "unresolved"
  if (outcome === "applied" || outcome === "not_applied") {
    cursor = settlePending(result.pending, outcome)
    result = await consumeTwoPhase(open(cursor), consumerOptions)
  }
}
// Inspect `result.status` after resuming; keep `result.pending` if unresolved or stopped again.
```

More: [API reference](API.md#effects-outside-the-checkpoint), [limits and failure modes](LIMITS.md), [how to change an existing reader](MIGRATION.md), [troubleshooting](TROUBLESHOOTING.md).
