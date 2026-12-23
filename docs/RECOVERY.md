# Recovery

How one reader follows a task that runs for hours: through drops, silent sockets, server restarts, long outages and crashes of its own process.

The defaults of `readResumableFrames` did not change: three reconnects for the life of the stream, no delay, and a clean close means "done". They fit a short answer. For a long task, use `longRunning()`.

## A long task in one live process

```js
import { longRunning, readResumableFrames, StreamInterruptedError } from "@phil8-li/open-resumable-chat-stream"

const stream = readResumableFrames(
  async (cursor, signal) => {
    const query = new URLSearchParams({ after: cursor.afterSequence, ...(cursor.epoch && { epoch: cursor.epoch }) })
    const response = await fetch(`/stream?${query}`, { signal })
    if (!response.ok) throw new StreamInterruptedError(`HTTP ${response.status}`, "HTTP_STATUS")
    return response.body
  },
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
  ack()
}
console.log(stream.ended()) // "completed", "failed" or "cancelled"
```

This example retries every HTTP error. Throw a plain `ChatProtocolError` for a status that a retry cannot fix, for example 401 or 404.

**The server must do two things.** It puts `end` on the last event, and it puts an `epoch` on every event. Without `end`, `longRunning()` treats each clean close as an interruption and reconnects until its retry gives up. Without `epoch`, nobody can see that a restarted server counts from 1 again.

`longRunning(retryOptions)` is only a set of options. You can use each one alone:

| Option | `longRunning()` | Default | Effect |
| --- | --- | --- | --- |
| `completion` | `"end"` | `"eof"` | `"end"`: only an event with `end` completes the stream. Any other end of input raises `STREAM_INCOMPLETE` and reconnects. |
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

## A new run or a lost history

`ReplayWindowExpiredError` means that the server cannot continue from this cursor. `reason` says why:

| `reason` | Meaning |
| --- | --- |
| `"evicted"` | The server no longer keeps the events after the cursor. |
| `"ahead"` | The cursor is past the last event. The server lost events, or it is another log. |
| `"epoch"` | The cursor belongs to another run, or the server stopped sending an epoch. |

With `onResync`, fetch a snapshot, replace your state, and return the cursor that the snapshot covers. The reader connects again at once. Deliveries that are still open become invalid. If the server refuses the new cursor too, before one new event, the error is thrown. Dropped connections and heartbeats in between do not count as an event, so two refusals never become an endless loop of snapshots. If the hook itself fails with a transport error, that error follows the retry policy, and the hook runs again after the next refusal.

A cursor without an epoch accepts any run. It takes the epoch of the first new event. A cursor with an epoch refuses events without one. To go back to a server without epochs, delete `epoch` from the stored cursor.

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

[examples/node-async-consumer.mjs](../examples/node-async-consumer.mjs) has a file store: write a temporary file, fsync it, rename it, fsync the folder. The tests kill a real process 100 times at the four points of the table above.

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

## Limits

- The reader cannot see a restart when the server sends no epoch.
- The timers are timers of the process. A browser can slow them down in a background tab, and a device stops them while it sleeps. The idle limit uses the wall clock, so a silent connection is replaced soon after the device wakes.
- With `keepDeliveries`, a reader that fails for good invalidates its open deliveries. Store `delivery.cursor`, not the result of a late `ack()`.
- The outage tests use a virtual clock. The crash tests kill the process, not the power. On macOS, fsync does not flush the cache of the drive.

## Move an existing reader

1. Update the readers first. A cursor from 0.1.0 works, and 0.1.0 ignores the `epoch` of a newer cursor.
2. Add `epoch` and `end` on the server.
3. Add `...longRunning()` on the client, and remove `maxReconnects` and `backoffMs`.
4. Let the server cut large values into parts. A 0.1.0 reader stops with `INVALID_FRAME` on a part.

To go back, undo the steps in the reverse order.
