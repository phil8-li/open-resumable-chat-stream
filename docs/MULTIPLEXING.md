# Many streams over one connection

One connection can carry many tasks. A stopped, failed, finished or cancelled task must cost the others nothing.
There are two ways to use it:

- `createStreamSession` owns the connection. Each part of the interface reads its own async iterator. Start here.
- `createStreamMultiplexer` is the synchronous core. You push bytes and it returns events. Use it when you own the connection.

The server side is a log for each stream and one fair sender for each connection. [SERVER.md](SERVER.md#quick-start) has the server for the client below.
`node examples/multi-agent.mjs` runs both sides in one process.

## Session

```js
import { createRetry, createStreamSession } from "@phil8-li/open-resumable-chat-stream"

const session = createStreamSession({
  async connect(requests, signal) {
    const link = crypto.randomUUID() // names this connection. In a browser it needs HTTPS or localhost
    const post = async (path, body) => {
      const response = await fetch(`${path}?link=${link}`, { method: "POST", body: JSON.stringify(body), signal })
      if (!response.ok) throw new Error(`HTTP ${response.status}`) // the session tries again
      return response
    }
    const { body } = await post("/streams", requests)
    return { source: body, send: async request => { await post("/requests", request) } }
  },
  parse: value => value, // validate here
  retry: createRetry(),
})

for await (const { frame, cursor, ack } of session.open({ stream: "task-1", afterSequence: 0 })) {
  await saveEffectAndCursor(frame, cursor) // one write
  ack() // only frees the in-memory queue slot; it saves nothing, so call it after the write
}
```

- **Connect.** Streams that you open in the same turn share the first connection. The session closes the connection when no stream needs it.
  It never holds two connections at once.
- **Acknowledge every event, in order.** The sender waits after 64 open events of one stream. A reader that stops costs only its own stream.
  When the iterator says `done`, the session frees the stream, also if an `ack()` is missing. A late one still returns its cursor.
- **The end.** A stream is done after the event with `end`. A connection that closes earlier is an interruption, so the server must mark the last event.
- **Errors.** An error of one stream rejects its `next()` once. The other streams go on. Events that arrived before the error come first,
  also when they share a chunk with the line that failed.
- **Leave.** `break` or `return()` sends `detach`: the producer keeps running. `cancel()` sends `cancel`: the producer stops. If the connection breaks before the
  cancel is sent, the session connects again to send it, unless you open the name again first. `close()` ends everything on this side only.
- **Retry.** An interruption asks `retry` for a delay. Protocol errors do not retry. When `retry` gives up, every open stream rejects with the last error.
  A stream that you open later starts with a fresh budget.
  To stop at once, for example after a 403, throw `new ChatProtocolError("...", "REQUEST_REJECTED")` from `connect`.
- **Silence.** 45 seconds without a byte count as a dead connection. Let the server send an empty line every 15 seconds.
- **Lines.** Every line must end with a line feed, also the last one before the connection closes. The next connection asks for a line without one again, whatever bytes it had.
- **State.** `onDiagnostic` reports `connected` with the first bytes of each connection. [What to show](RECOVERY.md#show-the-state-of-the-connection)

After an error or after you leave the loop, open acknowledgements of that stream throw `INVALID_ACK`.

### Start again from a snapshot

A server that restarted, or that no longer has the history, answers with `ReplayWindowExpiredError`. Get a snapshot and open the same name again:

```js
import { isResyncRequiredError } from "@phil8-li/open-resumable-chat-stream"

try {
  for await (const { frame, ack } of session.open(cursor)) { apply(frame); ack() }
} catch (error) {
  if (!isResyncRequiredError(error)) throw error
  const snapshot = await loadSnapshot(error.stream)
  render(snapshot.state)
  // Then read session.open(snapshot.cursor) the same way.
}
```

## Multiplexer

```js
import { createStreamMultiplexer } from "@phil8-li/open-resumable-chat-stream"

const mux = createStreamMultiplexer({
  parse: value => value,
  isolate: true,
  onStreamError: (stream, error) => showError(stream, error),
  onRequest: request => socket.send(JSON.stringify(request)),
})
mux.register({ stream: "task-1", afterSequence: 0 }, { priority: "interactive" })

// For each chunk:
mux.push(bytes, ({ stream, frame, ack }) => { apply(stream, frame); ack() })

// Or let each consumer take its events later:
mux.push(bytes)
for (const stream of mux.ready()) for (const { frame, ack } of mux.drain(stream)) { apply(stream, frame); ack() }

// After a lost connection:
for (const request of mux.reconnect()) newSocket.send(JSON.stringify(request))
```

Always set `isolate`. Without it, everything works as in 0.1.0: one full queue throws and stops all streams, or loses events of that stream when `onStreamError` is set.

### Memory

`maxQueuedBytes` limits the events of all streams that wait, with the parts of unfinished values. [All limits](LIMITS.md#limits)

The unread input is extra: one chunk that you push, and one partial line of at most `maxBytes`. The bytes are the UTF-8 bytes on the wire. Parsed objects take more memory than that.

A stream may take a line only if its own bytes and the line fit in what the total leaves free. So one stream uses at most half of the total, two streams a third each,
and a new stream always finds room. A value that is larger than half of `maxQueuedBytes` can still arrive as one line when nothing else waits.
In parts it cannot: it fails with `QUEUE_BYTE_LIMIT`. Set `maxQueuedBytes` to more than twice the largest value, as it is on the wire.

### States

`stats(stream).state` names the state.

| State | Meaning | What starts it again |
| --- | --- | --- |
| `live` | Events arrive | |
| `parked` | No room. Later lines are dropped and counted in `parkedFramesDropped`. Nothing is lost: the position stays. | Acknowledge. At half of the queue or less, and with room for the next value, it sends `open` from its position. |
| `rejoining` | `open` is sent. Lines that were already on the wire are dropped. | The next event in order |
| `failed` | `onStreamError` was called once | `resync(cursor)`, or `unregister()` |

A large value in parts that did not fit is sent again from its first part, one such value at a time. When most of the memory belongs to stopped readers, it waits.

An event whose `onFrame` throws is not lost. `ready()` lists the stream, and `drain()` returns the event with those that follow it.

### Requests

`onRequest` and `reconnect()` give plain JSON objects. Any channel can carry them to the sender.

| Request | When |
| --- | --- |
| `open` | `register()`, `resync()`, a parked stream has room again, and for each stream from `reconnect()` |
| `window` | The reader made room for at least half of the queue. The value is absolute: "send up to this sequence". |
| `detach` | `unregister()` |
| `cancel` | `cancel()`. `reconnect()` repeats it until a later connection brings input. |

- Deliver them in order. A late or repeated `window` is harmless.
- If a request cannot be delivered, start a new connection with `reconnect()`. A lost `open` or `window` can leave a stream waiting.
- Without `onRequest`, a parked stream waits for the next `reconnect()`, and the sender has no window.
- `onRequest` never runs inside `parse`. Do not call `push` from it: a sender in the same process must answer later.

### Start again on the same connection

After `resync()`, or after `register()` for a name that was used before, lines of the earlier position can still be on the wire. The multiplexer drops them.
Give the `epoch` of the new position whenever you know it. Then a line of another run is never taken for the new one.

- A line of another run can stand exactly where the next event is due. The multiplexer drops it and sends `open` once more. If the sender
  repeats the line, it is the answer. So a position without an `epoch` on a run that has one costs one more round trip, and the repeated events count as duplicates.
- If a repeated line belongs to another run than the `epoch` that you gave, the stream fails with `ReplayWindowExpiredError`.
- Runs without an epoch look the same. If the log can restart, give it an epoch.
- Without `onRequest`, the sender learns the new position only from `reconnect()`. Call it after `resync()`. If you do not, a line of an unknown run at the next position fails the stream, because nobody can ask again.

### Reconnect

`reconnect()` forgets the partial line of the old connection. It keeps queues, open acknowledgements, received parts, cancels and counters. So this process receives no event twice.
It also works after `finish()` and after a wire error, but not after `close()` or an abort.

A new process has only the cursors that you saved. It receives the events after them again. Use `(stream, epoch, sequence)` as the key of an effect, or save the effect and `delivery.cursor` in one write.

### Finished streams

When the event with `end` is acknowledged, the stream gives its place back. The multiplexer remembers its name, epoch and position:
`ended(stream)` and `cursor(stream)` still answer, and a late duplicate does not bring the stream back. `cursors()` lists live streams only.
The same name with another `epoch` is a new stream.

### Who owns the bytes

You may reuse the buffer as soon as `push` returns or throws.

## What can go wrong

| Problem | Result |
| --- | --- |
| A line with a stream name but a broken envelope | That stream fails, with `isolate`. Without it, the connection stops. |
| Broken JSON, UTF-8, or a line without a name | The connection stops with an error. `reconnect()` starts a new one. |
| A gap, another epoch, an event after the end, a notice from the sender, or a `parse` error | That stream fails |
| A value in parts that fails without `isolate` | Its parts are dropped, and the position goes back to the event before it. Send the value again from there. |
| A sender that skips an event right after a parked stream opens again | The stream waits in `rejoining` until the next reconnect, because old lines look the same |
| The name of a cancelled stream left the memory of `maxCancelledStreams` | A late line can start it again, unless `allowDynamicStreams` is `false` |

## Not included

One ordered feed of all streams, a window in bytes, and scheduling. The sender decides the order.
