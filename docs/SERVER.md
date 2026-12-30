# Server: logs and fair sending

A server keeps one log (`createReplayBuffer`) for each stream and creates one sender (`createFairSender`) for each connection.
The sender holds a position, a limit and a priority for each stream, and no payload. When the connection can take bytes, it copies one page from the shared logs.

- **Authorization is yours.** `resolve(stream)` runs for each `open`. Return `undefined` to refuse.
- **Durable storage is yours.** `createReplayBuffer` is in memory. [`openDurableLog`](#recover-by-itself-opendurablelog) writes to your store and saves the state.
- **A client that leaves does not stop the task.** Only `cancel` calls `onCancel(stream)`. Stop the producer there, and end its log.

## Quick start

This is the server for the [session client](MULTIPLEXING.md#session). `POST /streams` opens the connection, and `POST /requests` carries later requests to it.

```js
import { createServer } from "node:http"
import { json } from "node:stream/consumers"
import { pipeline } from "node:stream/promises"
import { createFairSender, createReplayBuffer, parseStreamRequest } from "@phil8-li/open-resumable-chat-stream"

const logs = new Map()
const senders = new Map() // connection -> sender

export function startTask(stream) {
  const log = createReplayBuffer({
    stream,
    epoch: crypto.randomUUID(), // a new run gets a new identity
    maxFrameBytes: 16_384, // cut large values, so that they do not hold back the others
  })
  logs.set(stream, log)
  return log // the producer calls log.append(event), and log.end(event) for the last one
}

export const server = createServer(async (req, res) => {
  const { pathname, searchParams } = new URL(req.url, "http://localhost")
  const link = searchParams.get("link")
  let requests
  try {
    requests = [await json(req)].flat().map(parseStreamRequest) // untrusted input
  } catch {
    return res.writeHead(400).end()
  }
  if (pathname === "/requests") {
    const sender = senders.get(link)
    for (const request of requests) sender?.request(request)
    return res.writeHead(sender ? 204 : 404).end()
  }
  const sender = createFairSender({
    resolve: stream => logs.get(stream), // check here that this user may read the stream
    onCancel(stream) {
      const log = logs.get(stream)
      if (log && !log.ended) log.end({ type: "cancelled" }, "cancelled") // and stop the producer
    },
  })
  senders.set(link, sender)
  for (const request of requests) sender.request(request)
  res.writeHead(200, { "content-type": "application/x-ndjson" }).flushHeaders()
  res.write("\n") // a first heartbeat, so that the client knows at once that the connection works
  res.on("close", () => sender.close()) // without it, the sender stays until its next line, up to 15 seconds
  await pipeline(sender, res).catch(() => {}) // waits for a slow client
  senders.delete(link)
})
```

`flushHeaders()` matters: without it, a client waits for the first event before it knows that the connection is open. In production, limit the size of a request body.

[examples/task-server.mjs](../examples/task-server.mjs) is a longer server on the loopback address, with a `GET /stream?after=&epoch=` for one stream.

### WebSocket

For a server socket with a `send` callback, as in the package `ws`:

```js
ws.on("message", raw => {
  try {
    sender.request(parseStreamRequest(JSON.parse(String(raw))))
  } catch {
    sender.close()
    ws.close(1008, "invalid request")
  }
})
ws.on("close", () => sender.close())
for await (const page of sender) {
  if (ws.readyState !== ws.OPEN) break
  await new Promise((resolve, reject) => {
    ws.once("close", resolve)
    ws.send(page, error => {
      ws.off("close", resolve)
      if (error) reject(error)
      else resolve()
    })
  })
}
```

One page at a time is on its way, so a slow client cannot collect megabytes in front of a chat event. If your socket has no callback, wait until `bufferedAmount` is small, for example below 64 KiB, before you take the next page. A bad message closes only its own socket.

## A log that has ended

Serve clients with `page()` or a sender, not with `replayAfter()`:

- `log.page(position)` at the end of an ended log repeats the last line. The reader drops the event as a repeat and learns the end.
- `log.replayAfter(position)` returns nothing there, as in 0.1.0. A client that reconnects at the end never learns that the stream is over.

For the same reason, do not answer 204 for a finished stream.

## Restart the server

A new process counts from 1 again. Without an `epoch`, a client at sequence 3 takes events 4 and 5 of the new run as the continuation of the old one, and nobody sees an error. So give every new run a new `epoch`. A client of the old run then gets `reason: "epoch"` and asks for a snapshot.

### Recover by itself: `openDurableLog`

You give a function for the state and a store. After a restart, the same call continues the same run:

```js
import { createFairSender, openDurableLog } from "@phil8-li/open-resumable-chat-stream"

const task = await openDurableLog({
  stream: "import-1",
  store, // createFileLogStore(folder) of examples/file-durable-recovery.mjs, or five functions for your database
  initial: () => ({ rows: 0 }),
  apply: (state, { data }) => ({ rows: state.rows + data.rows }),
})
await task.append({ rows: 3 }) // stored first, then the senders have it
const sender = createFairSender({ resolve: stream => (stream === "import-1" ? task.log : undefined) }) // check here who may read it
const snapshot = task.checkpoint() // the answer for a client that was away for too long: { state, cursor }
```

- **A start** loads the saved state, applies only the lines after it, and fills the log in memory again, so a client that is a little behind needs no snapshot. A client that is further behind gets `reason: "evicted"`. Answer its [`snapshot`](RECOVERY.md#survive-a-crash-consumedurable) request with `checkpoint()`.
- **An event** goes through `apply`, then into the store, then to the senders and into `checkpoint()`. If `apply` throws, `append` rejects, nothing is stored, and the log goes on. `apply` gets the event as a restart reads it: after JSON, without `undefined` fields.
- **The state** is saved when half of `snapshotEveryFrames` or `snapshotEveryBytes` is reached. The appends go on beside it. If the save is slow, they wait at the full limit. A restart applies at most `snapshotEveryFrames` lines (4,096 by default), except when one event takes more parts than the limit. That event is applied whole.
- **Calls that come during a write** go into the next one together. Do not await each `append` alone if you have many events.
- **After a failed write or save,** every call rejects with that error, and nothing is tried again. Open the log again.
- **After a crash, the log can have an event whose `append` never resolved.** The producer continues after `checkpoint().cursor` and does not add it again. Delivery to the clients is at least once, as always.
- **One process owns a stream.** There is no lock. For a new run, use another name or delete what is stored.
- **`close()`** saves the state before a planned stop. Without it, the next start only has more lines to apply.

[examples/file-durable-recovery.mjs](../examples/file-durable-recovery.mjs) has the store on plain files. Copy it into your project. It uses `node:fs/promises` and `node:path` only:

| The process dies | What is on the disk | The next start |
| --- | --- | --- |
| while it writes lines, before the fsync | lines without their closing empty line | cuts them off. That `append` never resolved. |
| after the empty line, before the fsync | whole lines | keeps the event, and makes it durable first |
| after the fsync, before the state in memory changes | whole lines | applies them |
| while it writes the state, or before the rename | a temporary file | uses the old state and more lines, deletes the file |
| after the rename | the new state and old lines | skips the lines that the state covers |
| while it deletes old lines | some old files | deletes the rest |

Invalid frames and sequence gaps stop recovery. There is no checksum. A changed value that still forms a valid event can silently change the recovered state. The tests kill a real process with `SIGKILL` 192 times: 12 times at each step, and 48 times at any time. A power cut was tested only with a model of a disk in memory. If a disk writes the closing empty line of the last append and not the lines before it, the next start throws and does not guess.

### Continue the same run

`openDurableLog` does this for you. Do it by hand only if you need another order.

**WARNING: keep an epoch only if no client can have an event that is not in storage.** If a client received event 9 and storage lost it, the new process gives the number 9 to another event, and the client drops that one as a repeat. Nobody sees an error. If you cannot be sure, start with a new `epoch`.

So store each line before you send it. `append()` wakes every sender at once, so to write its result afterwards is too late. Use a second log with the same options, which no sender reads. It gives you the lines first:

```js
const options = { stream: "task-1", epoch: saved.epoch, maxFrames: 2048, maxFrameBytes: 16_384 }
const staged = createReplayBuffer(options) // makes the lines. No client can see it
const log = createReplayBuffer(options) // `resolve` returns this one
staged.restore(saved.lines)
const { frames, droppedBytes } = log.restore(saved.lines)
console.log(`${frames} lines, ${droppedBytes} bytes of a torn last line dropped`)

let written = Promise.resolve()
function append(event, end) {
  const add = target => (end ? target.end(event, end) : target.append(event))
  const { encoded } = add(staged) // one line, or all lines of a value in parts. Throws for a bad event
  staged.truncate(staged.latestCursor().afterSequence) // keep one copy only
  return written = written
    .then(() => saveLines(encoded)) // your storage. Resolves when the lines survive a crash
    .then(() => { add(log) }) // the same bytes, and now the senders send them
}
```

- **Restore every log before the server listens.** For a stream that `resolve` does not know yet, the sender answers `refused`, and that is final: the client stops with `REQUEST_REJECTED`.
- **If `droppedBytes` is not 0, cut that many bytes from the end of your storage** before you write the next line.
- If a write fails, every later `append()` fails with the same error, because the numbers after it depend on it. Start again from storage, or start a new run.
- An event that was stored and not sent is in the log after the restart. The clients get it then, so the producer must not add it again.
- Do not change an event after you gave it to `append()`.
- One write for each event limits the speed. To store several together, collect their `encoded` lines, write once, and then add all of them to `log`.

`restore()` checks the name, the epoch, the order and the parts before it takes anything. It drops a last line without a line feed, and the parts of an unfinished value, and tells you in `droppedBytes`. A failed check throws and leaves the log empty. There is no checksum, so a changed payload that still forms a valid event can pass all checks. The limits of the log still apply, except `maxValueBytes`.

If you have a snapshot and no lines, start after it: `createReplayBuffer({ stream, epoch, after: snapshot.cursor })`. The same warning applies.

## Snapshots, `truncate()` and age

When a stored snapshot covers the events up to a position, free them:

```js
await saveSnapshot("task-1", state, cursor)
log.truncate(cursor.afterSequence)
```

`truncate()` counts as eviction. It stops before a value in parts that the position cuts. A client that still needs an evicted event gets `reason: "evicted"`.

The log has no clock. To forget by age, call `truncate()` from a timer, and remove idle or finished logs from the map behind `resolve`. A later `open` of such a stream is refused.

## Client outbox with a log and a sender

A client that works without a network can queue its actions the same way: a log in the client, and a sender that sends it to the server.

```js
const MAX_ACTIONS = 512
const outbox = createReplayBuffer({ stream: "outbox-1", epoch: sessionEpoch, maxFrames: MAX_ACTIONS })
const uplink = createFairSender({ resolve: name => (name === "outbox-1" ? outbox : undefined) })

// The user acts, online or offline.
function act(action) {
  if (outbox.size >= MAX_ACTIONS) throw new Error("The outbox is full. Save the action somewhere else.")
  outbox.append(action)
}

// After each connect: continue after the last action that the server stored.
function connected(serverPosition) {
  uplink.request({ type: "open", stream: "outbox-1", afterSequence: serverPosition })
}

// The server stored everything up to this position.
function stored(serverPosition) {
  outbox.truncate(serverPosition)
}
```

The check of `size` is necessary. A full log drops its oldest events without an error, and these are the actions that the server does not have. If it happens, the server gets an `expired` notice with `reason: "evicted"`.

## Scheduling and flow control

- **Priority.** `interactive`, then `normal`, then `background`. After 8 turns in which a lower class waited, it gets one turn.
- **Inside a class,** streams take turns by bytes, 16 KiB at a time. A stream that sent a longer line waits until the others caught up.
- **Window.** The client says up to which sequence it has room. Only the highest value counts, so a lost, late or repeated message does no harm.
- **Eviction.** If a log drops events that one slow client still needs, only that stream gets an `expired` notice. The others go on.
- **Heartbeat.** After 15 seconds without a page the sender gives one empty line.

A page is at most 32 KiB, or one line when the line is longer. So set `maxFrameBytes` on each log that can hold large values.

If `onCancel` throws, the error comes out of `request()`. The stream is closed in any case.

## Large values and your own positions

A log with an `epoch` refuses a value above 8 MiB on the wire, with all its parts: `append()` throws `FRAME_BYTE_LIMIT` and changes nothing. A reader with default options would stop at such a value, and again after each new start. Send a reference instead. If you raise `maxBytes` in every reader, raise `maxValueBytes` in the log to the same number. A log without an `epoch` has no such limit, as in 0.1.0.

A value in parts takes one sequence for each part, and about 13 % more bytes for a table (a 5.8 MB table became 6.55 MB). Text with many escapes grows more. A part never cuts a character.

`append(data, cursor)` takes a position of your own. It must grow, and with parts it must also be larger than the sequence before the last part, or `append` throws `INVALID_CURSOR` and changes nothing. If your events are only counted 1, 2, 3, leave the argument out.
