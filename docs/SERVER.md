# Server guide: shared replay logs and fair sending

A server keeps one bounded `ReplayBuffer` per stream and creates one `FairSender` per client connection.
The sender holds only a sequence position, a flow-control limit, and a priority per stream. It holds no payload bytes.
When the socket is ready for bytes, the sender copies one page directly from the shared logs.

## Contract and ownership

- **Authorization**: `FairSenderOptions.resolve(stream)` owns authorization. Return `undefined` to refuse a stream with a `refused` notice.
- **Persistence and snapshots**: the host owns durable storage and snapshot generation. The log holds retained NDJSON wire bytes in memory.
- **Cancellation**: `detach` only stops sending on one connection. The producer keeps running. Only `cancel` calls `onCancel(stream)` once; the producer decides whether to stop and should close the log with `log.end(data, "cancelled")`.
- **Delivery guarantee**: at-least-once delivery across disconnects and restarts. Use `(stream, epoch, sequence)` as the idempotency key.
- **Payload-free diagnostics**: `stats()` and error messages never contain payload text or untrusted request input.

## Quick start

Create a log with a run identity (`epoch`) and a line size limit (`maxFrameBytes`) so large tool results split into parts instead of blocking interactive text:

```js
import { createServer } from "node:http"
import { once } from "node:events"
import { createReplayBuffer } from "@phil8-li/open-resumable-chat-stream/replay"
import { createFairSender, parseStreamRequest } from "@phil8-li/open-resumable-chat-stream/sender"

const logs = new Map()
const chat = createReplayBuffer({
  stream: "chat-1",
  epoch: "run-2026-01",
  maxFrames: 1024,
  maxFrameBytes: 16_384,
})
logs.set("chat-1", chat)

chat.append({ type: "text.delta", text: "Working on it." })
chat.end({ type: "final", text: "Done." }, "completed")

const server = createServer(async (req, res) => {
  const sender = createFairSender({
    resolve: stream => logs.get(stream),
    onCancel: stream => {
      const log = logs.get(stream)
      if (log && !log.ended) log.end({ type: "cancelled" }, "cancelled")
    },
  })
  sender.request(parseStreamRequest({ type: "open", stream: "chat-1", afterSequence: 0, priority: "interactive" }))
  res.writeHead(200, { "content-type": "application/x-ndjson" })
  res.on("close", () => sender.close())
  for await (const page of sender) {
    if (!res.write(page)) await once(res, "drain")
  }
  res.end()
})
```

See `examples/task-server.mjs` for a complete loopback HTTP example with `POST /open`, `POST /request?link=`, and `GET /stream?after=&epoch=`.

### WebSocket hosts

A WebSocket server connects `FairSender` in three lines:

```js
ws.on("message", raw => sender.request(parseStreamRequest(JSON.parse(String(raw)))))
ws.on("close", () => sender.close())
for await (const page of sender) ws.send(page)
```

## Trap: `page()` vs `replayAfter()` on ended logs

When a log has ended via `log.end(...)`, a client that reconnects at the exact final sequence needs to learn that the stream ended:

- `log.page(latestSequence)` repeats the last line (or the last part of a split final value). A compliant reader drops the duplicate payload and records `end`.
- `log.replayAfter(latestSequence)` returns `{ frames: [], encoded: [], gap: false }` so existing 0.1.0 callers see unchanged behavior.

A server that uses `end()` must serve clients with `page()` or `createFairSender`, not `replayAfter()`.

## Restart with `after` or `restore`

Without an `epoch`, a restarted process starts counting from sequence `1` again. A reconnecting client with cursor `3` would silently splice events `4, 5, 6` from the new run onto `1, 2, 3` of the old run.

Give every fresh run a unique `epoch` (1 to 64 characters of `A-Z a-z 0-9 . _ : -`). Any client carrying a cursor from a previous `epoch` receives `gap: true` with `reason: "epoch"` (or an `expired` notice from `FairSender`), prompting it to load a fresh snapshot.

To resume the same run after a process restart:

- **With a stored log file**: create an empty `ReplayBuffer` with the same `stream` and `epoch`, then call `log.restore(storedBytes)`.
  `restore()` validates stream name, epoch, unbroken sequence order, cursors, and part integrity before inserting anything.
  A trailing line without LF is treated as a torn write and dropped; any trailing parts of an incomplete split value are dropped too. Both are reported in `droppedBytes`. Any other corruption throws and leaves the log empty.
  Buffer limits (`maxFrames`, `maxBytes`) apply during restore; oldest complete values are evicted.
- **With only a durable snapshot and cursor**: create the buffer with `after: savedCursor` and the same `epoch`. The next `append()` receives `afterSequence + 1` and continues the monotonic log cursor. History at or before `after` counts as evicted.

```js
const log = createReplayBuffer({ stream: "task-1", epoch: saved.epoch, maxFrames: 2048 })
const { frames, droppedBytes } = log.restore(fileBytes)
// Or, when starting after a durable snapshot with no retained tail:
const resumed = createReplayBuffer({ stream: "task-1", epoch: saved.epoch, after: saved.cursor })
```

## Snapshot and `truncate()`

After persisting a durable snapshot covering sequences up to `through`, call `log.truncate(through)` to release retained memory immediately:

```js
await saveSnapshot(stream, state, cursor)
const evicted = log.truncate(cursor.afterSequence)
```

`truncate(through)` counts as eviction, never advances past `latestSequence`, and stops before a multi-part value if `through` lands in the middle of its parts so no reader can resume mid-value.

## Expiry by a host timer

The log does not expire entries by wall-clock age. A host enforces retention policy with a timer:

- Trim old frames on active streams by calling `log.truncate(seq)` once a snapshot or age watermark passes `seq`.
- Retire idle or finished streams by deleting them from the map behind `resolve`. Any subsequent `open` receives a `refused` notice.

## Client outbox with a log and a sender

A local-first client that needs a resumable outbound queue does not need a separate outbox type.
Append outgoing user actions to a local `ReplayBuffer` (with `epoch` and optional `restore()` from local storage) and drain it to the server through a `FairSender`:

```js
const outbox = createReplayBuffer({ stream: "outbox-1", epoch: sessionEpoch, maxFrames: 512 })
const uplink = createFairSender({ resolve: name => (name === "outbox-1" ? outbox : undefined) })
uplink.request({ type: "open", stream: "outbox-1", afterSequence: serverAckedSeq })

// When the user acts (online or offline):
outbox.append({ type: "ui.patch", baseRevision: 4, author: "user", patch })

// On reconnect, move the send position to the server's last durable sequence:
uplink.request({ type: "open", stream: "outbox-1", afterSequence: serverAckedSeq })

// Once the server acknowledges sequence N durably, reclaim space:
outbox.truncate(serverAckedSeq)
```

## Scheduling, flow control, and limits

`FairSender` schedules streams lazily when `take()` runs:

- **Priority tiers**: `interactive`, `normal` (default), `background`. The highest non-empty tier runs first.
- **Anti-starvation**: after 8 turns in which a lower ready tier waited, that lower tier receives one turn.
- **Within a tier**: deficit round robin with a 16 KiB quantum. Every turn is O(1) in the number of streams.
- **Flow control**: `window` sets an absolute sequence limit `through = max(through, new)`. Lost, repeated, or out-of-order `window` messages are harmless.
- **Eviction isolation**: if one log evicts lines past a slow stream's position, `FairSender` emits an `expired` notice for that stream only and keeps serving all sibling streams.

| Limit | Default | At the limit |
| --- | --- | --- |
| `ReplayBuffer.maxFrames` | `1024` | Oldest complete value evicted; if one append's parts exceed `maxFrames`, throws `FRAME_BYTE_LIMIT` atomically |
| `ReplayBuffer.maxBytes` | off | Oldest complete values evicted; if one append exceeds `maxBytes`, throws `FRAME_BYTE_LIMIT` atomically |
| `ReplayBuffer.maxFrameBytes` | off (minimum `1024`; `16_384` recommended) | Value is cut into part lines, one sequence per part |
| `FairSender.maxStreams` | `1024` | Extra `open` receives a `refused` notice |
| `FairSender.pageBytes` | `32_768` | Next `take()` continues; a single line larger than `pageBytes` is still sent whole |
| `FairSender.heartbeatMs` | `15_000` (`0` disables) | Yields one `\n` heartbeat byte after silence |
| `parseStreamRequest` stream name | `1..1024` chars | Throws `ChatProtocolError` (`INVALID_FRAME`) without echoing the input |

### Multi-part wire overhead

When `maxFrameBytes` splits a large value, the JSON text of `data` is quoted inside each part's `"text"` string field.
For JSON tables with many quoted keys and string cells, expect about 13% more wire bytes than a single unsplit line (measured at 1.128x for a 5.8 MB table cut at 16,384 bytes).
Each part line is guaranteed to fit within `maxFrameBytes` UTF-8 bytes including envelope, escapes, and LF, and cuts never split a UTF-16 surrogate pair.

## Rollout and rollback order

1. Deploy readers that understand `epoch`, `end`, parts, and notices.
2. Turn on `epoch` and `end()` on servers, serving clients through `page()` or `FairSender`.
3. Enable `maxFrameBytes` on logs carrying large payloads.

Rollback reverses the order: disable `maxFrameBytes`, then stop sending `end()` / `epoch`.
A 0.1.0 reader ignores `epoch` and `end` on single-line event frames, and fails closed with `INVALID_FRAME` on part frames and notices.
