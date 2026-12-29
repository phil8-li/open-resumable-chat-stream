# Troubleshooting

Find the symptom. First turn on diagnostics: they hold no payload, so you can send them to your logs.

```js
const stream = readResumableFrames(connect, {
  ...longRunning(), cursor, parse,
  onDiagnostic: event => console.debug(event),
})
```

`stream.stats()` has the counters: `reconnects`, `duplicatesSuppressed`, `bufferedBytes`, `recoverableErrors` and more.

| Symptom | Cause | What to do |
| --- | --- | --- |
| The answer is short, and there is no error | Without `completion: "end"`, a clean close means "done" | Use `longRunning()` on the client and `log.end()` on the server. |
| A finished task connects again and again | The server never marks the end, or answers 204, or serves with `replayAfter()` | Call `log.end()`. Serve with `page()` or a sender, which repeat the last line. |
| `CONNECT_TIMEOUT` on a quiet task | The server sends its headers with the first event | Call `res.flushHeaders()` after `writeHead`. |
| `IDLE_TIMEOUT` every 45 seconds | No heartbeat arrives | A sender sends one every 15 seconds. If you write pages yourself, write `"\n"` when it is quiet. Check that no proxy holds small writes back. |
| The interface says "reconnecting" although the connection works | `reconnect_succeeded` waits for the next new event | Use the diagnostic [`connected`](RECOVERY.md#show-the-state-of-the-connection). |
| `append` throws `FRAME_BYTE_LIMIT` | The value is larger than `maxValueBytes`, 8 MiB in a log with an `epoch` | Send a reference to the file, or raise the limit in the log and `maxBytes` in every reader. |
| Events arrive in bursts | Something between server and client buffers or compresses the response | Turn that off for this route. |
| Old and new text are mixed after a server restart | The log has no `epoch`, or a new run uses an old one | Give each run its own. [Rules](SERVER.md#restart-the-server) |
| `ReplayWindowExpiredError` after a short break | The log is too small for the pause: with `maxFrames: 1024`, 100 events a second last 10 seconds | Raise `maxFrames`. Parts count too: 1 MB in lines of 16 KiB takes about 70. Add `onResync`. |
| Clients need a snapshot after each restart of the server | The new process starts a new run | Continue the old one with [`openDurableLog`](SERVER.md#recover-by-itself-opendurablelog). |
| Events repeat after a reconnect | Without `keepDeliveries`, the reader continues after the last `ack()` | Use `longRunning()`, or remove repeats by `(stream, epoch, sequence)`. |
| Events repeat after a restart of the client | They were applied and not stored | Store the state and `cursor` in one write. [`consumeDurable`](RECOVERY.md#survive-a-crash-consumedurable) does it. |
| One stream stops, the others go on | Its events are not acknowledged. `stats(stream).state` is `parked` | Call `ack()` for each event, in order. |
| All streams stop when one reader stops | A multiplexer without `isolate` | Set `isolate: true`, or use a session. |
| A chat event waits behind a large result | The result is one line, or it has the same priority | Set `maxFrameBytes: 16_384` on its log, and open the chat as `interactive`. |
| A large value fails with `QUEUE_BYTE_LIMIT` | `maxQueuedBytes` is less than twice the value | Raise it. [Why](MULTIPLEXING.md#memory) |
| `QUEUE_FRAME_LIMIT` on the second `next()` | The default is one open event | Call `ack()` first, or set `maxQueuedFrames` and `backpressure: "wait"`. |
| `INVALID_FRAME` on a client that worked yesterday | A reader of 0.1.0 gets a part or a notice | [Update the readers first](MIGRATION.md#upgrade). |
| `INVALID_CHUNK` | The source gives strings, `ArrayBuffer` or SSE objects | `fromMessages`, `fromSse`, or encode the text. |
| `INVALID_ACK` after a break | The event belongs to an old connection | Use `keepDeliveries`, and store `delivery.cursor`, not the result of a late `ack()`. |
| `cursor` is missing in a copied delivery | It is a getter, and `{ ...delivery }` does not copy it | Read `delivery.cursor`. |
| Installation works, but an import fails | An old Node.js version, or an internal path | The package has ES modules only. Use an entry from [API.md](API.md). |
| `error.http` or `error.http.message` is missing on an HTTP error | `errorDetails` is off by default, or the response was HTML, broken JSON, binary, or an unsupported `Content-Type` | Pass `errorDetails: true` to `fetchFrames`, inspect `error.http.body`, and fall back to a generic text when `message` is absent. |

Cannot find it? [All error codes](LIMITS.md#errors). For a bug report, `node stress.mjs --emit-repro <file>` shows how a small case with raw bytes looks; a failing test with [`createMemoryTransport`](API.md#transport) is even better.
