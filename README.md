# Open Resumable Chat Stream

Open Resumable Chat Stream (`v0.2.1`, active 0.x release) by [Phil Li (Haoyang Li)](https://www.haoyangli.com) ([`@phil8-li`](https://github.com/phil8-li)) carries the events of long AI tasks to your interface, and continues after every break. Many tasks share one connection, and none holds back another. A TypeScript library for servers and browsers, without dependencies.

[![Tests](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml/badge.svg)](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml) · [Demo](https://phil8-li.github.io/open-resumable-chat-stream/) · [Compare](https://phil8-li.github.io/open-resumable-chat-stream/compare/) · [Setup guide](https://phil8-li.github.io/open-resumable-chat-stream/setup.md) · [Agent index](https://phil8-li.github.io/open-resumable-chat-stream/llms.txt) · [MIT License](LICENSE)

## Who is it for?

You stream answers, tool calls or progress of tasks that take seconds or hours. Connections drop, servers restart, and several agents work at the same time.

| It does | It does not do |
| --- | --- |
| Continues from the saved cursor after a break, a silent connection or a restart. An unsaved event can repeat. | Store your data. You bring the store; `openDurableLog` and `consumeDurable` say when and in which order. |
| Says when the history is gone, so that you load a snapshot | Authorize. `resolve(stream)` asks you. |
| Shows a short stream as interrupted, never as finished | Share a log between server processes. A log is in memory. |
| Carries many streams on one connection. A stopped reader or a 5 MB result delays nobody. | Merge edits of several people |
| Limits every buffer, and gives every error a code | Promise that an effect outside your saved state happens only one time. Delivery is at least once. |

If you only need notifications from a server to a browser, `EventSource` is simpler. If several services read a durable log, use a message broker.

## Install

The package is not on the npm registry. Install one commit from GitHub. You need Node.js 22 or newer, or a browser with ES modules.

```sh
npm install https://codeload.github.com/phil8-li/open-resumable-chat-stream/tar.gz/4f89cb235c0fb94fb821bf3cb3652a76b9d20f4e
```

## Quick start

Save this as `quickstart.mjs` and run `node quickstart.mjs`. A server writes a sentence, the connection breaks in the middle, and the client continues. To try the library in a browser first without cloning, open the [standalone browser demo](https://phil8-li.github.io/open-resumable-chat-stream/examples/browser-readable-stream.html) (or in a clone run `node site/serve.mjs --root .` and open [examples/browser-readable-stream.html](examples/browser-readable-stream.html) over `http://127.0.0.1:4321/examples/browser-readable-stream.html`).

```js
import { createServer } from "node:http"
import { pipeline } from "node:stream/promises"
import {
  createFairSender, createReplayBuffer, fetchFrames, longRunning, parseStreamRequest, readResumableFrames,
} from "@phil8-li/open-resumable-chat-stream"

// Server. One log for each task: `epoch` names this run, and `end()` marks the last event.
const log = createReplayBuffer({ stream: "task-1", epoch: "run-1", maxFrameBytes: 16_384 })
const words = "Every event arrives, also when the connection breaks.".split(" ")
const writing = setInterval(() => {
  const word = words.shift()
  if (words.length > 0) return log.append(word)
  log.end(word)
  clearInterval(writing)
}, 200)

let connections = 0
const server = createServer((req, res) => {
  const query = new URL(req.url, "http://localhost").searchParams
  const sender = createFairSender({
    // WARNING: `() => log` lets everyone who reaches this port read the stream. Check the user of `req` here,
    // and return undefined to refuse.
    resolve: () => log,
    closeWhenDone: true,
  })
  try {
    sender.request(parseStreamRequest({
      type: "open", stream: "task-1", afterSequence: Number(query.get("after")), epoch: query.get("epoch") ?? undefined,
    }))
  } catch {
    return res.writeHead(400).end()
  }
  res.writeHead(200, { "content-type": "application/x-ndjson" }).flushHeaders()
  res.on("close", () => sender.close())
  pipeline(sender, res).catch(() => {}) // a client that leaves does not stop the task
  if (++connections === 1) setTimeout(() => res.destroy(), 500) // the network breaks once
})
await new Promise(ready => server.listen(0, "127.0.0.1", ready))

// Client. It reconnects by itself and continues after the last event that it received.
const connect = fetchFrames({
  request: ({ afterSequence, epoch }) => ({
    url: `http://127.0.0.1:${server.address().port}/?${new URLSearchParams({ after: afterSequence, ...(epoch && { epoch }) })}`,
  }),
})
const stream = readResumableFrames(connect, {
  ...longRunning(),
  cursor: { stream: "task-1", afterSequence: 0 }, // or the cursor that you saved
  parse: String, // validate your events here
})
for await (const { frame, cursor, ack } of stream) {
  console.log(cursor.afterSequence, frame.data) // here: save your state and `cursor` in one write, and wait for it
  ack() // only frees the place in the queue. It saves nothing, so call it after the save
}
console.log(`${stream.ended()} after ${connections} connections`)
server.close()
```

It prints:

```text
1 Every
2 event
3 arrives,
4 also
5 when
6 the
7 connection
8 breaks.
completed after 2 connections
```

Next: [save the state and survive a crash](docs/RECOVERY.md#survive-a-crash-consumedurable), or [many streams over one connection](docs/MULTIPLEXING.md#session) with its [server](docs/SERVER.md#quick-start).

## Concepts

| Word | Meaning |
| --- | --- |
| **Stream** | The events of one task, with a name |
| **Sequence** | The number of an event: 1, 2, 3, without a gap |
| **Epoch** | The name of one run of a task. A server that starts again uses a new one, so that nobody mixes two runs. |
| **End** | A mark on the last event: `completed`, `failed` or `cancelled` |
| **Cursor** | "I have everything up to here." Plain JSON that you store |
| **Ack** | You are done with an event. Its place in the queue is free. Nothing is saved. |
| **Log** | The last events of a stream on the server, with a limit |
| **Sender** | Picks for one connection what goes next: fair, with priorities |
| **Snapshot** | The state from your storage when the log does not go back far enough |

## Limits

- A log keeps 1,024 lines, in memory. A client that was away for longer needs a snapshot.
- One event is at most 8 MiB. Send files as references.
- `longRunning()` gives up after 60 minutes without one byte.
- Without `longRunning()` and `isolate`, the defaults are those of version 0.1.0: three reconnects, and a clean close means "done".
- Tested on Node.js 22, 24 and 26 on macOS. Checked once on Linux with Playwright builds of Chromium, Firefox and WebKit. Not tested: Safari, phones, real networks. [Details](docs/COMPATIBILITY.md)

[All limits and error codes](docs/LIMITS.md)

## Examples

Each one is a program in a clone. It checks its own result.

| Command | Shows |
| --- | --- |
| `node examples/multi-agent.mjs` | Three agents on one connection: text, a table of 1 MB, a stop by the user, one break |
| `node examples/display-confirmed.mjs` | The position moves only after your display worked |
| `node examples/http-errors.mjs` | What a refused request says, without HTML pages |
| `node examples/file-durable-recovery.mjs` | A server that dies and continues the same run from files |
| `node examples/node-async-consumer.mjs` | State in a file that survives a crash, a snapshot, a cancel |
| `node examples/browser-readable-stream.mjs` | Only Web APIs: cut characters, a reconnect, a slow consumer |
| `node site/serve.mjs --root .` → [examples/browser-readable-stream.html](examples/browser-readable-stream.html) | Open-and-view browser page ([live demo](https://phil8-li.github.io/open-resumable-chat-stream/examples/browser-readable-stream.html)): live Web Streams, network drops, slow-store backpressure, and `AbortController` resume |
| `node examples/task-server.mjs --self-test` | An HTTP server for several tasks. Without the option it listens on port 8081. |
| `node examples/reply-profile/check.mjs` | Recorded chat replies, including a break, a stop and a withdrawal |
| `sh examples/reply-profile/swift/run-tests.sh` | [Swift Concurrency reader](examples/reply-profile/swift/README.md) for the same reply recordings, zero dependencies, checked across every byte split and 100,000 random cuts |

## Documentation

| Read this | For |
| --- | --- |
| [Recovery](docs/RECOVERY.md) | One stream: retry, silence, snapshots, crashes |
| [Many streams](docs/MULTIPLEXING.md) | Sessions and the multiplexer |
| [Server](docs/SERVER.md) | Logs, senders, restarts, an outbox |
| [Transports](docs/TRANSPORTS.md), [events](docs/EVENTS.md) | HTTP, SSE, WebSocket, message ports, and typed events |
| [A chat reply profile](examples/reply-profile/README.md) | How to show a draft, resume it and replace it with the final answer |
| [API](docs/API.md) | Every public name |
| [Limits and errors](docs/LIMITS.md), [troubleshooting](docs/TROUBLESHOOTING.md) | What to do when something stops |
| [Migration](docs/MIGRATION.md), [changelog](CHANGELOG.md), [compatibility](docs/COMPATIBILITY.md) | Upgrade from 0.1.0, and go back |
| [Architecture](docs/ARCHITECTURE.md), [performance](docs/PERFORMANCE.md), [testing](docs/TESTING.md) | How it works and how it was measured |
| [Contributing](CONTRIBUTING.md), [agent guide](AGENTS.md), [handoff](docs/HANDOFF.md), [requirements](docs/REQUIREMENTS.md), [roadmap](docs/ROADMAP.md) | Work on the package |
