# Agent Setup Runbook — Open Resumable Chat Stream

Canonical URL: https://phil8-li.github.io/open-resumable-chat-stream/setup.md
Package: `@phil8-li/open-resumable-chat-stream` (v0.2.1, MIT)
Repository: https://github.com/phil8-li/open-resumable-chat-stream

## You need

- Node.js 22 or newer, and npm
- For a client in the browser: ES modules

## Step 1: Install

The package is not on the npm registry. Install one commit:

```sh
npm install https://codeload.github.com/phil8-li/open-resumable-chat-stream/tar.gz/4f89cb235c0fb94fb821bf3cb3652a76b9d20f4e
```

## Step 2: Check the installation

Run the quick start of the [README](https://github.com/phil8-li/open-resumable-chat-stream/blob/main/README.md). It prints eight words over two connections and ends with "completed after 2 connections".

## Step 3: Client

One stream, with a state that survives a crash:

```js
import { consumeDurable, fetchFrames, longRunning } from "@phil8-li/open-resumable-chat-stream"

export function follow(task, store, signal) {
  return consumeDurable({
    ...longRunning(),
    stream: task,
    connect: fetchFrames({
      request: ({ stream, afterSequence, epoch }) => ({
        url: `/stream?${new URLSearchParams({ stream, after: afterSequence, ...(epoch && { epoch }) })}`,
      }),
    }),
    parse: value => value, // validate your events here
    store, // load(stream) and save(stream, checkpoint): one atomic write
    initial: () => [],
    apply: (events, { data }) => [...events, data],
    signal,
  })
}
```

Add `snapshot` when the server can lose history. Many streams over one connection: https://github.com/phil8-li/open-resumable-chat-stream/blob/main/docs/MULTIPLEXING.md

## Step 4: Server

```js
import { pipeline } from "node:stream/promises"
import { createFairSender, createReplayBuffer, parseStreamRequest } from "@phil8-li/open-resumable-chat-stream"

export const logs = new Map()

export function startTask(stream) {
  const log = createReplayBuffer({ stream, epoch: crypto.randomUUID(), maxFrameBytes: 16_384 })
  logs.set(stream, log)
  return log // log.append(event) for each event, log.end(event) for the last one
}

// GET /stream?stream=<name>&after=<sequence>&epoch=<epoch>
export async function serve(req, res) {
  const query = new URL(req.url, "http://localhost").searchParams
  const sender = createFairSender({
    // WARNING: `stream => logs.get(stream)` lets everyone who reaches this route read any stream.
    // Check the user of `req` here, and return undefined to refuse.
    resolve: stream => logs.get(stream),
    closeWhenDone: true,
  })
  try {
    sender.request(parseStreamRequest({
      type: "open", stream: query.get("stream"), afterSequence: Number(query.get("after")), epoch: query.get("epoch") ?? undefined,
    }))
  } catch {
    return res.writeHead(400).end()
  }
  res.writeHead(200, { "content-type": "application/x-ndjson" }).flushHeaders()
  res.on("close", () => sender.close())
  await pipeline(sender, res).catch(() => {}) // a client that leaves does not stop the task
}
```

## Rules

1. Every run has a new `epoch`, and the last event goes through `log.end()`. Without them a restart is invisible, and a short stream cannot be told from a finished one.
2. Store the state and the cursor in one write.
3. Effects outside that state can happen twice. Use `(stream, epoch, sequence)` as the idempotency key.
4. On an error, read `classifyStreamError(error).kind`. Codes and actions: https://github.com/phil8-li/open-resumable-chat-stream/blob/main/docs/LIMITS.md
5. If something does not work: https://github.com/phil8-li/open-resumable-chat-stream/blob/main/docs/TROUBLESHOOTING.md

## Work on the package itself

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm run typecheck
npm test
npm run test:integration
```

Expected: 0 type errors, 415 tests pass, and the packed archive works in an empty project. Then read https://github.com/phil8-li/open-resumable-chat-stream/blob/main/AGENTS.md
