# Agent Setup Runbook — Open Resumable Chat Stream

Canonical URL: https://phil8-li.github.io/open-resumable-chat-stream/setup.md
Package: `@phil8-li/open-resumable-chat-stream` (v0.1.0, MIT)
Repository: https://github.com/phil8-li/open-resumable-chat-stream

## Prerequisites

- Node.js 22+ (Node 24 recommended; CI tests on Node 24)
- npm (compatible with `package-lock.json`)
- Modern ES-module browser if using `./dist/index.js` client-side

## Step 1: Install the package

Install directly from GitHub:

```sh
npm install github:phil8-li/open-resumable-chat-stream
```

Or clone the repository for local development and full test/benchmark verification:

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
```

## Step 2: Verify build, types, tests, and packaging

Run these exact verification commands from the repository root:

```sh
npm run build && npm run typecheck && npm test
node example.mjs
node bench.mjs
npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

Expected results:
- `npm run typecheck`: 0 errors
- `npm test`: 36 passing tests, 0 failures
- `sh test-pack.sh`: offline tarball install passes strict NodeNext typechecks and runtime checks for root, `/decoder`, `/sequence`, `/replay`, and `/multiplexer`

## Step 3: Minimal host integration (resumable async reader)

```js
import { readResumableFrames } from "@phil8-li/open-resumable-chat-stream";

export async function consumeChat(savedCursor, signal, deliver, saveCursor) {
  const stream = readResumableFrames(
    async (cursor, abortSignal) => {
      const res = await fetch(`/stream?stream=${encodeURIComponent(cursor.stream)}&after=${cursor.afterSequence}`, {
        signal: abortSignal,
      });
      if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
      return res.body;
    },
    {
      cursor: savedCursor,
      parse: String,
      maxQueuedFrames: 1,
      maxQueuedBytes: 64 * 1024,
      maxReconnects: 3,
      backoffMs: (attempt) => attempt * 250,
      signal,
    },
  );

  for await (const { frame, ack } of stream) {
    await deliver(frame); // Use (frame.stream, frame.sequence) as idempotency key
    await saveCursor(ack()); // Persist returned checkpoint before pulling next frame
  }
}
```

## Step 4: Server-side bounded replay buffer and multiplexing

```js
import { createReplayBuffer } from "@phil8-li/open-resumable-chat-stream/replay";
import { createStreamMultiplexer } from "@phil8-li/open-resumable-chat-stream/multiplexer";

const ring = createReplayBuffer({ stream: "room-1", maxFrames: 1024 });
const entry = ring.append("Hello 🌍", 10);
const replay = ring.replayAfter(0); // { frames, encoded, gap: false, earliestSequence: 1, latestSequence: 1 }

const mux = createStreamMultiplexer({ parse: String, maxStreams: 128 });
mux.push(entry.encoded, (delivery) => {
  delivery.ack();
});
```

## Failure handling checklist

1. **`IncompleteChatStreamError`**: reconnect from the last saved checkpoint. If server `replayAfter()` reports `gap: true`, request a full state snapshot before resuming.
2. **`ChatProtocolError`**: do not retry blindly on the same reader or decoder; discard the failed instance and inspect producer framing, UTF-8 encoding, or cursor monotonicity.
3. **Crash before `ack()`**: expect redelivery of the uncommitted frame on the next connection. Always make delivery effects idempotent keyed by `(stream, sequence)`.
4. **Aborted pull**: pass the same `AbortSignal` to both `fetch` and `readFrames`/`readResumableFrames`, and create a fresh `AbortController` before retrying.
