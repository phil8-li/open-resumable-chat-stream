# Open Resumable Chat Stream

Resume NDJSON chat streams after a disconnect. A dependency-free TypeScript reader handles split UTF-8, skips replayed frames, and detects gaps.

[![Tests](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml/badge.svg)](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml) · [MIT License](LICENSE)

## Quickstart

Use Node.js 22 or newer and npm.

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm test
node example.mjs
```

## Read a stream

```js
import { encode, reader } from "./dist/index.js"

const input = reader({ stream: "news", afterSequence: 0 }, String)
const accept = frame => console.log(frame.data)
input.push(encode({ stream: "news", sequence: 1, data: "Hello 🌍" }), accept)
input.finish(accept)
console.log(input.cursor()) // { stream: "news", afterSequence: 1 }
```

## Reconnect and acknowledge asynchronously

`readFrames` accepts an `AsyncIterable<Uint8Array>` such as a successful `fetch` response body. Pass the saved checkpoint into **a new reader per connection**. Ask the server for that same authorized stream after `afterSequence`. Replaying the last acknowledged frame is safe.

```js
import { readFrames } from '@phil8-li/open-resumable-chat-stream'

async function consume(body, saved, signal, deliver, save) {
  for await (const { frame, ack } of readFrames(body, {
    cursor: saved, parse: String, maxQueuedFrames: 1, signal,
  })) {
    await deliver(frame) // use (stream, sequence) as the idempotency key
    await save(ack())    // persist before requesting another frame
  }
}
```

The host owns authorization, replay storage, retries, durable checkpoints and side effects. Start at `{ stream: 'news', afterSequence: 0 }`. `ack()` commits only in memory and returns a fresh checkpoint without mutating the input. A repeated acknowledgement returns that frame's checkpoint; persist in order. Stop on save failure. Breaking before `ack()` or crashing before a successful save causes redelivery from the last durable checkpoint. **Delivery is at least once across crashes**: make effects idempotent or store effects and position in the same transaction.

`readFrames` pulls on demand, retaining the current source chunk rather than eagerly parsing a queue. `maxQueuedFrames` (positive integer, default 1) limits delivered but unacknowledged frames. Acknowledge in order before exiting the loop; requesting another new frame beyond the window fails. Pass `signal` to the transport too: abort interrupts a pending pull but cannot force an arbitrary producer to release resources or cancel application work.

## API and wire format

All exports are available at `@phil8-li/open-resumable-chat-stream`. The `/decoder` and `/sequence` subpaths also work independently.

- `encode({ stream, sequence, cursor?, data })` returns a `Uint8Array` containing one UTF-8 JSON line. Use a nonempty string stream, positive safe integer positions and JSON data. Sequence starts at 1 and advances by one. Optional log cursors can skip forward; when omitted, the effective position is the greater of the prior cursor and the new sequence. Keep the entire returned `{ stream, afterSequence, cursor? }` when reconnecting.
- `reader(initial, parse, maxBytes?, signal?)` exposes `push(bytes, accept)`, `finish(accept)` and `cursor()`. `parse` converts or validates the payload synchronously. `accept` must synchronously return `undefined`; only then does the reader commit. Use `readFrames` for async handlers. Call `finish` only on clean EOF; it accepts a final line without LF. Blank lines are ignored.
- `new ChatNdjsonDecoder(maxBytes?)` yields strict UTF-8 strings via `push` and `finish`. The default limit is 8 MiB per line excluding LF. Drain each generator before reusing the chunk buffer. A break retains unread bytes for the next call. At most two undrained chunk references are accepted; drain before retrying a rejected third push. Bound transport chunk sizes separately.
- `createSequenceState(initial?)` validates and copies a checkpoint. `applySequence(event, state)` returns `false` for replay, `true` for new delivery and changes state only on success. It also supports a stream of unsequenced events, never mixed modes. For deferred commit, apply to a copy and install that copy only after success. On a cursorless stream the effective cursor tracks the sequence. Readers keep the legacy checkpoint shape (no `cursor` field) until an explicit cursor arrives.

## Errors and recovery

| Failure | Recovery |
| --- | --- |
| `IncompleteChatStreamError` (a `ChatProtocolError`): sequence gap | Reconnect from the saved checkpoint or request a fresh snapshot if history expired. |
| `ChatProtocolError`: wrong stream, invalid positions, regression, mixed modes, invalid JSON/UTF-8, oversize frame, bad callback or ack window | Fix producer, configuration or consumer; never skip the bad frame. Discard failed readers and decoders. |
| Abort (`signal.reason`), transport, parser or handler exception | Stop this connection. Retry only as appropriate from durable state, with a fresh signal if aborted. |

## Replay fixture and measurement

From the checkout run `node examples/replay-server.mjs`. Request `http://127.0.0.1:8080/?after=0&drop=3` for three messages and a truncated fourth. Resume with `?after=3` to finish the ten-message synthetic log. No authentication or persistence is provided.

`node bench.mjs` checks all 10,000 messages with seeded random byte splits and 18 simulated reconnects. One Linux/Node 24 run measured 69.14 MiB peak RSS, 7.43 MiB sampled peak heap and 1.36 ms mean recovery (2.61 ms max). These are in-memory fixture results, not network guarantees. See the [handoff](docs/HANDOFF.md), [requirements](docs/REQUIREMENTS.md) and [test guide](docs/TESTING.md).

## License

Released under the [MIT License](LICENSE).
