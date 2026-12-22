# Open Resumable Chat Stream

Resume NDJSON chat streams after a disconnect. A dependency-free MIT TypeScript reader by Haoyang (Phil) Li (`phil8-li`) handles split UTF-8, skips replayed frames, detects gaps, buffers replay windows in O(1), demultiplexes concurrent streams, and reconnects from the last acknowledged cursor.

[![Tests](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml/badge.svg)](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml) · [Live Demo & Docs](https://phil8-li.github.io/open-resumable-chat-stream/) · [Compare](https://phil8-li.github.io/open-resumable-chat-stream/compare/) · [Agent Setup (`setup.md`)](https://phil8-li.github.io/open-resumable-chat-stream/setup.md) · [`llms.txt`](https://phil8-li.github.io/open-resumable-chat-stream/llms.txt) · [MIT License](LICENSE)

## Who is it for?

Teams streaming chat tokens, tool-call events, or incremental responses over HTTP `fetch` or custom byte transports who want zero runtime dependencies, strict UTF-8 framing across arbitrary chunk splits, crash-safe `ack()` cursor commits, O(1) bounded replay buffers, and N-stream demultiplexing without handing auth, storage, or transport ownership to a framework.

## Quickstart

Use Node.js 22 or newer and npm (CI runs Node 24).

Install directly from GitHub:

```sh
npm install github:phil8-li/open-resumable-chat-stream
```

Or clone and run all 36 tests locally:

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
  const stream = readFrames(body, {
    cursor: saved, parse: String, maxQueuedFrames: 1, maxQueuedBytes: 64 * 1024, signal,
  })
  for await (const { frame, ack } of stream) {
    await deliver(frame) // use (stream, sequence) as the idempotency key
    await save(ack())    // persist before requesting another frame
  }
  console.log(stream.stats())
}
```

For host-driven automatic reconnects without surrendering auth, storage, or transport ownership, use `readResumableFrames`:

```js
import { readResumableFrames } from '@phil8-li/open-resumable-chat-stream'

const stream = readResumableFrames(
  async (cursor, signal) => {
    const res = await fetch(`/stream?after=${cursor.afterSequence}`, { signal })
    return res.body
  },
  {
    cursor: saved,
    parse: String,
    maxReconnects: 3,
    backoffMs: attempt => attempt * 250,
    signal,
  },
)
for await (const { frame, ack } of stream) {
  await deliver(frame)
  await save(ack())
}
```

The host owns authorization, replay storage, retries, durable checkpoints and side effects. Start at `{ stream: 'news', afterSequence: 0 }`. `ack()` commits only in memory and returns a fresh checkpoint without mutating the input. A repeated acknowledgement returns that frame's checkpoint; persist in order. Stop on save failure. Breaking before `ack()` or crashing before a successful save causes redelivery from the last durable checkpoint. **Delivery is at least once across crashes**: make effects idempotent or store effects and position in the same transaction.

`readFrames` pulls on demand, retaining the current source chunk rather than eagerly parsing a queue. `maxQueuedFrames` (positive integer, default 1) and optional `maxQueuedBytes` limit delivered but unacknowledged frames. Acknowledge in order before exiting the loop; requesting another new frame beyond either window fails. Pass `signal` to the transport too: abort interrupts a pending pull or reconnect backoff but cannot force an arbitrary producer to release resources or cancel application work.

## Bounded replay buffer and stream multiplexing

- **O(1) bounded replay log** (`createReplayBuffer` / `@phil8-li/open-resumable-chat-stream/replay`): retains up to `maxFrames` (default 1024) and optional `maxBytes` of pre-encoded NDJSON frames in a circular ring buffer. `replayAfter(afterSequence)` returns exact retained frames or sets `gap: true` when requested history has been evicted (`evictedBefore()`).
- **N-stream demultiplexer** (`createStreamMultiplexer` / `@phil8-li/open-resumable-chat-stream/multiplexer`): routes interleaved NDJSON frames across concurrent streams in O(1) with isolated cursors, bounded per-stream queues (`maxStreams`, `maxQueuedFramesPerStream`, `maxQueuedBytesPerStream`), optional strict allowlisting (`allowDynamicStreams: false`), and per-stream `ack()` / `stats()`.

## API and wire format

All exports are available at `@phil8-li/open-resumable-chat-stream`. The `/decoder`, `/sequence`, `/replay`, and `/multiplexer` subpaths also work independently.

- `encode({ stream, sequence, cursor?, data })` returns a `Uint8Array` containing one UTF-8 JSON line. `encodeBatch(frames)` encodes an iterable of frames into one contiguous `Uint8Array`. Use a nonempty string stream, positive safe integer positions and JSON-serializable data. Sequence starts at 1 and advances by one. Optional log cursors can skip forward; when omitted, the effective position is the greater of the prior cursor and the new sequence. Keep the entire returned `{ stream, afterSequence, cursor? }` when reconnecting.
- `reader(initial, parse, maxBytes?, signal?)` exposes `push(bytes, accept)`, `finish(accept)`, `cursor()`, and `stats()`. `parse` converts or validates the payload synchronously. `accept` must synchronously return `undefined`; only then does the reader commit. Use `readFrames` for async handlers. Call `finish` only on clean EOF; it accepts a final line without LF. Blank lines are ignored.
- `readFrames(source, options)` and `readResumableFrames(connect, options)` return an `AsyncGenerator<{ frame, ack }>` with a payload-free `stats()` method (`framesDelivered`, `duplicatesSuppressed`, `bytesDecoded`, `bufferedBytes`, `queuedFrames`, `queuedBytes`, `peakQueuedFrames`, `peakQueuedBytes`, `reconnects`).
- `new ChatNdjsonDecoder(maxBytes?, maxPendingBytes?)` yields strict UTF-8 strings via `push` / `finish`, non-generator `pushEach` / `finishEach`, and zero-generator `enqueue` / `nextLine`. The default limit is 8 MiB per line excluding LF. Drain each generator before reusing the chunk buffer. A break retains unread bytes for the next call. At most two undrained chunk references are accepted by default, with optional byte budgeting via `maxPendingBytes`.
- `createSequenceState(initial?)`, `applySequence(event, state)`, and `checkNextSequence(sequence, cursor, lastSequence, lastCursor)` validate ordered replay atomically. `applySequence` also supports a stream of unsequenced events, never mixed modes. Readers keep the legacy checkpoint shape (no `cursor` field) until an explicit cursor arrives.
- `createReplayBuffer({ stream, maxFrames?, maxBytes? })` retains private wire bytes and returns detached frame snapshots and byte copies via `append(data, cursor?)` and `replayAfter(afterSequence)`, plus `latestCursor()`, `evictedBefore()`, `size`, and `stats()`.
- `createStreamMultiplexer(options)` exposes `register(cursor)`, `unregister(stream)`, `cursor(stream)`, `cursors()`, `push(bytes, onFrame?)`, `finish(onFrame?)`, `drain(stream)`, `ack(stream, sequence?)`, `close()`, and `stats(stream?)`.

## Errors and recovery

| Failure | Recovery |
| --- | --- |
| `IncompleteChatStreamError` (a `ChatProtocolError`): sequence gap | Reconnect from the saved checkpoint or request a fresh snapshot if history expired. |
| `ChatProtocolError`: wrong stream, invalid positions, regression, mixed modes, invalid JSON/UTF-8, oversize frame, bad callback, stream limit or ack window | Fix producer, configuration or consumer; never skip the bad frame. Discard failed readers and decoders. |
| Abort (`signal.reason`), transport, parser or handler exception | Stop this connection. Retry only as appropriate from durable state, with a fresh signal if aborted. `readResumableFrames` never retries protocol, parser, or abort errors by default. |

## Replay fixture and measurement

From the checkout run `node examples/replay-server.mjs`. Request `http://127.0.0.1:8080/?after=0&drop=3` for three messages and a truncated fourth. Resume with `?after=3` to finish the ten-message synthetic log. No authentication or persistence is provided.

`node bench.mjs` measures three reproducible in-memory workloads (pass `--baseline <path>` for before-vs-after comparison):

- **10,000-frame random splits + 18 reconnects**: 59.02 ms elapsed vs 60.85 ms baseline (**1.03x**, or 52.03 ms / **1.17x** with `encodeBatch`), cutting mean recovery latency from 1.41 ms to 1.33 ms (0.74 ms batched) and sampled peak heap from 15.61 MiB to 10.68 MiB.
- **200,000-frame high-throughput pipeline (16.16 MiB wire)**: `encode()` **1.10x** faster (586k frames/s, returning exact standalone `Uint8Array` buffers), `encodeBatch()` **2.07x** faster (1.10M frames/s), `ChatNdjsonDecoder` 16 KiB chunks **3.45x** faster (5.60M frames/s), random ~125 B splits **1.51x** faster (1.95M frames/s), `reader()` 16 KiB chunks **2.09x** faster (1.44M frames/s).
- **100 concurrent multiplexed streams × 1,000 frames (100,000 total frames)**: 94.42 ms (**1.06M frames/s**), `peakQueuedFrames: 1`.

These are in-memory Linux/Node 24 fixture results, not network guarantees. See the [handoff](docs/HANDOFF.md), [requirements](docs/REQUIREMENTS.md) and [test guide](docs/TESTING.md).

## License

Released under the [MIT License](LICENSE).
