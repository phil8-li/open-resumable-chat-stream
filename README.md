# Open Resumable Chat Stream

Resume NDJSON chat streams after a disconnect. A dependency-free MIT TypeScript reader by Haoyang (Phil) Li (`phil8-li`) handles split UTF-8, skips replayed frames, detects gaps and expired replay windows, applies optional pull-based backpressure, buffers replay windows in O(1), demultiplexes concurrent streams with isolated cancellation, and reconnects from the last acknowledged cursor.

[![Tests](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml/badge.svg)](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml) · [Live Demo & Docs](https://phil8-li.github.io/open-resumable-chat-stream/) · [Compare](https://phil8-li.github.io/open-resumable-chat-stream/compare/) · [Agent Setup (`setup.md`)](https://phil8-li.github.io/open-resumable-chat-stream/setup.md) · [`llms.txt`](https://phil8-li.github.io/open-resumable-chat-stream/llms.txt) · [MIT License](LICENSE)

## Who is it for?

Teams streaming chat tokens, tool-call events, or incremental responses over HTTP `fetch` or custom byte transports who want zero runtime dependencies, strict UTF-8 framing across arbitrary chunk splits, crash-safe `ack()` cursor commits, opt-in pull-based backpressure and payload-free diagnostics, O(1) bounded replay buffers, and N-stream demultiplexing with independent per-stream cancellation without handing auth, storage, or transport ownership to a framework.

## Quickstart

Use Node.js 22 or newer and npm (CI runs Node 24).

Install directly from GitHub:

```sh
npm install github:phil8-li/open-resumable-chat-stream
```

Or clone and run all 77 tests locally:

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm test
node example.mjs
node examples/browser-readable-stream.mjs
node examples/node-async-consumer.mjs
```

## Read a stream

```js
import { encode, reader } from "@phil8-li/open-resumable-chat-stream"

const input = reader({ stream: "news", afterSequence: 0 }, String)
const accept = frame => console.log(frame.data)
input.push(encode({ stream: "news", sequence: 1, data: "Hello 🌍" }), accept)
input.finish(accept)
console.log(input.cursor()) // { stream: "news", afterSequence: 1 }
```

## Reconnect, backpressure, and durable acknowledgement

`readFrames` accepts an `AsyncIterable<Uint8Array>` such as a successful `fetch` response body or a Web `ReadableStream`. Pass the saved checkpoint into **a new reader per connection**. Ask the server for that same authorized stream after `afterSequence`. Replaying the last acknowledged frame is safe.

```js
import { readFrames } from '@phil8-li/open-resumable-chat-stream'

async function consume(body, saved, signal, deliver, save) {
  const stream = readFrames(body, {
    cursor: saved,
    parse: String,
    maxQueuedFrames: 1,
    maxQueuedBytes: 64 * 1024,
    backpressure: 'wait', // optional: pause pulls while slow persistence finishes (default: 'error')
    highWaterMarkFrames: 1,
    onDiagnostic: event => console.debug(event), // strictly payload-free
    signal,
  })
  for await (const { frame, ack } of stream) {
    await deliver(frame) // use (stream, sequence) as the idempotency key
    await save(ack())    // commit durable state before advancing checkpoint
  }
  console.log(stream.stats())
}
```

For host-driven automatic reconnects without surrendering auth, storage, or transport ownership, use `readResumableFrames`:

```js
import {
  classifyStreamError,
  createRetry,
  fetchFrames,
  readResumableFrames,
} from '@phil8-li/open-resumable-chat-stream'

const stream = readResumableFrames(
  // Checks the status: a 503 is tried again, a 410 asks for a snapshot, and another 4xx stops.
  fetchFrames({ request: cursor => ({ url: `/stream?after=${cursor.afterSequence}` }) }),
  {
    cursor: saved,
    parse: String,
    retry: createRetry(), // random, growing delays; gives up after an hour without a byte
    backpressure: 'wait',
    onDiagnostic: event => metrics.record(event),
    signal,
  },
)
try {
  for await (const { frame, ack } of stream) {
    await deliver(frame)
    await save(ack())
  }
} catch (error) {
  const { kind } = classifyStreamError(error, signal)
  if (kind === 'resync_required') {
    await fetchFreshSnapshot()
  } else if (kind !== 'aborted') {
    throw error
  }
}
```

### Deduplication window, persistence responsibility, and delivery semantics

- **Host owns persistence & authorization**: Start at `{ stream: 'news', afterSequence: 0 }`. `ack()` commits **only in memory** and returns a fresh immutable checkpoint without mutating the input. Call `ack()` only after durable storage finishes. Stop on save failure.
- **At-least-once across crashes (never cross-process exactly-once)**: Breaking before `ack()` or crashing before a durable write finishes causes redelivery from the last durable checkpoint. This library **does not** promise cross-process or multi-consumer exactly-once side effects; make host effects idempotent keyed by `(stream, sequence)` or commit effects and checkpoints in one atomic database transaction.
- **Explicit deduplication & retention windows**: Sequence deduplication ignores `sequence <= lastSequence` monotonically without comparing historical payloads. Server-side replay history in `createReplayBuffer` is bounded by `maxFrames` / `maxBytes`; checkpoints older than `evictedBefore() - 1` (or ahead of `latestSequence`) explicitly signal `ReplayWindowExpiredError` (`kind: 'resync_required'`) so callers fetch a fresh snapshot instead of silently skipping frames. Multiplexer cancellation tombstones are bounded FIFO (`maxCancelledStreams`, default `max(4096, 4 * maxStreams)`).
- **Pull-based backpressure & abort**: `readFrames` and `readResumableFrames` pull on demand over a single flat abortable generator. `maxQueuedFrames` (positive integer, default 1), optional `maxQueuedBytes`, and optional `maxPendingBytes` bound outstanding memory. Default `backpressure: 'error'` fails closed if a consumer pulls past the unacknowledged window; opt-in `backpressure: 'wait'` pauses upstream pulls and frame parsing until in-order `ack()` frees capacity (abortable via `signal` or `.return()`/`.throw()`). Pass `signal` to the transport too: abort interrupts stalled connects, pulls, waits, and backoff immediately without advancing committed cursors.

## Bounded replay buffer, stream multiplexing, and fault transport

- **O(1) bounded replay log** (`createReplayBuffer` / `@phil8-li/open-resumable-chat-stream/replay`): retains up to `maxFrames` (default 1024) and optional `maxBytes` of pre-encoded NDJSON frames in a circular ring buffer. `replayAfter(afterSequence)` returns detached snapshots and byte copies or sets `gap: true` when requested history is outside the window (`evictedBefore()`); `replayOrThrow(afterSequence)` throws `ReplayWindowExpiredError` on gaps.
- **N-stream demultiplexer with isolated cancellation** (`createStreamMultiplexer` / `@phil8-li/open-resumable-chat-stream/multiplexer`): routes interleaved NDJSON frames across concurrent streams in O(1) with isolated cursors, bounded per-stream queues (`maxStreams`, `maxQueuedFramesPerStream`, `maxQueuedBytesPerStream`), optional strict allowlisting (`allowDynamicStreams: false`), bounded 1-line retry stash on transient queue backpressure (`QUEUE_FRAME_LIMIT` / `QUEUE_BYTE_LIMIT` when `lineBytes <= maxQueuedBytesPerStream`) so draining/acking and flushing (`push(new Uint8Array(0))`) preserves exact wire order across multi-frame batches and split trailing frames (while non-backpressure per-stream errors without `onStreamError` consume the offending line and require `onStreamError` or reconnect/replay from `cursors()`), independent per-stream cancellation (`cancel(stream, reason?)`, `isCancelled(stream)`, `register(cursor, { signal })`) that frees buffers and drops late in-flight frames without disturbing sibling streams, immediate buffer release on mux-level `AbortSignal` / terminal wire errors, undelivered-frame `ack()` protection, and payload-free `onDiagnostic` / `stats()`.
- **Deterministic in-memory fault transport** (`createMemoryTransport` / `@phil8-li/open-resumable-chat-stream/transport`): seeded test fixture (not a production transport or authorization boundary) reproducing arbitrary UTF-8 byte splits (`1byte`, `mid-utf8`, `random`, `fixed`), blank lines, duplicates, one-shot faults (`disconnect`, `duplicate`, `out-of-order`, `drop`, `stale-cursor`, `oversized`, `invalid-utf8`, `malformed-json`), replay window expiry, and isolated simulated `networkWaitMs`.

## API and wire format

All exports are available at `@phil8-li/open-resumable-chat-stream`. The `/decoder`, `/sequence`, `/replay`, `/multiplexer`, and `/transport` subpaths also work independently (package sets `"sideEffects": false` for bundler tree-shaking).

- `encode({ stream, sequence, cursor?, data })` returns a standalone `Uint8Array` (`byteOffset === 0`, exact `ArrayBuffer`) containing one UTF-8 JSON line. `encodeBatch(frames)` encodes an iterable of frames into one contiguous standalone `Uint8Array`. Use a nonempty string stream, positive safe integer positions, and JSON-serializable data. Sequence starts at 1 and advances by one. Optional log cursors can skip forward; when omitted, the effective position is the greater of the prior cursor and the new sequence. Keep the entire returned `{ stream, afterSequence, cursor? }` when reconnecting.
- `reader(initial, parse, maxBytes?, signal?)` exposes `push(bytes, accept)`, `finish(accept)`, `cursor()`, and `stats()`. `parse` converts or validates the payload synchronously. `accept` must synchronously return `undefined`; only then does the reader commit. Use `readFrames` for async handlers. Call `finish` only on clean EOF; it accepts a final line without LF. Blank lines are ignored.
- `readFrames(source, options)` and `readResumableFrames(connect, options)` return an `AsyncGenerator<{ frame, ack }>` with optional `backpressure` (`'error' | 'wait'`), `highWaterMarkFrames`, `highWaterMarkBytes`, `maxPendingBytes`, payload-free `onDiagnostic`, and `stats()` (`framesDelivered`, `duplicatesSuppressed`, `bytesDecoded`, `bufferedBytes`, `queuedFrames`, `queuedBytes`, `peakQueuedFrames`, `peakQueuedBytes`, `reconnects`, `backpressureWaits`, `backpressureWaitMs`, `recoverableErrors`, `protocolErrors`, `resyncRequired`, `lastRecoveryMs`, `maxRecoveryMs`, `totalRecoveryMs`).
- `new ChatNdjsonDecoder(maxBytes?, maxPendingBytes?)` yields strict UTF-8 strings via `push` / `finish`, non-generator `pushEach` / `finishEach`, and zero-generator `enqueue` / `nextLine`. The default limit is 8 MiB per line excluding LF. Drain each generator before reusing the chunk buffer. A break retains unread bytes for the next call. At most two undrained chunk references are accepted by default, with optional byte budgeting via `maxPendingBytes`.
- `createSequenceState(initial?)`, `applySequence(event, state)`, `checkNextSequence(sequence, cursor, lastSequence, lastCursor)`, `ReplayWindowExpiredError`, `classifyStreamError(error, signal?)`, `isRecoverableStreamError(error, signal?)`, and `isResyncRequiredError(error)` validate ordered replay atomically and classify recovery actions.
- `createReplayBuffer({ stream, maxFrames?, maxBytes? })` retains private wire bytes and exposes `append(data, cursor?)`, `replayAfter(afterSequence)`, `replayOrThrow(afterSequence)`, `latestCursor()`, `evictedBefore()`, `size`, and `stats()`.
- `createStreamMultiplexer(options)` exposes `register(cursor, options?)`, `cancel(stream, reason?)`, `isCancelled(stream)`, `unregister(stream)`, `cursor(stream)`, `cursors()`, `push(bytes, onFrame?)`, `finish(onFrame?)`, `drain(stream)`, `ack(stream, sequence?)`, `close()`, and `stats(stream?)`.
- `createMemoryTransport(options)` exposes `open(cursor, signal?)`, `connect(cursor, signal?)`, `openMultiplexed(cursors, signal?)`, and payload-free `stats()`.

## Errors and recovery

| Failure | Classification | Recovery |
| --- | --- | --- |
| `ReplayWindowExpiredError` (`code: "REPLAY_WINDOW_EXPIRED"`, extends `IncompleteChatStreamError`) | `resync_required` (`recoverable: false`, `resyncRequired: true`) | Fetch a fresh authoritative snapshot and replace the local cursor; never loop blindly. |
| `IncompleteChatStreamError` (`code: "SEQUENCE_GAP"`, extends `ChatProtocolError`) | `protocol` (`recoverable: false`) | Sequence gap on the wire; inspect producer or reconnect from saved durable checkpoint / snapshot. |
| `ChatProtocolError` (with stable `.code`, e.g. `WRONG_STREAM`, `INVALID_CURSOR`, `INVALID_UTF8`, `INVALID_JSON`, `FRAME_BYTE_LIMIT`, `QUEUE_FRAME_LIMIT`, `QUEUE_BYTE_LIMIT`, `INVALID_ACK`, `STREAM_CANCELLED`) | `protocol` (or `aborted` for `STREAM_CANCELLED`) | Fix producer, configuration, or consumer; never skip the bad frame. Discard failed readers and decoders. |
| Transient transport / socket error | `recoverable` (`recoverable: true`) | Reconnect from the last durable checkpoint (handled automatically by `readResumableFrames` up to `maxReconnects`). |
| Abort (`signal.reason` / `AbortError`), parser or consumer exception | `aborted` / application error (`recoverable: false`) | Stop this connection without retrying. Resume later from durable state with a fresh signal. |

## Platform-decoupled examples, stress suite, and benchmarks

- **Browser Web Streams example**: `node examples/browser-readable-stream.mjs` — pure Web Standards (`ReadableStream`, `TextEncoder`, `AbortController`, zero `node:*` imports or `Buffer`), demonstrating split UTF-8, reconnect, `backpressure: "wait"`, mid-write cancellation, and payload-free diagnostics.
- **Node async durable consumer example**: `node examples/node-async-consumer.mjs` — atomic temp-file + rename disk checkpoints (`ack()` only after durable rename), recoverable drops, `replayOrThrow` resync handling, fatal protocol rejection, and cancellation + resume.
- **Local HTTP replay server**: `node examples/replay-server.mjs` — request `http://127.0.0.1:8080/?after=0&drop=3` for three messages and a truncated fourth, then resume with `?after=3`. No authentication or persistence is provided.
- **Standalone stress, 1M-frame & 100ms RTT suites**: `npm run stress` (`node stress.mjs`) — runs 100,000 fixed-seed frames across 100 concurrent logical streams with 1,000 total interruptions (10 per stream, 0 missing, 0 duplicates, active backpressure waits, strict cap assertions, isolated `protocolCpuMs` vs `fixtureGenMs`), a real 100 ms slow consumer + multi-stream independent cancellation scenario, exact retention boundary checks, and raw-byte multi-attempt minimal failure reproducer capture (`--emit-repro`). Pass `--challenge` (`node --expose-gc stress.mjs --challenge`) to additionally run the 1,000,000-frame full stress load (dual frame/byte caps, slow consumers, oversized frame rejections, expired cursor resync), 100 concurrent resumable streams × 10,000 frames (1,000,000 frames / 10,000 total reconnects, 100 serial reconnects per stream), and the loopback HTTP 100 ms RTT 100-frame backlog catch-up benchmark (p95 ~103 ms single-window / ~303 ms 3×100 ms server-paced chunks vs 1,000 ms target).
- **Alternating same-machine benchmarks & parity (`bench-compare.mjs`)**: runs ABBA counterbalanced per-group isolated child processes (`--expose-gc`, warmup=2, `n=11`, seed `0x51eed`) on Linux x86_64 Node v24.23.0 against baseline `c199ba8e` (100% identical event-log parity across all 10 checks):
  - **`encodeBatch()` (200k frames, 16.16 MiB wire)**: 238.4 ms → **82.4 ms** (**+189.2% / 2.89×**, 2.43M f/s), peak heap **-34.0%** (65.2 → 43.0 MiB), RSS **-38.9%**.
  - **`encode()` (200k frames, standalone `Uint8Array`)**: 359.0 ms → **206.5 ms** (**+73.9% / 1.74×**, 969k f/s), peak heap **-26.0%** (113.7 → 84.2 MiB), RSS **-16.0%**.
  - **`createReplayBuffer` 50k append + eviction**: 233.2 ms → **121.7 ms** (**+91.5% / 1.92×**, 411k f/s), peak heap **-1.6%**.
  - **`createReplayBuffer` 50k replay read**: 99.0 ms → **54.6 ms** (**+81.5% / 1.82×**, 916k f/s), peak heap +0.6%.
  - **`createStreamMultiplexer` 100 streams × 1,000 frames (100k)**: 93.9 ms → **60.3 ms** (**+55.6% / 1.56×**, 1.66M f/s), peak heap **-6.6%**, RSS **-3.8%**.
  - **`readFrames` 10k random splits + 18 reconnects (same API)**: 62.5 ms → **49.6 ms** (**+26.1% / 1.26×**, P95 81.1 → 51.2 ms), peak heap +0.5%.
  - **`reader()` 200k (16 KiB chunks / random splits)**: **+24.4%** (1.59M f/s, heap -0.7%) / **+17.4%** (995k f/s, heap -2.6%).
  - **`readResumableFrames` 50k protocol (49 reconnects)**: 131.6 ms → **112.6 ms** (**+16.9%**, P95 162.2 → 141.6 ms).
  - **Published artifact**: 17 files, 34.7 kB packed `.tgz` (150.5 kB unpacked, zero runtime dependencies).

These are in-memory Linux/Node 24 fixture results, not network guarantees. See the [handoff](docs/HANDOFF.md), [requirements](docs/REQUIREMENTS.md), [architecture](docs/ARCHITECTURE.md), and [test guide](docs/TESTING.md).

## Migration and rollback

All wire framing, cursor formats, and existing exports (`.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`) remain 100% backwards-compatible:

- **Upgrading**: Drop-in replacement. Existing callers get direct UTF-8 wire/replay speedups and stable `.code` fields on `ChatProtocolError` automatically. Opt into `backpressure: 'wait'`, `onDiagnostic`, `classifyStreamError`, `replayOrThrow`, `mux.cancel` / per-stream `signal`, or `/transport` incrementally.
- **Rolling back**: Because wire NDJSON lines and saved `{ stream, afterSequence, cursor? }` checkpoints are unchanged, revert to the previous commit (`c199ba8e` / `13ac959`) and remove any opt-in calls to the new options (`backpressure`, `onDiagnostic`, `mux.cancel`, `replayOrThrow`, `createMemoryTransport`).

## License

Released under the [MIT License](LICENSE).
