# Transport Adapters

The core state machine (`readFrames`, `readResumableFrames`, `reader`, `createStreamMultiplexer`) only consumes `Uint8Array` chunks of NDJSON. It does not depend on HTTP, SSE, WebSocket, or any runtime-specific API.

Import the adapters from the `/adapters` subpath or the package root. Every adapter returns an `AsyncIterable<Uint8Array>` that closes its underlying source when the consumer stops iterating (`return()`), holds no global state, and imports no Node-only modules.

## HTTP Streaming and SSE: `fetchFrames`

`fetchFrames({ request, fetch?, maxBytes? })` returns a `connect` function for `readResumableFrames`.

```js
import { readResumableFrames } from "@phil8-li/open-resumable-chat-stream"
import { fetchFrames } from "@phil8-li/open-resumable-chat-stream/adapters"

const connect = fetchFrames({
  request: (cursor) => ({
    url: `/api/stream?stream=${encodeURIComponent(cursor.stream)}&after=${cursor.afterSequence}`,
    init: { headers: { accept: "application/x-ndjson, text/event-stream" } },
  }),
})

for await (const { frame, ack } of readResumableFrames(connect, {
  cursor: { stream: "chat-1", afterSequence: 0 },
  parse: (v) => v,
})) {
  ack()
}
```

### Status Code Classification

| HTTP status | Content-Type | Behavior |
| --- | --- | --- |
| `204` | any | Empty source (clean end). |
| `2xx` | `text/event-stream` | Decoded through `fromSse(fromReadableStream(body))`. |
| `2xx` | `text/html` | Cancels body and throws `StreamInterruptedError(..., "HTTP_STATUS")` (retryable). Protects against proxy or captive-portal error pages. |
| `2xx` | other | Returned through `fromReadableStream(body)`. |
| `408`, `425`, `429`, `5xx` | any | Cancels body and throws `StreamInterruptedError(..., "HTTP_STATUS", retryAfterMs)`. Parses `Retry-After` in seconds or HTTP-date format. |
| `409`, `410` | any | Reads up to 4 KiB of the body for a JSON notice (`requested`, `earliest`, `latest`, optional `reason` and `epoch`), cancels the rest, and throws `ReplayWindowExpiredError`. Falls back to the requested cursor and zeros if the body has no notice. |
| Other `4xx` | any | Cancels body and throws `ChatProtocolError(..., "REQUEST_REJECTED")` (fatal, never retried). |

Error messages include the HTTP status code and never include the response body or the URL query string.

## Web `ReadableStream`: `fromReadableStream`

`fromReadableStream(stream)` reads a `ReadableStream<Uint8Array>` with `stream.getReader()`, cancels the reader on early exit, and always releases the lock. Use it in runtimes where `ReadableStream` does not implement `Symbol.asyncIterator`.

## Server-Sent Events: `fromSse` and `toSse`

- `fromSse(source, { maxBytes? })` converts SSE bytes into NDJSON bytes.
  - Emits one NDJSON frame per SSE event.
  - Converts SSE comment lines (`: ...`) into blank NDJSON heartbeat lines (`\n`).
  - Handles `LF`, `CR`, and `CRLF` line endings across arbitrary chunk splits, multiple `data:` lines per event, and a leading UTF-8 BOM.
  - Enforces `maxBytes` (default 8 MiB) on each line and assembled event payload.
  - Ignores `id:` for sequence tracking: the receiver always takes its position from the JSON frame's `sequence`, `cursor`, and `epoch`.
- `toSse(source)` converts NDJSON bytes into SSE bytes.
  - Sets `id:` to the frame's `sequence` when present.
  - Converts blank heartbeat lines into `:\n\n`.

## WebSocket, `MessagePort`, and `Worker`: `fromMessages`

`fromMessages(port, { maxBufferedBytes?, signal? })` adapts any push-based target with `addEventListener` and `removeEventListener` for `"message"`, `"close"`, and `"error"` events (`WebSocket`, `MessagePort`, `Worker`, or a custom IPC wrapper).

- Calls `port.start()` when present (required for `MessagePort`).
- Accepts `string`, `ArrayBuffer`, any `ArrayBufferView`, or `Blob` payloads, preserving message order.
- Appends a trailing `LF` (`0x0A`) when a message does not end with one.
- Push sources cannot pause upstream delivery, so `fromMessages` bounds its internal queue to `maxBufferedBytes` (default 8 MiB). If the buffer fills, it clears the queue, closes the port, and throws `StreamInterruptedError`.
- An `"error"` event closes the port and throws `StreamInterruptedError`.
- Leaving the consumer loop (`return()`) or aborting `signal` removes all listeners and closes the port.

## In-Process Objects: `fromFrames`

`fromFrames(frames)` accepts any synchronous `Iterable<Frame<T>>` or `AsyncIterable<Frame<T>>` and encodes each frame through `encode()`. Use it for local agents, worker pipelines, and deterministic tests without a network socket.

## Buffer Ownership

`ChatNdjsonDecoder` and `FrameScanner` retain unread slices of the caller's `Uint8Array` chunks until those lines are consumed. If your transport reuses a pooled read buffer (such as a BYOB reader or socket slab), call `detach()` before overwriting the buffer, or pass a fresh copy.
