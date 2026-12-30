# Transport Adapters

The core state machine (`readFrames`, `readResumableFrames`, `reader`, `createStreamMultiplexer`) only consumes `Uint8Array` chunks of NDJSON. It does not depend on HTTP, SSE, WebSocket, or any runtime-specific API.

Import the adapters from the `/adapters` subpath or the package root. Every adapter returns an `AsyncIterable<Uint8Array>` that closes its underlying source immediately when the consumer stops iterating (`return()`, including before the first read or while a read is waiting), holds no global state, and imports no Node-only modules. An adapter keeps nothing of a chunk that it gave away, however long the connection lives.

## HTTP Streaming and SSE: `fetchFrames`

`fetchFrames({ request, fetch?, maxBytes?, errorDetails? })` returns a `connect` function for `readResumableFrames`.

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
| `204` | any | Empty source (clean end). With `longRunning()` this is an interruption, so do not answer 204 for a finished stream. |
| `2xx` | `text/event-stream` | Decoded through `fromSse(fromReadableStream(body))`. |
| `2xx` | `text/html` | Cancels body and throws `StreamInterruptedError(..., "HTTP_STATUS")` (retryable). Protects against proxy or captive-portal error pages. |
| `2xx` | other | Returned through `fromReadableStream(body)`. |
| `408`, `425`, `429`, `5xx` | any | Cancels body and throws `StreamInterruptedError(..., "HTTP_STATUS", retryAfterMs)`. Parses `Retry-After` in seconds or HTTP-date format, capped at `2^31 - 1` ms so `setTimeout` never overflows. |
| `409`, `410` | any | Reads up to 4 KiB (stopping at the first complete JSON notice line or after 1 s) for a JSON notice (`requested`, `earliest`, `latest`, optional `reason` and `epoch`), cancels the rest, and throws `ReplayWindowExpiredError`. Falls back to the requested cursor and zeros if the body has no notice. |
| Other `4xx` | any | Cancels body and throws `ChatProtocolError(..., "REQUEST_REJECTED")` (fatal, never retried). |

Error messages include the HTTP status code and never include the response body or the URL query string. With `errorDetails`, `error.http` has the parts that a person can use.

### Error response bodies: `errorDetails`

By default (`errorDetails: false`), `fetchFrames` cancels refused response bodies immediately without reading them (except the 4 KiB replay notice on `409` / `410`) and leaves `error.http` absent.

With `errorDetails: true`, `fetchFrames` keeps up to **16 KiB** (16,384 bytes) within **1 second**, decodes strict UTF-8 (dropping an incomplete trailing character only when cut at the 16 KiB limit), and attaches an `HttpErrorDetails` object to `error.http`. Chunks can exceed the remaining space. At exactly 16 KiB an unusable prefix stops the read immediately and counts as truncated. For a usable preview the reader skips empty chunks within the same deadline and checks for EOF or one more nonempty chunk. That chunk can be arbitrarily large and marks the preview as truncated. `error.message`, statistics and diagnostics never include body text.

#### Precedence

| Question | Who decides | The body |
| --- | --- | --- |
| Retry, reject, or snapshot | **The status, alone.** `408`, `425`, `429`, `5xx` retry. `409`, `410` ask for a snapshot. Other `3xx` and `4xx` reject. | Never. `"retryable": false` in a `503` still retries; `"retryable": true` in a `400` still rejects. A status inside the body is ignored. |
| How long to wait | 1. A valid `Retry-After` header, even when shorter. Dates need a four-digit year. 2. The body. | `retry_after_ms`, `retryAfterMs` (ms), `retry_after`, `retryAfter` (seconds), finite non-negative JSON number, in the error object first and then at the top. Capped at `2^31 - 1` ms. Only for retryable statuses. |
| Is it HTML | Both. **Either one is enough to refuse.** `text/html`, `application/xhtml+xml` and `image/svg+xml` are always `"html"` with no message. | Sniffed in every other readable case (including `application/xml`, `text/xml` and `application/octet-stream`), even through entity-escaped brackets. Messages refuse any `<` that no space follows, so `must be < 500` stays and `Map<string>` goes. Labels (`code` and `type`) reject markup but allow comparisons and event prefixes. This is a filter, not a sanitizer. |
| JSON or text | `application/json`, `*+json`, `text/json`: JSON object or nothing. `text/plain` and missing type: JSON when it starts with `{` or `[`, else text. | Messages need a letter and cannot contain `{`, `[`, a line that parses as JSON or a line starting with `data:`, `event:` or `id:`. A truncated preview also refuses lines starting with a double quote. Stream events (`stream` + `sequence`), NDJSON and NUL bytes suppress messages; other control characters are stripped and whitespace runs collapse to one space. |
| Any other type | Nothing is shown (event streams, NDJSON, images, CSS). | Not read. |

In JSON, fields are checked on `error` (when an object) or `errors[0]` first, then at the top level. For `application/problem+json`, `message` checks `detail`, `title`, `message`; for all other JSON it checks `message`, `detail`, `error_description`, `error` (string), `title`. `code` accepts a finite number or a string up to 256 characters (with `error_description`, string `error` becomes `code`); `type` uses the same limit and ignores `"about:blank"`. Always render `error.http.message` as plain text (for example `textContent`), never as HTML.

```js
import { fetchFrames, readResumableFrames } from "@phil8-li/open-resumable-chat-stream"

const connect = fetchFrames({ request: () => ({ url: "/api/stream" }), errorDetails: true })
try {
  for await (const { ack } of readResumableFrames(connect, { cursor: { stream: "chat-1", afterSequence: 0 }, parse: v => v })) ack()
} catch (error) {
  showError(error.http?.message ?? "The server did not answer.") // as text, for example with textContent
}
```

## Web `ReadableStream`: `fromReadableStream`

`fromReadableStream(stream)` reads a `ReadableStream<Uint8Array>` with `stream.getReader()`, cancels the reader immediately on `return()`, and always releases the lock. Use it in runtimes where `ReadableStream` does not implement `Symbol.asyncIterator`.

## Server-Sent Events: `fromSse` and `toSse`

- `fromSse(source, { maxBytes? })` converts SSE bytes into NDJSON bytes.
  - Emits one NDJSON frame per SSE event.
  - Converts SSE comment lines (`: ...`) into blank NDJSON heartbeat lines (`\n`).
  - Handles `LF`, `CR`, and `CRLF` line endings across arbitrary chunk splits (including empty chunks), multiple `data:` lines per event, and a leading UTF-8 BOM.
  - Enforces `maxBytes` (default 8 MiB) on the assembled event payload, allowing the SSE `data: ` prefix and optional BOM on the raw line so any NDJSON frame up to `maxBytes` round-trips cleanly.
  - Unlike WHATWG `EventSource`, which silently discards an unterminated event at EOF, `fromSse` throws `StreamInterruptedError(..., "STREAM_INCOMPLETE")` if the stream ends with a partial line or buffered `data:` lines without a terminating blank line.
  - Ignores `id:` for sequence tracking: the receiver always takes its position from the JSON frame's `sequence`, `cursor`, and `epoch`.
- `toSse(source)` converts NDJSON bytes into SSE bytes. A source that ends inside a frame raises `StreamInterruptedError` (`STREAM_INCOMPLETE`), so the reader reconnects. Bytes that are not UTF-8 raise `INVALID_UTF8`, also in a last line without a line feed, and nobody retries them.
  - Sets `id:` to the frame's `sequence` when present.
  - Replaces any internal `CR` whitespace inside a JSON line with a space so the SSE frame stays intact.
  - Converts blank heartbeat lines into `:\n\n`.

## WebSocket, `MessagePort`, and `Worker`: `fromMessages`

`fromMessages(port, { maxBufferedBytes?, signal? })` adapts any push-based target with `addEventListener` and `removeEventListener` for `"message"`, `"close"`, and `"error"` events (`WebSocket`, `MessagePort`, `Worker`, or a custom IPC wrapper).

- Calls `port.start()` when present (required for `MessagePort`).
- Accepts `string`, `ArrayBuffer`, any `ArrayBufferView`, or `Blob` payloads, preserving message order.
- Appends a trailing `LF` (`0x0A`) when a message does not end with one.
- Push sources cannot pause upstream delivery, so `fromMessages` bounds its internal queue to `maxBufferedBytes` (default 8 MiB), coalescing small backed-up byte messages into slabs and accounting for queued `Blob` overhead so actual memory stays bounded. If the buffer fills, it clears the queue, closes the port if `close()` exists, and throws `StreamInterruptedError`.
- An `"error"` event closes the port (when `close()` exists) and throws `StreamInterruptedError`.
- A `"close"` event ends cleanly only when `wasClean !== false` and the close `code` is absent, `1000` (Normal Closure), or `1005` (No Status Received). An unclean close (`wasClean === false`, such as a dropped TCP connection with code `1006`) or any other close code (such as `1001`, `1011`, `1012`, `1013`) drains already-queued messages and then throws `StreamInterruptedError(..., "STREAM_INCOMPLETE")`.
- Leaving the consumer loop (`return()`) or aborting `signal` immediately ends a waiting `next()`, also one that waits for the bytes of a `Blob`, and also after the port closed or failed. An abort drops the messages that still wait. Both remove all listeners and call `port.close()` when present (`WebSocket`, `MessagePort`). A `Worker` has `terminate()` and no `close()`, so `fromMessages` detaches its listeners and leaves terminating the `Worker` to the host.

## In-Process Objects: `fromFrames`

`fromFrames(frames)` accepts any synchronous `Iterable<Frame<T>>` or `AsyncIterable<Frame<T>>` and encodes each frame through `encode()`. Use it for local agents, worker pipelines, and deterministic tests without a network socket.

## Buffer Ownership

`ChatNdjsonDecoder` retains unread slices of the caller's `Uint8Array` chunks until those lines are consumed. If your transport reuses a pooled read buffer (such as a BYOB reader or socket slab), call `detach()` on the decoder before overwriting the buffer, or pass a fresh copy.
