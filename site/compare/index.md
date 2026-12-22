# Compare Open Resumable Chat Stream

Canonical URL: https://phil8-li.github.io/open-resumable-chat-stream/compare/
Repository: https://github.com/phil8-li/open-resumable-chat-stream
License: MIT · Author: Haoyang (Phil) Li (phil8-li)

## Protocol and runtime comparison

| Capability | Open Resumable Chat Stream | Browser EventSource (SSE) | Custom WebSockets | Full AI SDK stack |
| --- | --- | --- | --- | --- |
| Runtime dependencies | 0 (pure TypeScript / Web Standards) | 0 (EventSource built-in, GET-only in browsers) | Protocol + framing library / server state | Multi-package framework stack |
| Split multi-byte UTF-8 + arbitrary chunk cuts | Built-in strict fatal UTF-8 decoder with fail-closed recovery | Browser decodes SSE lines; custom POST streams need manual decoder | Message-framed by WebSocket protocol | Varies by adapter |
| Atomic sequence gap & cursor regression detection | Built-in (IncompleteChatStreamError & ChatProtocolError) | Last-Event-ID is an opaque string with no gap/order check | Application must design & implement | Optional or provider-specific |
| Crash-before-ack redelivery boundary | Explicit in-order ack() returning immutable checkpoint | Browser advances Last-Event-ID on receipt, not durable commit | Application must build ack protocol | Typically fire-and-forget UI stream |
| Bounded O(1) replay ring & N-stream multiplexing | Included (/replay and /multiplexer subpaths) | Not included (one stream per HTTP connection) | Application must build routing & replay log | Not included as standalone primitives |
| Host ownership of auth, storage & transport | 100% host-owned (works over fetch, HTTP/2, sockets, tests) | Coupled to HTTP GET EventSource unless polyfilled | Coupled to WebSocket upgrade lifecycle | Coupled to framework route/provider abstractions |

## When it fits

- You stream chat tokens or incremental events over HTTP fetch or custom byte transports.
- You want zero runtime dependencies, strict split UTF-8 decoding, atomic cursor commits, O(1) bounded replay rings, or N-stream demultiplexing.
- You want the host to retain full ownership of authorization, replay persistence, and retry policy.

## When another tool fits

- Standard browser `EventSource` fits simple GET-only notifications where opaque `Last-Event-ID` without crash-safe acks is enough.
- Full brokers (Kafka, NATS, Redis Streams) fit distributed server-side durable logs and consumer groups.

## Frequently asked technical questions

### Does Open Resumable Chat Stream provide exactly-once side effects across process crashes?

No. Delivery is at least once across crashes. Breaking before ack() or crashing before persisting the returned cursor causes redelivery from the last durable checkpoint. Make host side effects idempotent using (stream, sequence) as the key, or store effects and the cursor in the same database transaction.

### How does it handle multi-byte UTF-8 characters split across network chunks?

ChatNdjsonDecoder buffers incomplete line bytes and decodes complete lines using strict fatal UTF-8 validation. Multi-byte characters such as emoji split across 1-byte chunks reassemble intact, while invalid UTF-8 byte sequences fail closed with ChatProtocolError without advancing the cursor.

### What is the difference between sequence and cursor fields?

sequence starts at 1 and must advance by exactly 1 for every delivered frame; a skipped sequence throws IncompleteChatStreamError. cursor is an optional strictly increasing log position that may skip numbers when non-chat events share the underlying log. Omitting cursor preserves monotonic progress using the greater of the prior cursor and the new sequence.

### Can I use it in the browser as well as Node.js?

Yes. The compiled ES modules in dist/ rely only on standard Web APIs (Uint8Array, TextEncoder, TextDecoder, AbortSignal, AsyncIterable) with an optional globalThis.Buffer fast path when running in Node.js or Bun. The interactive labs on the landing page import ./dist/index.js directly in the browser.

### Does readResumableFrames own authentication, storage, or HTTP retries for protocol errors?

No. The host supplies a connect(cursor, signal) function and retains full ownership of authorization, replay storage, and durable checkpoints. By default, readResumableFrames retries transient transport failures up to maxReconnects and never retries ChatProtocolError, parser errors, or AbortSignal cancellations.

### When should I use another tool instead?

Use standard EventSource if you only need browser GET notifications with opaque Last-Event-ID and no crash-safe acks, or use a full messaging broker (Kafka, NATS, Redis Streams) when you need distributed server-side durable persistence and consumer groups. Open Resumable Chat Stream focuses strictly on the wire framing, sequence/cursor invariants, bounded in-memory replay, and demultiplexing layer.
