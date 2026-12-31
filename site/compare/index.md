# Compare Open Resumable Chat Stream

Canonical URL: https://phil8-li.github.io/open-resumable-chat-stream/compare/
Repository: https://github.com/phil8-li/open-resumable-chat-stream
License: MIT · Author: Phil Li (Haoyang Li)

## Protocol and runtime comparison

| Capability | Open Resumable Chat Stream | Browser EventSource (SSE) | Custom WebSockets | Full AI SDK stack |
| --- | --- | --- | --- | --- |
| Runtime dependencies | 0 | 0 (EventSource is built in, GET only) | 0 in browsers, a library on most servers | The SDK and its packages |
| Characters cut between network chunks | Joined, and bad bytes stop with an error | The browser decodes the text | Each message arrives whole | Depends on the SDK |
| Missing or repeated events | Every event has a number. Repeats are dropped, a gap is an error | Last-Event-ID is a text without an order check | Your application must design it | Depends on the SDK |
| Position after a crash | You store the cursor with your state, before or after any event | The browser moves Last-Event-ID when the event arrives | Your application must build it | Depends on the SDK |
| Server started again | Another run identity asks for a snapshot | Not visible to the browser | Your application must build it | Depends on the SDK |
| Many streams on one connection | Included, with priorities and separate limits | One stream for each EventSource | Your application must build the routing | Depends on the SDK |
| Authorization, storage and transport | Yours. Works over fetch, SSE, WebSocket and message ports | HTTP GET with cookies | WebSocket only | Depends on the SDK |

## When it fits

- You stream answers, tool events or the progress of long tasks, and connections break or servers restart.
- Several tasks share one connection, and none may hold back another.
- You want to keep authorization, storage and transport in your own code.

## When another tool fits

- You only need notifications from a server to a browser: use `EventSource`.
- You send binary data in both directions: use WebSockets or WebTransport.
- Several services read one durable log: use a message broker.

## Frequently asked technical questions

### Can a side effect happen twice after a crash?

Yes, if it is outside the state that you store. Delivery is at least once. If you store your state and the cursor in one write, for example with consumeDurable, that state has each event once. For an e-mail or a call to another service, use (stream, epoch, sequence) as the idempotency key.

### What must the server do so that clients can continue?

Keep a log for each stream with createReplayBuffer, give each run its own epoch, mark the last event with end(), and send pages after the position that the client names. createFairSender does the last part for many streams.

### What happens when the server restarts?

The new run has another epoch, so the client gets ReplayWindowExpiredError with the reason epoch, loads a snapshot and continues from there. If you store each line before you send it, restore() continues the same run and the client notices only a short break. The server guide shows the order: a second log makes the lines, you store them, and then the log that the senders read gets the event.

### What is the difference between sequence and cursor?

sequence starts at 1 and grows by 1 for each event of a stream. The checkpoint that you store is called a cursor and holds the stream, the last sequence and the epoch. It can also hold a number of your own log, which may skip.

### Can I use it in the browser as well as Node.js?

Yes. The modules use standard Web APIs only. The tests run on Node.js 22, 24 and 26. A four-stream HTTP session and a durable consumer with IndexedDB were checked once on Linux with Playwright builds of Chromium, Firefox and WebKit. Safari and phones were not tested.

### When should I use another tool instead?

Use EventSource if you only need notifications from a server to a browser. Use a message broker if several services read one durable log. This package covers the way between one server process and its clients.

### How do I install Open Resumable Chat Stream v0.2.1?

The package is not published on the npm registry. Install v0.2.1 from the pinned GitHub tarball URL listed in README.md and setup.md using Node.js 22+ or any ES-module browser; it ships 11 entry points with zero runtime dependencies.

### Which transports and runtimes have been verified?

Node.js 22, 24, and 26 on macOS and Linux, TypeScript 5.9 strict mode, loopback HTTP, SSE, and MessageChannel are tested; IndexedDB and WebSocket disconnects were checked once in Chromium 153 on macOS. Loopback HTTP and IndexedDB were checked once in Playwright builds of Chromium, Firefox and WebKit on Linux. Safari, mobile browsers, Windows, Bun, Deno, TLS/HTTP/2 proxies, and power usage have not been tested.

### How does multiplexing keep a slow consumer or large payload from blocking other streams?

Each stream has its own cursor, queue cap (64 frames by default), and priority lane in createFairSender. In bench-isolation.mjs, 100% of events for 98 active streams arrived while one consumer was stopped with 0 lost events, and a ready chat event waited at most 41,749 bytes behind a 5.8 MB result.

### What are the default frame, replay, and silence limits?

By default, one event is capped at 8 MiB, an in-memory replay log keeps 1,024 frames, a multiplexer tracks up to 1,024 streams with 64 queued frames per stream, and longRunning() stops reconnecting after 60 minutes without receiving a byte.
