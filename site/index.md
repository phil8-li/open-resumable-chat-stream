# Open Resumable Chat Stream

Open-source (MIT) dependency-free TypeScript library v0.2.1 (@phil8-li/open-resumable-chat-stream) by Phil Li (Haoyang Li, phil8-li) for resuming NDJSON event streams after disconnects. It has a client side (readers with a retry policy, a durable consumer, and a session that carries many streams over one connection) and a server side (a bounded replay log and a fair sender). It checks order, removes repeated events, reports gaps and expired history, and leaves transport, authorization and durable storage to the host.

- Canonical site: https://phil8-li.github.io/open-resumable-chat-stream/
- Repository: https://github.com/phil8-li/open-resumable-chat-stream
- Package: `@phil8-li/open-resumable-chat-stream` (v0.2.1, active 0.x release)
- License: MIT
- Author: [Phil Li (Haoyang Li)](https://www.haoyangli.com) (`phil8-li`)
- Agent setup runbook: https://phil8-li.github.io/open-resumable-chat-stream/setup.md
- Comparison & FAQ: https://phil8-li.github.io/open-resumable-chat-stream/compare/

## Facts

- **Runtime dependencies**: 0. The packed archive has 45 files and 108 kB.
- **Tests**: 372, on Node.js 22, 24 and 26
- **Entry points**: 11, with 43 runtime names
- **Measured** (development machine, Apple M5 Pro, Node.js 24.24, under load from other work; 0.1.0 (4d01e6e) against 0.2.0 (e3b549d)):
  - Isolation: 100 % of the events of 98 working streams arrive while one consumer is stopped, and the stopped stream loses 0 of 1,000. A chat event that is ready waits for at most 41,749 bytes behind a 5.8 MB result (node bench-isolation.mjs)
  - Multiplexer: 0.68 of the CPU time of 0.1.0 for short text and 0.80 to 0.85 for objects, 100 streams
  - Reader: 0.64 of the CPU time of 0.1.0 for readFrames with short text
  - Server: 27 ms of CPU time instead of 669 ms when 1,000 clients reconnect and each reads 1,024 events
  - Soak: 30 real minutes, 100 streams over loopback HTTP, 2,441,000 events, 0 missing, 0 repeated
- Goals that were missed, and what became slower or larger: https://github.com/phil8-li/open-resumable-chat-stream/blob/main/docs/PERFORMANCE.md

## Capabilities

- Strict UTF-8 NDJSON framing across arbitrary byte cuts, with an 8 MiB default limit for one event
- Order checks that drop repeated events, report gaps, and never move the cursor after a failure
- Recovery for long tasks: growing random delays, limits for silence, an explicit end, run identity, and snapshots when the history is gone
- Durable consumer that stores state and cursor in one write
- Many streams over one connection, where a stopped consumer or a large result does not delay the others
- Bounded replay log and fair sender for the server, with priorities, windows and large values in parts
- Zero runtime dependencies, no telemetry, and no payload in errors and statistics

## Entry points

- `@phil8-li/open-resumable-chat-stream` — Readers, retry policy and encoders (encode, encodeBatch, reader, readFrames, readResumableFrames, createRetry, longRunning, and everything below)
- `@phil8-li/open-resumable-chat-stream/durable` — Follows one stream with durable or display-confirmed checkpoints, and keeps a server log that survives restarts (consumeDurable, consumeDisplayed, consumeTwoPhase, openDurableLog, settlePending)
- `@phil8-li/open-resumable-chat-stream/session` — Many streams over one connection that repairs itself, one async iterator for each (createStreamSession)
- `@phil8-li/open-resumable-chat-stream/multiplexer` — The synchronous core of a session, for hosts that own the connection (createStreamMultiplexer, DEFAULT_MAX_STREAMS, DEFAULT_MAX_QUEUED_FRAMES_PER_STREAM, DEFAULT_MAX_QUEUED_BYTES)
- `@phil8-li/open-resumable-chat-stream/replay` — The bounded log of one stream, with run identity, end, pages, parts and restore (createReplayBuffer, DEFAULT_REPLAY_MAX_FRAMES)
- `@phil8-li/open-resumable-chat-stream/sender` — One sender for each connection: priorities, fair turns, windows, heartbeats (createFairSender, parseStreamRequest)
- `@phil8-li/open-resumable-chat-stream/adapters` — HTTP, SSE, WebSocket, message ports and objects in memory (fetchFrames, fromReadableStream, fromMessages, fromSse, toSse, fromFrames)
- `@phil8-li/open-resumable-chat-stream/events` — Twelve optional event types for text, tools, tasks, results and patches (parseEvent, isKnownEvent)
- `@phil8-li/open-resumable-chat-stream/decoder` — Strict UTF-8 line decoder and the error class with stable codes (ChatNdjsonDecoder, ChatProtocolError, CHAT_STREAM_MAX_FRAME_BYTES)
- `@phil8-li/open-resumable-chat-stream/sequence` — The order rule and the error classes (StreamInterruptedError, IncompleteChatStreamError, ReplayWindowExpiredError, classifyStreamError, isRecoverableStreamError, isResyncRequiredError, createSequenceState, applySequence, checkNextSequence, createReplayCheck)
- `@phil8-li/open-resumable-chat-stream/transport` — A test fixture with a fixed seed that cuts, repeats, drops and breaks a stream (createMemoryTransport)

## Quickstart

```sh
npm install https://codeload.github.com/phil8-li/open-resumable-chat-stream/tar.gz/4f89cb235c0fb94fb821bf3cb3652a76b9d20f4e
```

The [README](https://github.com/phil8-li/open-resumable-chat-stream/blob/main/README.md) has a program that you can run at once.

## Errors

`classifyStreamError(error).kind` names the group:

- `recoverable`: a broken or silent connection. The readers connect again.
- `resync_required`: the server no longer has the history. Load a snapshot and continue from its cursor.
- `protocol`: wrong data or a wrong call, with a stable `code`. Never skip the event.
- `aborted`: you stopped it.

Every code with what to do: https://github.com/phil8-li/open-resumable-chat-stream/blob/main/docs/LIMITS.md
