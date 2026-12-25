# Migration from 0.1.0 to 0.2.0

Your code runs without a change. Every default, wire line, stored cursor and entry point of 0.1.0 still works. The new behavior is a set of options, and you turn them on in four steps.

## What is different without any new option

- A source that does not close is left after 500 ms (`closeTimeoutMs`). Before, a stuck close blocked the reconnect for ever.
- A chunk of text or `ArrayBuffer` stops with `INVALID_CHUNK`. Before, the reader tried again and failed in the same way.
- `lastRecoveryMs` counts a whole outage. Before, it counted only the last attempt.
- [Bundles are about twice as large, and `ChatNdjsonDecoder` alone is slower for long lines](PERFORMANCE.md#what-became-slower-or-larger).

### Types

Code that only uses the objects of this package compiles. Two kinds of code need a line:

- Code that **builds** `MultiplexedDelivery`, `MultiplexerStats` or `StreamSlotStats` by hand, for example in a mock: they have new required fields. A mock typed as `typeof readFrames` must return `cursor` and `ended()`.
- A `switch` over every `ChatErrorCode` without a default: there are three new codes, `STREAM_ENDED`, `INVALID_CHUNK` and `REQUEST_REJECTED`. The same for a `switch` over every `type` of `StreamDiagnosticEvent`: `connected` is new. It occurs only with `retry` and in a session.

## Upgrade

Do the steps in this order. Each one works alone, so you can stop after any of them.

**1. Update every reader to 0.2.0.** Change nothing else. Check that streams still arrive.

**2. Give logs an identity and an end.** Serve with `page()` or a sender, because `replayAfter()` cannot tell a client that a stream is over.

```js
const log = createReplayBuffer({ stream: "task-1", epoch: crypto.randomUUID() })
log.append("first")
log.end("last") // or log.end(event, "failed")
const { bytes } = log.page({ stream: "task-1", afterSequence: 0 })
```

Send the `epoch` of the cursor with each request, and give it to `page()` or to the `open` request.

**3. Turn on recovery in the clients.** Not before step 2: without `end`, the client reads each clean close as a break and connects again for up to an hour.

```js
const stream = readResumableFrames(connect, {
  ...longRunning(), // remove maxReconnects and backoffMs
  cursor: saved,
  parse,
  onResync: async () => {
    const { state, cursor } = await fetchSnapshot()
    replaceState(state)
    return cursor
  },
})
```

For a shared connection, set `isolate: true`, `onStreamError` and `onRequest` on the multiplexer, or move to [`createStreamSession`](MULTIPLEXING.md#session).

**4. Cut large values.** Set `maxFrameBytes: 16_384` on the logs. Not before every reader has 0.2.0: an older one stops with `INVALID_FRAME`. If you pass your own positions to `append(data, cursor)`, read [this rule](SERVER.md#large-values-and-your-own-positions) first.

## Go back

Undo the steps in the reverse order: 4, 3, 2, 1. Each is one option. Nothing in storage needs a conversion.

- **Before readers go back to 0.1.0,** turn off `maxFrameBytes`, senders (they can send notices), and `isolate` with its requests. Lines with `epoch` and `end` can stay.
- **Stored cursors** work in both versions. 0.1.0 ignores the `epoch`, and what it writes has none. A later 0.2.0 takes the epoch from the next event.
- **If the server goes back and the clients do not,** a client whose cursor has an epoch gets events without one and asks for a snapshot (`reason: "epoch"`). To let it continue on the old server, delete `epoch` from the stored cursor. Do that only if the numbers of the old server continue the same run.
- **Checkpoints of `consumeDurable`** are `{ state, cursor, end? }`. Code for 0.1.0 can read `state` and `cursor`.

The fields `epoch`, `end`, `part`, `parts`, `text` and `notice` belong to the wire format now. If your own server added a field with one of these names next to `data`, move it into `data`.

## Adopting two-phase consumption and replay checks

**Existing 0.1.0 and 0.2.1 callers run without changes** (see [Types for the new options](#types-for-the-new-options) if you have an exhaustive `switch` over `ChatErrorCode` without a `default`). `applySequence`, `readFrames`, `readResumableFrames`, `consumeDurable` and `classifyStreamError` keep all existing defaults, wire lines and stored cursors.

- `readResumableFrames` still reconnects on non-protocol, non-parser errors by default (including a failed `connect`), as in 0.1.0. Pass `shouldReconnect: error => error instanceof StreamInterruptedError` when you want reconnects only on explicit transport interruptions.
- Adopt `consumeTwoPhase` and `settlePending` (from the root entry or `/durable`) when an event drives an external effect outside a shared database transaction. Existing `consumeDurable` and `for await` loops need no change.
- Adopt `createReplayCheck` (from the root entry or `/sequence`) via `replay` (and optionally `onReplayMismatch`) on `readFrames` or `readResumableFrames` to compare repeated positions by a host-provided `eventId`.

### Types for the new options

- `FrameReader.committed` is optional (`committed?: () => Cursor`), so existing hand-written `FrameReader` fakes continue to compile unchanged. `readFrames` and `readResumableFrames` always set it at runtime.
- An exhaustive `switch` over `ChatErrorCode` without a `default` needs two new codes: `REPLAY_CONFLICT` and `REPLAY_UNVERIFIED`.
- In strict TypeScript, annotate an async `apply` handler with `: Promise<Acceptance>` (or return `"accepted" as const`) so its return type does not widen to `Promise<string>`.

```js
import {
  StreamInterruptedError,
  applySequence,
  consumeTwoPhase,
  createReplayCheck,
  createSequenceState,
  readResumableFrames,
  settlePending,
} from "@phil8-li/open-resumable-chat-stream"

// Existing 0.1.0 / 0.2.1 consumer: unchanged defaults and helpers.
const legacyState = createSequenceState()
for await (const { frame, ack } of readResumableFrames(connect, { cursor, parse })) {
  if (applySequence(frame, legacyState)) recordLegacy(frame.data)
  ack()
}

// Opt-in two-phase consumer with bounded replay checks and explicit-transport-only reconnects.
const replay = createReplayCheck({ eventId: frame => frame.data.id })
const open = start => readResumableFrames(connect, {
  cursor: start,
  parse,
  replay,
  shouldReconnect: error => error instanceof StreamInterruptedError,
})
const twoPhaseOptions = {
  eventId: frame => frame.data.id,
  apply: async (frame, pending) => await sendToCounter(pending, frame.data),
}
let result = await consumeTwoPhase(open(cursor), twoPhaseOptions)
if (result.status === "unknown") {
  // Confirm the outcome independently before resuming; leave `result` pending if still unresolved.
  const outcome = await lookupCounterReceipt(result.pending) // "applied" | "not_applied" | "unresolved"
  if (outcome === "applied" || outcome === "not_applied") {
    const next = settlePending(result.pending, outcome)
    result = await consumeTwoPhase(open(next), twoPhaseOptions)
  }
}
```
