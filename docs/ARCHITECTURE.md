# Architecture

How the parts fit, who owns what, and the rules that every change must keep.

## Data flow

```
producer                    server process                               network            client process
events -> createReplayBuffer (one log for each stream)
              |  page()                                                                     readResumableFrames  one stream
              +-> createFairSender (one for each connection) -> pages of NDJSON lines ----> createStreamSession  many streams
              |        ^                                                                       |  frame, cursor, ack
              |        +------------ open, window, detach, cancel <-------------------------- the same client
              +-> your storage (you write each line, and snapshots)                         your state + cursor in one write
```

1. A producer adds an event to a log. The log turns it into one line of bytes, or into several part lines.
2. A sender picks the next page from the logs when the connection can take it. It keeps a position for each stream and no payload.
3. The client turns bytes into frames, checks their order, joins parts, and calls your `parse`.
4. You apply the event and store the cursor with the result. `ack()` frees its place in the queue.
5. After a break, the client asks for the events after its position. The log sends them again, or says that they are gone.

## Who owns what

| Topic | This package | Your application |
| --- | --- | --- |
| Order, repeated events, gaps, end of a stream | checks them | |
| Transport | adapters for bytes from `fetch`, SSE, messages | opens the connection, routes, TLS |
| Authorization | calls `resolve(stream)` for each `open` | decides |
| History | a bounded log in memory | the durable copy, and snapshots |
| Position | a cursor for each event | stores it, in one write with the effect |
| Reconnect | delays, limits, silence | the policy, by the options |
| Stop of a producer | carries `cancel` to `onCancel` | stops the work |
| Merge of edits by several people | nothing | everything |

## Wire format

One JSON object on each line (NDJSON), in UTF-8. There are three forms and the empty line:

```
event   {"stream":"s","sequence":7,"cursor":9,"epoch":"r1","end":"completed","data":<json>}
part    {"stream":"s","sequence":8,"cursor":9,"epoch":"r1","end":"completed","part":3,"parts":3,"text":"<piece of JSON text>"}
notice  {"stream":"s","notice":"expired","reason":"evicted","requested":3,"earliest":5,"latest":9,"epoch":"r2"}
blank   an empty line is a heartbeat
```

- Always present: `stream` and `sequence`, then `data`, or `part`, `parts` and `text`. The rest is absent when there is nothing to say, and never `null`.
- `sequence` starts at 1 and grows by 1. Each part has its own sequence. Only the last part can have `cursor` and `end`.
- `epoch` names the run that counted. It is compared for equality only.
- `end` is `completed`, `failed` or `cancelled`. `notice` is `expired` or `refused`. `reason` is `evicted`, `ahead` or `epoch`.
- A reader ignores other fields of an event. The names `epoch`, `end`, `part`, `parts`, `text` and `notice` are reserved.
- A log that has ended answers an `open` exactly at its end with its last line again. The reader drops it as a repeat and learns the end.

A client sends [`StreamRequest`](API.md#shared-types) objects back, as JSON, over any channel.

## States of an event

| State | Meaning | Where you see it |
| --- | --- | --- |
| Received | bytes are in memory | `stats().bufferedBytes` |
| Decoded and validated | the envelope is right and `parse` returned | you get a delivery |
| Applied | your code ran | `onState(…, "applied")` of `consumeDurable` |
| Acknowledged | the position in memory moved | the result of `ack()` |
| Persisted | the same moment as "committed", because state and cursor are one write. There is no state in which only one of them is stored. | |
| Committed | your store has the state and its cursor | `onState(…, "committed")` |

Delivery is at least once. A state that is stored together with its cursor has the effect of each event once. An effect somewhere else can repeat: use `(stream, epoch, sequence)` as its idempotency key. When no shared atomic write is available, `consumeTwoPhase` splits the loop into `validate`, `apply` and `ack()`, stopping on `rejected`, `unknown` or `stale` without advancing the committed position so the host can reconcile with `settlePending` before reopening the run.

## Invariants

1. A failed check, `parse` or callback never moves a position. A checkpoint never points inside a value that came in parts.
2. The identity of an event is `(stream, epoch, sequence)`.
3. A frame is checked in this order: epoch, repeat, end, gap and cursor, order of parts. A stream takes the first epoch that it sees.
4. A cursor with an epoch never accepts a frame without one. A cursor without an epoch accepts any.
5. Nothing follows `end`. A new event raises `STREAM_ENDED`. A repeated one does not.
6. Every byte that waits is counted once: in the decoder, in held parts, or in a queue. Each of them has a limit. Nothing keeps a chunk that it gave away.
7. A parked stream loses no event. It opens again from its own position, or it reports `ReplayWindowExpiredError`.
8. `detach` never stops a producer. Only `cancel` does.
9. Statistics, diagnostics and error messages hold no payload.
10. A connection that ends in the middle of a line, a character or a value is an interruption, not bad data.
11. The defaults of 0.1.0 do not change. New behavior is an option. [Migration](MIGRATION.md)

## Modules

| File in `src/` | Job | Entry |
| --- | --- | --- |
| `decoder.ts` | Bytes to lines, strict UTF-8, error codes | `/decoder` |
| `scanner.ts` | Bytes to frames in one pass, inside a window of 8 KiB of text | internal |
| `wire.ts` | Encode and decode one line, all of its forms | internal; `encode` and `encodeBatch` at the root |
| `lane.ts` | The receive rules of one stream: epoch, end, order, parts. **The only place for them.** | internal |
| `sequence.ts` | The order rule, error classes, `classifyStreamError`, `createReplayCheck` | `/sequence` |
| `protocol.ts` | Types of requests, notices and retry, plus internal callback helpers | types at the root |
| `reader.ts` | `reader`, `readFrames`, `readResumableFrames` | root |
| `retry.ts` | `createRetry`, `longRunning` | root |
| `durable.ts` | `consumeDurable`, `consumeTwoPhase`, `settlePending` | `/durable` |
| `display.ts` | `consumeDisplayed`. It uses the rules of `lane.ts` for events that no reader checked. | `/durable` |
| `multiplexer.ts` | Many streams over one input: queues, parking, requests | `/multiplexer` |
| `session.ts` | One connection that repairs itself, one iterator for each stream | `/session` |
| `parts.ts` | Cuts a large value into lines | internal |
| `replay.ts` | The log | `/replay` |
| `recovery.ts` | `openDurableLog`: the log, your state and your store, in the right order | `/durable` |
| `sender.ts` | The fair sender, `parseStreamRequest` | `/sender` |
| `adapters.ts` | Transports to and from NDJSON bytes | `/adapters` |
| `http-error.ts` | Bounded error-body reading and markup refusal for `fetchFrames` | internal |
| `events.ts` | Optional event types. It imports nothing. | `/events` |
| `transport.ts` | The fault fixture for tests | `/transport` |

`dist/` is the compiled output and is committed, because an installation from GitHub does not build.

## Decisions

| Decision | Reason |
| --- | --- |
| A run has an optional `epoch`, and another epoch raises the error that already means "get a snapshot" | A log without an identity cannot show that a server started again. Hosts that handle a lost history handle a restart too. |
| Large values travel as parts, one sequence each | One line of 5.8 MB holds back everything behind it. A reference to a second download needs an asynchronous step inside a synchronous core. |
| The sender keeps positions, not queues | A queue for each consumer costs memory for each viewer and decides the order too early. |
| Flow control says "you may send up to sequence N" | A lost, late or repeated message does no harm. A count of credits breaks after one lost message. |
| A stream without room parks and opens again | To block everything stops 99 other tasks. To drop events loses data. |
| Event types live in `data` | A reader of 0.1.0 removes unknown fields of the envelope. |
| Refused HTTP bodies stay off by default and separate from `error.message` | Reading an error body costs extra work and risks leaking markup or payload into logs. Opt-in `errorDetails` keeps at most 16 KiB and waits up to 1 s, puts safe fields on `error.http`, and leaves `error.message`, stats and diagnostics unchanged. |
| State and cursor are one write | Two writes lose or repeat an event when the process dies between them. |
| `openDurableLog` stores the lines first and the state from time to time | To save a large state for each event is slow. Lines alone make every restart slower than the one before. Together, a restart has a limit. |
| Two-phase acceptance is a wrapper above the reader | Transport breaks and external-effect outcomes need different policies. Separating `validate -> apply -> ack()` lets hosts persist `PendingEvent` and reconcile `unknown` outcomes without retrying consumer errors or changing 0.1.0 defaults. |
| A failed display is thrown, and nobody tries again | A result object is easy to ignore, and then the error is lost. A second try inside the package cannot know what the first one left on the screen. The caller starts again from the saved cursor. |
| Replay verification is opt-in, bounded and reader-only | Comparing repeats requires bounded memory and a host-defined `eventId`. Keeping `createReplayCheck` opt-in preserves default overhead, and distinguishing `"evicted"` from `"duplicate"` avoids claiming equality after eviction or restart. |

Not built, on purpose: a separate outbox type (a log and a sender are one, see [SERVER.md](SERVER.md#client-outbox-with-a-log-and-a-sender)), merge of shared documents, drivers for databases, expiry by age, a binary format, and mappers to other event protocols.
