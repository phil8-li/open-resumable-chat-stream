# A chat reply profile

One turn carries one answer. Show the text as it arrives. When `done` arrives,
replace the draft with its complete answer.

```ndjson
{"type":"status","sequence":1,"cursor":10,"text":"Counting sides"}
{"type":"text","sequence":2,"cursor":25,"delta":"Three"}
{"type":"done","sequence":3,"cursor":30,"data":{"text":"A triangle has three sides."}}
```

This is an example application format. A reader announces what it supports
in a request header, also when it resumes. The server sends only what the
reader understands. Without the header, keep the older reader's format.

## How the lines fit in frames

The recordings have one UTF-8 JSON object per line. Each shows one small
[frame](../../docs/ARCHITECTURE.md#wire-format) of the same stream and run.
Take `sequence` and `cursor` from the frame and the other fields from
`frame.data`. For example, the last line above comes from this frame.

```json
{"stream":"s","epoch":"r","sequence":3,"cursor":30,"end":"completed","data":{"type":"done","data":{"text":"A triangle has three sides."}}}
```

Use one frame per event here. A value sent in parts uses several sequence
numbers. Give the turn a fresh epoch and supply a cursor on every event.
Call `log.end()` with the last event and `"completed"` for `done` or
`"failed"` for `error`. Use your own parser for these application events.
The [built-in events](../../docs/EVENTS.md) have different fields.

## Read a turn

Start with empty text and both numbers at zero, or load the saved turn.
If the saved turn is complete, failed or withdrawn, it stays that way.
Every line needs a nonempty string `type` and two integers from 1 through
9,007,199,254,740,991.

1. Check both numbers. Ignore a repeat (`sequence` at or below the last one).
   For a new line, `cursor` must increase and may jump. `sequence` must go
   1, 2, 3, with no gap. At a gap, stop and resume from the last good position.
2. Advance both numbers, even for a type you will skip. Apply the line below.
   Ignore extra fields. A bad common field or a bad field on a required type
   is an error. Reject the line without saving either number.
3. Save the turn and `delivery.cursor` together, then call `ack()`.
   [Recovery](../../docs/RECOVERY.md) covers the full saved cursor and snapshots.

Every reader understands these four types. A turn can omit progress and
go straight to its last line.

| Type | Fields | What to do |
| --- | --- | --- |
| `status` | `text` string | Show progress separately from the answer. |
| `text` | `delta` string | Append it exactly, including spaces. |
| `done` | `data.text` string | Replace all answer text, even if the draft differs. End as `complete`. |
| `error` | `error` string, optional `code` string | End as `failed` and show the error separately. Keep the draft unless withdrawn. |

Optional lines can add to the display. Skip an unknown type or a bad optional
line and keep the rest of the turn, including earlier valid parts.

| Type | Fields | What to do |
| --- | --- | --- |
| `attempt` | `attempt` integer in the same range as `sequence` | Show which try this is. |
| `surface.started`, `surface.updated`, `surface.completed`, `surface.failed` | `data` object | Pass the change to a surface reader. A failed surface does not end the answer. |

See [open-genui-protocol](https://github.com/phil8-li/open-genui-protocol)
for surfaces. This example keeps only the latest change. The sample objects
illustrate the reply format and need no renderer.

## Break, stop or withdrawal

Until `done`, the answer is provisional. Do not copy it elsewhere automatically.

- **Break.** If the connection ends before `done` or `error`, keep the last
  complete lines and return `needs-resume`. Discard any partial line.
- **Stop.** When the user stops, keep the text and mark it `unfinished`.
  A withdrawal still removes it.
- **Withdrawal.** With `error` and code `reply-withdrawn`, the server withdraws an answer it could not verify.
  Replace the whole turn everywhere, including saved state, caches and every
  open view. The reader returns a fresh turn. Replace every copy with it
  so that no text, progress, attempts or surfaces remain. Show
  “This answer was removed.” and offer “Ask again”. The state is `withdrawn`.

On resume the server checks for withdrawal before replay. Send only the
withdrawal, never the earlier lines. If the withdrawal is the next line,
apply it to the saved turn. If replay would leave a gap, return a snapshot
of the withdrawn turn instead. Keep the saved draft hidden while checking.

## Run the recordings

From the repository root, run `node examples/reply-profile/check.mjs`.
[The reader](reader.mjs) exports `readReply` for parsed lines and `readReplyBytes`
for byte chunks. [The check](check.mjs) verifies all recorded replies across
every byte split, truncate-and-resume boundary, random multi-chunk cuts, and
invalid fields. A zero-dependency Swift Concurrency implementation sharing the
same recordings lives in [swift/](swift/README.md).

To test a reader in any language, use [cases.json](cases.json) as a list of
names and inputs. All examples are invented.

1. For each name, load `resume` if present. Otherwise start fresh.
2. Read `NAME.ndjson` as UTF-8 bytes framed by LF (`0x0A`), stripping an optional
   preceding CR (`0x0D`) and at most one leading UTF-8 BOM (`0xEF 0xBB 0xBF`)
   per line. Skip blank lines containing only space, tab, or CR. Discard any
   unterminated bytes after the last LF at EOF without decoding them. Stop
   immediately at the first terminal line or gap without parsing further bytes.
   At EOF without a terminal line, `stopped: true` means a user stop (`unfinished`);
   otherwise return `needs-resume`.
3. Compare these five fields with `NAME.expected.json` as JSON values.
   `state` is the outcome, `text` is just the answer, and `lastSequence`
   and `lastCursor` are the last accepted position. `skipped` counts repeats,
   unknown types and bad optional lines. Extra fields and gaps do not count.

Try [cut](cut.ndjson) followed by [resume](resume.ndjson). The second file
starts where the first stopped. Compare [withdrawal](withdrawal.ndjson)
with [resume-withdrawn](resume-withdrawn.ndjson). Only the last line is sent
again, and both leave the same empty answer.
