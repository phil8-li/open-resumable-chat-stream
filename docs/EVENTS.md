# Typed Events

Events live inside the frame's `data` field. The wire envelope only carries what ordering, replay, and recovery need (`stream`, `sequence`, optional `cursor`, `epoch`, `end`).

Import the event helpers from the `/events` subpath or the package root:

```js
import { readResumableFrames } from "@phil8-li/open-resumable-chat-stream"
import { parseEvent, isKnownEvent } from "@phil8-li/open-resumable-chat-stream/events"

for await (const { frame, ack } of readResumableFrames(connect, {
  cursor,
  parse: parseEvent,
})) {
  if (isKnownEvent(frame.data)) {
    // Narrowed discriminated union across the 12 built-in types.
  }
  ack() // only frees the in-memory queue slot; save state and cursor before calling ack()
}
```

## Built-in Event Types

Every built-in event also accepts optional correlation fields: `task` (task id string), `parent` (parent task id string), and `at` (milliseconds since 1970-01-01T00:00:00Z).

| Need | Event `type` | Required fields | Optional fields |
| --- | --- | --- | --- |
| Text delta | `text.delta` | `id: string`, `text: string` | `task`, `parent`, `at` |
| Structured delta | `structured.delta` | `id: string`, `delta: unknown` | `task`, `parent`, `at` |
| Progress | `progress` | `id: string`, `done: number` | `total: number`, `label: string`, `task`, `parent`, `at` |
| Tool lifecycle | `tool` | `id: string`, `phase: "started" \| "input" \| "output" \| "finished" \| "failed"` | `name: string`, `value: unknown`, `task`, `parent`, `at` |
| Task lifecycle | `task` | `id: string`, `phase: "submitted" \| "working" \| "input-required" \| "completed" \| "failed" \| "cancelled"` | `label: string`, `task`, `parent`, `at` |
| Intermediate result | `result.partial` | `id: string`, `value: unknown` | `task`, `parent`, `at` |
| Final result | `result.final` | `id: string`, `value: unknown` | `task`, `parent`, `at` |
| Checkpoint | `checkpoint` | `id: string`, `through: number` | `ref: string`, `task`, `parent`, `at` |
| Attachment reference | `attachment` | `id: string`, `href: string`, `mediaType: string` | `bytes: number`, `digest: string`, `task`, `parent`, `at` |
| UI patch | `ui.patch` | `surface: string`, `ops: unknown[]` | `baseRevision: number`, `author: string`, `task`, `parent`, `at` |
| Cancellation | `cancel` | `target: string` | `reason: string`, `task`, `parent`, `at` |
| Recoverable error | `error` | `code: string`, `message: string`, `retryable: boolean` | `retryAfterMs: number`, `task`, `parent`, `at` |

## Validation Rules

- `parseEvent(value)` checks that `value` is a JSON object with a non-empty string in `type`.
- For the 12 built-in types, `parseEvent` checks required fields and the types of present optional fields. A missing or invalid field throws a `TypeError` that names the event type and field, never the field value.
- Unknown event types and unknown extra fields pass through unchanged. `parseEvent` returns the same object reference without copying.
- Use `isKnownEvent(event)` to separate built-in events from custom application event types.

## Large Binary Content

Large binary content goes in `attachment`, never inline in `data`. Send a reference with `href`, `mediaType`, and optional `bytes` and `digest` instead of base64-encoding audio, images, or files inside stream frames. Keeping frames small protects replay buffer limits, prevents head-of-line stalls, and avoids duplicating binary blobs in state updates.

## Stream `end` vs `task` Events

The `end` field on the frame envelope (`"completed" | "failed" | "cancelled"`) tells the transport state machine that the stream is over and no higher sequence will arrive. The `task` event inside `data` tells the application what happened to a task, including non-terminal phases such as `"submitted"`, `"working"`, and `"input-required"`. A single stream can carry multiple tasks or report a task phase before closing the stream with `end`.

## Shared Editing (`ui.patch`)

`ui.patch` carries `surface`, `ops`, and optional `baseRevision` and `author`. Use `baseRevision` to detect stale edits when a user and an agent edit the same surface concurrently, and `author` to attribute changes. The host owns conflict resolution, CRDT or merge logic, undo scopes, and approval boundaries.

## Compatibility with 0.1.0 Readers

Because `type` and all event fields live inside `data`, a 0.1.0 reader receives the full event object in `frame.data` without dropping fields or failing envelope validation. An older consumer only needs to supply its own `parse` function (or pass `(v) => v`). New event types added in the future also pass through `parseEvent` unchanged on 0.2.0 readers.
