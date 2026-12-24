type EventBase = {
  /** Task identifier for correlation across concurrent streams. */
  task?: string
  /** Parent task identifier when this stream is a sub-task. */
  parent?: string
  /** Event creation timestamp in milliseconds since 1970-01-01T00:00:00Z. */
  at?: number
}

export type StreamEvent = EventBase &
  (
    | { type: "text.delta"; id: string; text: string }
    | { type: "structured.delta"; id: string; delta: unknown }
    | { type: "progress"; id: string; done: number; total?: number; label?: string }
    | {
        type: "tool"
        id: string
        phase: "started" | "input" | "output" | "finished" | "failed"
        name?: string
        value?: unknown
      }
    | {
        type: "task"
        id: string
        phase: "submitted" | "working" | "input-required" | "completed" | "failed" | "cancelled"
        label?: string
      }
    | { type: "result.partial"; id: string; value: unknown }
    | { type: "result.final"; id: string; value: unknown }
    | { type: "checkpoint"; id: string; through: number; ref?: string }
    | {
        type: "attachment"
        id: string
        href: string
        mediaType: string
        bytes?: number
        digest?: string
      }
    | {
        type: "ui.patch"
        surface: string
        ops: unknown[]
        baseRevision?: number
        author?: string
      }
    | { type: "cancel"; target: string; reason?: string }
    | {
        type: "error"
        code: string
        message: string
        retryable: boolean
        retryAfterMs?: number
      }
  )

export type UnknownEvent = {
  type: string
  [field: string]: unknown
}

type FieldKind = "string" | "number" | "boolean" | "array" | "any" | readonly string[]

type EventSpec = {
  required: Record<string, FieldKind>
  optional?: Record<string, FieldKind>
}

const TOOL_PHASES = ["started", "input", "output", "finished", "failed"] as const
const TASK_PHASES = [
  "submitted",
  "working",
  "input-required",
  "completed",
  "failed",
  "cancelled",
] as const

const BASE_OPTIONAL: Record<string, FieldKind> = {
  task: "string",
  parent: "string",
  at: "number",
}

const EVENT_SPECS: Record<StreamEvent["type"], EventSpec> = {
  "text.delta": { required: { id: "string", text: "string" } },
  "structured.delta": { required: { id: "string", delta: "any" } },
  progress: {
    required: { id: "string", done: "number" },
    optional: { total: "number", label: "string" },
  },
  tool: {
    required: { id: "string", phase: TOOL_PHASES },
    optional: { name: "string", value: "any" },
  },
  task: {
    required: { id: "string", phase: TASK_PHASES },
    optional: { label: "string" },
  },
  "result.partial": { required: { id: "string", value: "any" } },
  "result.final": { required: { id: "string", value: "any" } },
  checkpoint: {
    required: { id: "string", through: "number" },
    optional: { ref: "string" },
  },
  attachment: {
    required: { id: "string", href: "string", mediaType: "string" },
    optional: { bytes: "number", digest: "string" },
  },
  "ui.patch": {
    required: { surface: "string", ops: "array" },
    optional: { baseRevision: "number", author: "string" },
  },
  cancel: {
    required: { target: "string" },
    optional: { reason: "string" },
  },
  error: {
    required: { code: "string", message: "string", retryable: "boolean" },
    optional: { retryAfterMs: "number" },
  },
}

function checkField(
  eventType: string,
  obj: Record<string, unknown>,
  field: string,
  kind: FieldKind,
  required: boolean,
): void {
  const has = Object.hasOwn(obj, field)
  const val = has ? obj[field] : undefined
  if (!has || val === undefined) {
    if (!required) return
    throwFieldError(eventType, field, kind)
  }
  if (kind === "string") {
    if (typeof val !== "string") throwFieldError(eventType, field, kind)
  } else if (kind === "number") {
    if (typeof val !== "number" || !Number.isFinite(val)) throwFieldError(eventType, field, kind)
  } else if (kind === "boolean") {
    if (typeof val !== "boolean") throwFieldError(eventType, field, kind)
  } else if (kind === "array") {
    if (!Array.isArray(val)) throwFieldError(eventType, field, kind)
  } else if (kind !== "any") {
    if (typeof val !== "string" || !kind.includes(val)) throwFieldError(eventType, field, kind)
  }
}

function throwFieldError(eventType: string, field: string, kind: FieldKind): never {
  if (kind === "string") {
    throw new TypeError(`Event "${eventType}" needs a string in "${field}".`)
  }
  if (kind === "number") {
    throw new TypeError(`Event "${eventType}" needs a number in "${field}".`)
  }
  if (kind === "boolean") {
    throw new TypeError(`Event "${eventType}" needs a boolean in "${field}".`)
  }
  if (kind === "array") {
    throw new TypeError(`Event "${eventType}" needs an array in "${field}".`)
  }
  if (kind === "any") {
    throw new TypeError(`Event "${eventType}" needs a value in "${field}".`)
  }
  throw new TypeError(`Event "${eventType}" needs one of ${kind.join(", ")} in "${field}".`)
}

/**
 * Validate a decoded frame payload as a typed stream event.
 * Fits the `parse` option of every reader and multiplexer.
 * Known event types are checked against their required and optional fields.
 * Unknown event types and extra fields pass through unchanged.
 * Returns the same object reference without copying.
 */
export function parseEvent(value: unknown): StreamEvent | UnknownEvent {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new TypeError('Event must be a JSON object with a non-empty string in "type".')
  }
  const obj = value as Record<string, unknown>
  if (!Object.hasOwn(obj, "type") || typeof obj.type !== "string" || obj.type.length === 0) {
    throw new TypeError('Event needs a non-empty string in "type".')
  }
  const eventType = obj.type
  if (!Object.hasOwn(EVENT_SPECS, eventType)) {
    return obj as UnknownEvent
  }
  const spec = EVENT_SPECS[eventType as StreamEvent["type"]]
  for (const field in spec.required) {
    checkField(eventType, obj, field, spec.required[field], true)
  }
  if (spec.optional !== undefined) {
    for (const field in spec.optional) {
      checkField(eventType, obj, field, spec.optional[field], false)
    }
  }
  for (const field in BASE_OPTIONAL) {
    checkField(eventType, obj, field, BASE_OPTIONAL[field], false)
  }
  return obj as StreamEvent
}

/** Narrow a parsed event to one of the 12 built-in event types. */
export function isKnownEvent(event: StreamEvent | UnknownEvent): event is StreamEvent {
  return Object.hasOwn(EVENT_SPECS, event.type)
}
