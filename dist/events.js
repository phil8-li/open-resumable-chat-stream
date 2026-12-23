const TOOL_PHASES = ["started", "input", "output", "finished", "failed"];
const TASK_PHASES = [
    "submitted",
    "working",
    "input-required",
    "completed",
    "failed",
    "cancelled",
];
const BASE_OPTIONAL = {
    task: "string",
    parent: "string",
    at: "number",
};
const EVENT_SPECS = {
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
};
function checkField(eventType, obj, field, kind, required) {
    const has = Object.hasOwn(obj, field);
    const val = has ? obj[field] : undefined;
    if (!has || val === undefined) {
        if (!required)
            return;
        throwFieldError(eventType, field, kind);
    }
    if (kind === "string") {
        if (typeof val !== "string")
            throwFieldError(eventType, field, kind);
    }
    else if (kind === "number") {
        if (typeof val !== "number" || !Number.isFinite(val))
            throwFieldError(eventType, field, kind);
    }
    else if (kind === "boolean") {
        if (typeof val !== "boolean")
            throwFieldError(eventType, field, kind);
    }
    else if (kind === "array") {
        if (!Array.isArray(val))
            throwFieldError(eventType, field, kind);
    }
    else if (kind !== "any") {
        if (typeof val !== "string" || !kind.includes(val))
            throwFieldError(eventType, field, kind);
    }
}
function throwFieldError(eventType, field, kind) {
    if (kind === "string") {
        throw new TypeError(`Event "${eventType}" needs a string in "${field}".`);
    }
    if (kind === "number") {
        throw new TypeError(`Event "${eventType}" needs a number in "${field}".`);
    }
    if (kind === "boolean") {
        throw new TypeError(`Event "${eventType}" needs a boolean in "${field}".`);
    }
    if (kind === "array") {
        throw new TypeError(`Event "${eventType}" needs an array in "${field}".`);
    }
    if (kind === "any") {
        throw new TypeError(`Event "${eventType}" needs a value in "${field}".`);
    }
    throw new TypeError(`Event "${eventType}" needs one of ${kind.join(", ")} in "${field}".`);
}
/**
 * Validate a decoded frame payload as a typed stream event.
 * Fits the `parse` option of every reader and multiplexer.
 * Known event types are checked against their required and optional fields.
 * Unknown event types and extra fields pass through unchanged.
 * Returns the same object reference without copying.
 */
export function parseEvent(value) {
    if (!value || typeof value !== "object" || Array.isArray(value)) {
        throw new TypeError('Event must be a JSON object with a non-empty string in "type".');
    }
    const obj = value;
    if (!Object.hasOwn(obj, "type") || typeof obj.type !== "string" || obj.type.length === 0) {
        throw new TypeError('Event needs a non-empty string in "type".');
    }
    const eventType = obj.type;
    if (!Object.hasOwn(EVENT_SPECS, eventType)) {
        return obj;
    }
    const spec = EVENT_SPECS[eventType];
    for (const field in spec.required) {
        checkField(eventType, obj, field, spec.required[field], true);
    }
    if (spec.optional !== undefined) {
        for (const field in spec.optional) {
            checkField(eventType, obj, field, spec.optional[field], false);
        }
    }
    for (const field in BASE_OPTIONAL) {
        checkField(eventType, obj, field, BASE_OPTIONAL[field], false);
    }
    return obj;
}
/** Narrow a parsed event to one of the 12 built-in event types. */
export function isKnownEvent(event) {
    return Object.hasOwn(EVENT_SPECS, event.type);
}
