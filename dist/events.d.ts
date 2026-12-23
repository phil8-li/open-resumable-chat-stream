type EventBase = {
    /** Task identifier for correlation across concurrent streams. */
    task?: string;
    /** Parent task identifier when this stream is a sub-task. */
    parent?: string;
    /** Event creation timestamp in milliseconds since 1970-01-01T00:00:00Z. */
    at?: number;
};
export type StreamEvent = EventBase & ({
    type: "text.delta";
    id: string;
    text: string;
} | {
    type: "structured.delta";
    id: string;
    delta: unknown;
} | {
    type: "progress";
    id: string;
    done: number;
    total?: number;
    label?: string;
} | {
    type: "tool";
    id: string;
    phase: "started" | "input" | "output" | "finished" | "failed";
    name?: string;
    value?: unknown;
} | {
    type: "task";
    id: string;
    phase: "submitted" | "working" | "input-required" | "completed" | "failed" | "cancelled";
    label?: string;
} | {
    type: "result.partial";
    id: string;
    value: unknown;
} | {
    type: "result.final";
    id: string;
    value: unknown;
} | {
    type: "checkpoint";
    id: string;
    through: number;
    ref?: string;
} | {
    type: "attachment";
    id: string;
    href: string;
    mediaType: string;
    bytes?: number;
    digest?: string;
} | {
    type: "ui.patch";
    surface: string;
    ops: unknown[];
    baseRevision?: number;
    author?: string;
} | {
    type: "cancel";
    target: string;
    reason?: string;
} | {
    type: "error";
    code: string;
    message: string;
    retryable: boolean;
    retryAfterMs?: number;
});
export type UnknownEvent = {
    type: string;
    [field: string]: unknown;
};
/**
 * Validate a decoded frame payload as a typed stream event.
 * Fits the `parse` option of every reader and multiplexer.
 * Known event types are checked against their required and optional fields.
 * Unknown event types and extra fields pass through unchanged.
 * Returns the same object reference without copying.
 */
export declare function parseEvent(value: unknown): StreamEvent | UnknownEvent;
/** Narrow a parsed event to one of the 12 built-in event types. */
export declare function isKnownEvent(event: StreamEvent | UnknownEvent): event is StreamEvent;
export {};
