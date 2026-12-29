import { ChatProtocolError } from "./decoder.js";
/** Changes only when a reader installs a snapshot, even if the epoch stays the same. */
export const snapshotRevision = Symbol("snapshotRevision");
/** Host code returned a promise where nobody waits for one. Its rejection must not become an unhandled one. */
export function drained(value) {
    if (typeof value?.then !== "function")
        return false;
    Promise.resolve(value).catch(() => { });
    return true;
}
export function eventIdOf(eventId, frame) {
    const id = eventId(frame);
    if (typeof id === "string" && id !== "" && id.length <= 1024)
        return id;
    drained(id);
    throw new ChatProtocolError("Expected eventId to return a text of 1 to 1,024 characters", "INVALID_CALLBACK");
}
