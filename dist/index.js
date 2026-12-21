import { ChatNdjsonDecoder, ChatProtocolError } from "./decoder.js";
export * from "./decoder.js";
export function encode(frame) {
    const json = JSON.stringify(frame);
    validate(JSON.parse(json));
    return new TextEncoder().encode(json + "\n");
}
function validate(value) {
    if (!value ||
        typeof value.stream !== "string" ||
        !value.stream ||
        !Number.isSafeInteger(value.sequence) ||
        value.sequence < 1 ||
        !Object.hasOwn(value, "data"))
        throw new ChatProtocolError("Invalid stream frame");
}
/** Start one reader per connection. Commit the returned cursor only after a successful delivery. */
export function reader(initial, parse, maxBytes) {
    const decoder = new ChatNdjsonDecoder(maxBytes);
    const { stream } = initial;
    let last = initial.afterSequence;
    if (!stream || !Number.isSafeInteger(last) || last < 0)
        throw new ChatProtocolError("Invalid cursor");
    let closed = false;
    function deliver(lines, accept) {
        if (closed)
            throw new ChatProtocolError("Reader closed");
        closed = true;
        for (const line of lines) {
            if (!line.trim())
                continue;
            const frame = JSON.parse(line);
            validate(frame);
            if (frame.stream !== stream)
                throw new ChatProtocolError("Wrong stream");
            if (frame.sequence <= last)
                continue;
            if (frame.sequence !== last + 1)
                throw new ChatProtocolError("Missing frame");
            const value = parse(frame.data);
            if (accept({ stream, sequence: frame.sequence, data: value }) !== undefined)
                throw new ChatProtocolError("Expected synchronous callback returning undefined");
            last++;
        }
        closed = false;
    }
    return {
        cursor: () => ({ stream, afterSequence: last }),
        push: (bytes, accept) => deliver(decoder.push(bytes), accept),
        finish(accept) {
            deliver(decoder.finish(), accept);
            closed = true;
        },
    };
}
