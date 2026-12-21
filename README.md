# Open Resumable Chat Stream

Resume NDJSON chat streams after a disconnect. A dependency-free TypeScript reader handles split UTF-8, skips replayed frames, and detects gaps.

[![Tests](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml/badge.svg)](https://github.com/phil8-li/open-resumable-chat-stream/actions/workflows/test.yml) · [MIT License](LICENSE)

## Quickstart

Use Node.js 22 or newer and npm.

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm test
node example.mjs
```

## Read a stream

```js
import { encode, reader } from "./dist/index.js"

const input = reader({ stream: "news", afterSequence: 0 }, String)
const accept = frame => console.log(frame.data)
input.push(encode({ stream: "news", sequence: 1, data: "Hello 🌍" }), accept)
input.finish(accept)
console.log(input.cursor()) // { stream: "news", afterSequence: 1 }
```

## Reconnect

Start sequences at 1. Send frames shaped like `{"stream":"news","sequence":1,"data":"Hello"}`, one per line. Call reader with a cursor and a payload validator, then push each Uint8Array with a synchronous callback returning undefined. Call finish on normal EOF. Store cursor() after delivery. On transport failure, discard the reader and create a new one from the saved cursor. Ask your server for the same stream after afterSequence. Duplicate frames are ignored. A gap, corrupt frame, handler failure or mismatched stream closes the reader.

The sender owns replay storage and access control. Scope cursors to a single authorized stream and make handlers idempotent across crashes. Use ChatNdjsonDecoder directly for asynchronous processing.

## License

Released under the [MIT License](LICENSE).

## Maintainer handoff

The /decoder entry is the bounded UTF-8 reader. The /sequence entry checks ordered frames independently of a transport. Log cursors may skip positions. Delivery sequence numbers must be consecutive.

Read the [handoff](docs/HANDOFF.md), [requirements](docs/REQUIREMENTS.md) and [test guide](docs/TESTING.md).
