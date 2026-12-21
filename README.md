# Open Resumable Chat Stream

Decode NDJSON incrementally with strict UTF-8, a per-frame byte limit and a replay cursor. Works with fetch response bytes and Node streams. No server framework or runtime dependencies.

Run `npm ci && npm test && node example.mjs` on Node 22+. The example emits a Unicode message and prints the cursor.

Start sequences at 1. Send frames shaped like `{"stream":"news","sequence":1,"data":"Hello"}`, one per line. Call reader with a cursor and a payload validator, then push each Uint8Array with a synchronous callback returning undefined. Call finish on normal EOF. Store cursor() after delivery. On transport failure, discard the reader and create a new one from the saved cursor. Ask your server for the same stream after afterSequence. Duplicate frames are ignored. A gap, corrupt frame, handler failure or mismatched stream closes the reader.

The sender owns replay storage and access control. Scope cursors to a single authorized stream and make handlers idempotent across crashes. Use ChatNdjsonDecoder directly for asynchronous processing.
