# Requirements

What this package must do. A change that breaks one of these is wrong, also when all tests pass.

## For the user of an application

1. After a break of seconds or of half an hour, an answer goes on where it stopped. Nothing is missing and nothing is shown twice.
2. A short answer is never shown as a finished one.
3. A large result or a stopped view does not delay the text of another task.
4. A task that the user stops really stops, and the others go on.

## For the developer

1. The first working example takes five minutes: one install command and one file.
2. No runtime dependency. No global state. ES modules with complete types.
3. The core does not know the transport. HTTP, SSE, WebSocket, message ports and objects in memory are adapters.
4. Storage, authorization and the retry policy belong to the application. Each has one small seam: `CheckpointStore`, `resolve`, `Retry`.
5. Every queue, cache and buffer has a limit. Every long operation can be stopped.
6. Every error has a stable `code`. Messages, statistics and diagnostics never hold the content of an event.
7. The package sends nothing anywhere. There is no telemetry.

## Compatibility

Exports, defaults, wire lines and stored cursors of 0.1.0 keep working in both directions, as [COMPATIBILITY.md](COMPATIBILITY.md) lists them. New behavior is an option.

## Promises that we do not make

Delivery is at least once. The package cannot make an effect outside its saved state happen only one time, and the text must never say so.
