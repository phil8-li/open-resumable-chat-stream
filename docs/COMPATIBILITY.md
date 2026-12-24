# Compatibility

Three states: **tested** by the test suite or a repeated check, **checked once** by hand, and **not tested**.

## Runtimes

| | State | What ran |
| --- | --- | --- |
| Node.js 22.24, 24.24 and 26.8, macOS 27 on Apple silicon | tested | All tests, all examples, the installed package, from a clean clone |
| Node.js 22, 24 and 26 on Linux, 24 on macOS | in the CI file | See the badge in the [README](../README.md). Version 0.2.0 did not run there before this text was written. |
| Node.js 20 and older | not supported | `engines` asks for 22 |
| Chromium 153, headless, macOS | checked once | A session over HTTP with 8 streams and 12 cuts. `consumeDurable` with IndexedDB, 5,000 events, the browser killed 10 times. Each event arrived once. |
| Firefox, Safari, other browsers | not tested | The code uses `ReadableStream`, `TextDecoder`, `AbortController` and `fetch`. `fromReadableStream` does not need async iteration of streams. |
| Phones, background tabs, device sleep | not tested | |
| Energy, on any device | not measured | It needs the power tools of the system with administrator rights, or a phone |
| Windows, Bun, Deno, edge runtimes | not tested | |
| TypeScript 5.9 with `strict`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, `module: nodenext` | tested | The installed package |
| CommonJS `require()` | checked once | Works in Node.js 22.24 and 24.24, which can load ES modules this way. The package has ES modules only. |

## Transports

| | State |
| --- | --- |
| HTTP on the loopback address with Node.js `http` and `fetch` | tested |
| SSE, both directions, cut at any byte | tested in memory and over loopback |
| `MessageChannel` | tested |
| `WebSocket` | A stand-in in the tests. Lost connections checked once in Chromium 153. |
| `Worker` | types checked, never run |
| TLS, HTTP/2, proxies, mobile networks | not tested |

## Versions of this package

Each row was run with the real 0.1.0 on one side and 0.2.0 on the other.

| | Result |
| --- | --- |
| Reader 0.1.0, server 0.2.0 with `epoch` and `end` | Works. It ignores both. |
| Reader 0.1.0, server 0.2.0 with parts or a notice | Stops with `INVALID_FRAME`. It loses nothing in silence. |
| Reader 0.2.0, log of 0.1.0 | Works |
| Multiplexers of both versions on the same bytes | Same events |
| A cursor from 0.1.0 to 0.2.0 and back | Works. 0.1.0 ignores its `epoch`. |
| Old, new, old, new with a log and a cursor on disk, each step in its own process | 160 events once and in order, with a server that changes too, and with a 0.2.0 server that sends an `epoch` |
| Programs and typed code written for 0.1.0 | Run and compile unchanged. Two exceptions for types are in [MIGRATION.md](MIGRATION.md#types). |

## Related libraries

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) renders Markdown that grows, and [Open GenUI Protocol](https://github.com/phil8-li/open-genui-protocol) renders interfaces that change. Put their events into `data`. Neither is a dependency. A test sends such events across reconnects.
