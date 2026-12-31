# Compatibility

Three states: **tested** by the test suite or a repeated check, **checked once** outside the suite, and **not tested**.

## Runtimes

| | State | What ran |
| --- | --- | --- |
| Node.js 22.24, 24.24 and 26.8, macOS 27 on Apple silicon | tested | All tests, all examples, the installed package, from a clean clone |
| Node.js 22, 24 and 26 on Linux, 24 on macOS | tested in CI | All tests, the examples and the installed package, for 0.2.1 |
| Node.js 20 and older | not supported | `engines` asks for 22 |
| Chromium 153, headless, macOS | checked once | A session over HTTP with 8 streams and 12 cuts. `consumeDurable` with IndexedDB, 5,000 events, the browser killed 10 times. Each event arrived once. |
| Chromium, Firefox and Playwright WebKit, headless, Linux x86_64 | checked once | [Both demos, an HTTP session and IndexedDB](#browser-check-on-linux) |
| Safari on macOS and iOS, other browsers | not tested | Safari was not available on the Linux host. Playwright WebKit is not Safari. |
| Phones, background tabs, device sleep | not tested | |
| Energy, on any device | not measured | It needs the power tools of the system with administrator rights, or a phone |
| Windows, Bun, Deno, edge runtimes | not tested | |
| TypeScript 5.9 with `strict`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, `module: nodenext` | tested | The installed package |
| CommonJS `require()` | checked once | Works in Node.js 22.24 and 24.24, which can load ES modules this way. The package has ES modules only. |

## Browser check on Linux

WebKit did not start until its missing libraries (ICU 76, `libxml2.so.2` and `libevent-2.1.so.7`) were supplied separately.

The three headless browsers in Playwright 1.66.1 gave the same protocol results over loopback HTTP:

- The [browser lab](../examples/browser-readable-stream.html) passed all seven checks. It committed six notes over two connections and dropped one repeat. With the slow store and a manual drop, Stop held the cursor at 2. Resume finished at 6, with five backpressure waits in all.
- The [project page](../site/index.html) resumed the message, skipped a repeat, decoded a split emoji and stopped at cursor 4 when event 5 was missing. Neither page logged errors or warnings.
- `createStreamSession` read four streams through `fetch` and `fromReadableStream`. Each delivered events 1–24 in order, with no gaps or repeats. Separately, `consumeDurable` saved state and cursor together in IndexedDB. After 24 completed write transactions, reopening the database returned all 24 events and cursor 24. This was not a browser restart or crash test.

For each reader, the server ended one HTTP response early, then closed the socket mid-response on the next attempt. Both times the last bytes received were the first two bytes of 🌍. Each reader reconnected twice. All three browsers also received a complete 🌍 split across two chunks.

| Playwright build | Chunks in the final 4,584-byte session response | Console on each broken connection |
| --- | ---: | --- |
| Chromium 161.0.8219.4 (1260) | 19 | `net::ERR_INCOMPLETE_CHUNKED_ENCODING` |
| Firefox 162.0.1 (1589, patched) | 11 | No console error. The request failed with `NS_ERROR_NET_PARTIAL_TRANSFER`. |
| WebKit 27.2 (2413, WPE) | 37 | `Connection terminated unexpectedly` |

Chunk counts can vary. In all three browsers, `TextDecoder` in fatal mode rejected invalid UTF-8, an aborted fetch raised `AbortError` and `signal.throwIfAborted()` threw the original reason. `fromReadableStream` released the reader lock on cancellation. It does not need async iteration of streams.

At 1280 × 900, text wrapping and the coffee emoji differed slightly. No controls were clipped.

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
