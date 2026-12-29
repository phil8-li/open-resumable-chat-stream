# Working on Open Resumable Chat Stream

**Purpose.** Carry the events of long tasks from a server to a client over any byte transport, and continue after every break without a missing or a repeated event. Many tasks share one connection, and none holds back another.

If you only use the package, read [README.md](README.md), then the guide for your side: [client, one stream](docs/RECOVERY.md), [client, many streams](docs/MULTIPLEXING.md), [server](docs/SERVER.md). Copy the samples: they run in the tests.

If you change the package, read [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/HANDOFF.md](docs/HANDOFF.md), and go on here.

## Correct integration, in five rules

1. The server gives each run a new `epoch` and marks the last event with `log.end()`.
2. It serves with `page()` or `createFairSender`, sends its headers at once (`flushHeaders()`), and authorizes in `resolve`.
3. The client spreads `...longRunning()` and has `onResync` or `snapshot`. For many streams it uses `createStreamSession`, or a multiplexer with `isolate: true`.
4. The client stores its state and `delivery.cursor` in one write, then calls `ack()`.
5. Effects outside that state use `(stream, epoch, sequence)` as their idempotency key.

## Map

| Path | Content |
| --- | --- |
| `src/` | The source. [What each file does](docs/ARCHITECTURE.md#modules). Receive rules are in `lane.ts` only. |
| `dist/` | Built by `npm run build` and committed. Never edit it. |
| `test*.mjs` | [Which file tests what](docs/TESTING.md#which-file-tests-what) |
| `test-pack.sh` | Installs the packed archive in an empty project |
| `examples/`, `example.mjs` | Programs that check themselves |
| `bench*.mjs`, `stress.mjs` | Numbers and stress |
| `site/` | The project page. `entity.json` has the facts, `aeo-gen.mjs` writes the generated files. Design rules: [DESIGN.md](DESIGN.md) |
| `docs/` | One subject for each page. The table in the README names them. |

## Commands

```sh
npm ci
npm run typecheck
npm test
npm run test:integration
```

Run these before you say that a change is done. [All commands and times](docs/TESTING.md#commands)

## What must not change

- The [11 invariants](docs/ARCHITECTURE.md#invariants).
- Exports, defaults, error codes and results of 0.1.0. `test.mjs` and `test-robustness.mjs` prove them: do not edit these files.
- The [wire format](docs/ARCHITECTURE.md#wire-format) and stored cursors. A new field must be one that an older reader may ignore. Anything else needs an option that is off.
- No runtime dependency. No Node.js import in `src/`. No global state, no network call of its own, no telemetry.
- No payload in errors, statistics and diagnostics.
- `scanner`, `lane`, `parts`, `wire` and `protocol` stay internal.
- The words: delivery is **at least once**. Never promise more.

## Budgets

[Size, memory and time limits](docs/TESTING.md#budgets). The size limit fails `npm run test:integration`.

## Add a feature

1. Look for two real uses. If there is only one, write a sample instead.
2. Decide where the rule lives. A receive rule goes into `lane.ts`, so that all readers have it.
3. Write the failing test first, in the file for the subject. For a rewrite, keep the old code in the test and compare on random input with a fixed seed.
4. Make it an option that is off. Validate it and throw `INVALID_OPTIONS`.
5. Give every new buffer a limit and an answer for the case that it is full.
6. Describe the name in `docs/API.md`, the limit or code in `docs/LIMITS.md`, and the change in `CHANGELOG.md`. `test-docs.mjs` fails otherwise.
7. Run `npm run build` and commit `dist/` with the source.

## Release

[Steps](docs/HANDOFF.md#release). The install address in the README names a commit and is set last, by `node site/set-install-pin.mjs <commit id>`.

## Known traps

- `log.replayAfter()` at the end of an ended log returns nothing. A client never learns the end from it.
- `cursor` of a delivery is a getter. `{ ...delivery }` loses it.
- To continue a run after a server restart, a line must be stored before `append()` on the log that senders read. `openDurableLog` does it. [The order](docs/SERVER.md#continue-the-same-run)
- `maxQueuedBytes` must be more than twice the largest value in parts.
- An event without an `epoch` after a cursor with one asks for a snapshot.
- Without `end` on the server, `longRunning()` reconnects for an hour.
- A call of `push` or `append` from inside its own callback throws.
- [Code that is easy to break](docs/HANDOFF.md#things-that-are-easy-to-break)
- `package-lock.json` must name the public npm registry. Check it after each `npm install`.
