# Maintenance handoff

For the person or the agent that takes over. Read [ARCHITECTURE.md](ARCHITECTURE.md) first, then this page.

## State

| | |
| --- | --- |
| Version | 0.2.1. No tag, no npm release. A release is a commit on `main` that the README names. |
| Tests | [TESTING.md](TESTING.md). They passed on Node.js 22.24, 24.24 and 26.8 on macOS, from a clean clone. |
| Known defects | None. [Known limitations](LIMITS.md#known-limitations) and [missed goals](PERFORMANCE.md#goals-that-were-missed) are listed. |
| Not tested | [COMPATIBILITY.md](COMPATIBILITY.md) |
| Automation | `test.yml`: tests on Linux and macOS. `pages.yml`: checks and publishes `site/` from `main`. |

## Where to look

| A report about | Start in | Then |
| --- | --- | --- |
| A wrong order, a gap, a repeat, an epoch, parts | `src/lane.ts` | the reader or the multiplexer that calls it |
| Bytes, characters, line ends | `src/scanner.ts`, and `src/decoder.ts` for the public decoder | the corpus in `test-wire.mjs` |
| Reconnects, timers, silence | `src/reader.ts` for one stream, `src/session.ts` for many | `src/retry.ts` |
| A stream that stops | `stats(stream)`, then the states in `src/multiplexer.ts` | the window in `src/sender.ts` |
| Priority and fairness | `take()` in `src/sender.ts` | |
| A lost history | `checkGap` and `restore` in `src/replay.ts` | |
| Display-confirmed advancement | `src/display.ts` | `test-display.mjs` |
| Automatic server restart recovery | `src/recovery.ts` | `test-auto-recovery.mjs` |
| Refused HTTP error bodies | `src/http-error.ts` | `fetchFrames` in `src/adapters.ts`, `test-http-errors.mjs` |

A bug in a random test prints its seed. Run it again with that seed.

## Things that are easy to break

- **Two copies of the line reader.** `ChatNdjsonDecoder` is public and gives text. `FrameScanner` is internal and gives frames. Both must agree with the frozen decoder in `test-wire.mjs`.
- **The empty objects that stay alive** (`#shapes` in `reader.ts`, and the same idea in `multiplexer.ts`). Without them, V8 throws compiled code away after each full collection, and the next events cost two to four times as much. A test watches it.
- **The fast path of `next()` in `reader.ts`** delivers a frame from memory without the async generator. The order of pulls must stay that of a generator, also for a pull from inside `parse`.
- **`append()` returns a plain object** with lazy fields. A class would be faster and breaks `{ ...entry }` and `structuredClone`.
- **`Promise.race` against a promise that lives as long as the connection** keeps the result of every race, so every chunk. Give each wait a promise of its own, as `createGate` in `adapters.ts`, `pending` in `reader.ts` and `session.ts` do. A test counts the bytes, and `npm run test:soak` has connections without a break.
- **A timer above 2^31 - 1 ms fires at once.** Every delay is capped before `setTimeout`.
- **Memory:** a slice of a string holds the whole string, and `Buffer.slice()` shares memory. Names and epochs that stay are copied.

## Release

1. Set `version` in `package.json`, `package-lock.json` and `site/entity.json`, and write the section in [CHANGELOG.md](../CHANGELOG.md).
2. Run the [commands](TESTING.md#commands) on Node.js 22, 24 and 26. Commit `dist/`.
3. Update the counts in `site/entity.json`, run `node site/aeo-gen.mjs`, and run the [site checks](TESTING.md#site). Commit.
4. Run `npm run test:front-door -- --local`. Set the install address with `node site/set-install-pin.mjs $(git rev-parse HEAD)` and commit the pin separately. A commit cannot name itself, so it names the commit before. Run `npm run test:front-door -- --offline-pin` before pushing both commits together.
5. After the push, wait for both workflows. `npm run test:front-door` checks the [README install](TESTING.md#readme-install) from GitHub in an empty folder.

To take a release back, restore the earlier package, examples and matching documentation, then repeat the pin and install checks. Users who installed a commit are not affected by later ones.
