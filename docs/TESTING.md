# Testing

You need Node.js 22 or newer and npm. The only development dependency is TypeScript.

```sh
npm ci
npm run typecheck
npm test
npm run test:integration
```

## Commands

| Command | What it does | Time |
| --- | --- | --- |
| `npm run test:smoke` | `test.mjs` alone: decoder, readers, log, multiplexer as in 0.1.0 | 5 to 60 s |
| `npm test`, `npm run test:regression` | builds, then every `test*.mjs` | 2 to 4 min |
| `npm run test:integration` | ten examples, then the packed archive in an empty project: strict types, every entry point, size limit, and the quick start of the README | 30 s to 4 min |
| `npm run test:front-door` | [Install the commit in the README](#readme-install) and check it against this checkout | Depends on GitHub |
| `npm run test:compatibility` | wire lines and cursors of 0.1.0 | 5 to 60 s |
| `npm run test:performance` | `bench.mjs` and `bench-isolation.mjs`. It prints numbers and has no limit. | 10 to 40 s |
| `npm run stress`, `npm run test:stress` | 100,000 events, 100 streams, 1,000 breaks, a slow consumer, limits of the log | 5 to 30 s |
| `npm run test:soak` | the same, then 1 million events, 10,000 reconnects, 100 ms of added delay, and connections of 100,000 events without a break through the sender, `fetchFrames`, SSE and a session | 1 to 4 min |

The times are from a very busy development machine. A free one is faster. `test:soak` is a long stress run and not hours of real time. How the real soak runs went is in [PERFORMANCE.md](PERFORMANCE.md#memory).

More cases for the whole-stack test: `TASK_SEEDS=500 TASK_FIRST=21 node --test test-tasks.mjs`. Each seed is another schedule of breaks, restarts and evictions, and the same seed gives the same schedule.

More restarts on real files: `DURABLE_EVENTS=1000000 DURABLE_RESTARTS=1000 node --test test-auto-recovery.mjs`.

## README install

`npm run test:front-door` installs the GitHub address from the README in an empty directory. It runs the quick start as printed, compares every line of output, and checks the installed exports, display checkpoints, HTTP error details and durable recovery. In a Git checkout it also checks the README commands at the pinned commit and compares `src/`, `dist/`, `package.json` and `examples/` with `HEAD`. Use a full clone for that comparison.

- `npm run test:front-door -- --offline-pin` installs a Git archive of that same commit without contacting GitHub.
- `npm run test:front-door -- --local` runs `npm pack` on your changes instead. It tests the proposed package without requiring a new pin. Run `npm ci` first for the build.

CI uses `--local` on pull requests and the GitHub install on pushes to `main`. Neither `npm test` nor the integration tests need the GitHub install.

## Which file tests what

| File | Subject | Method |
| --- | --- | --- |
| [test.mjs](../test.mjs), [test-robustness.mjs](../test-robustness.mjs) | Everything that 0.1.0 promised | Unit tests, cuts at each byte, live HTTP. **Do not edit them:** they prove compatibility. |
| [test-wire.mjs](../test-wire.mjs) | Scanner, encoder, events, adapters | The new scanner against a frozen copy of the old decoder: every cut of a corpus and 20,000 random changes |
| [test-http-errors.mjs](../test-http-errors.mjs) | Opt-in HTTP error bodies (`errorDetails`) | Off-by-default parity, header-vs-body precedence, 16 KiB cuts, UTF-8 splits, timeouts, aborts, 1,000-response classification and [examples/http-errors.mjs](../examples/http-errors.mjs) |
| [test-log.mjs](../test-log.mjs) | Log, parts, `restore`, sender | 50,000 random operations against a plain array |
| [test-recovery.mjs](../test-recovery.mjs) | Receive rules, readers, retry, `consumeDurable` | Virtual clock for outages. 100 real `SIGKILL` at four points. |
| [test-auto-recovery.mjs](../test-auto-recovery.mjs) | `openDurableLog` and the file store of [examples/file-durable-recovery.mjs](../examples/file-durable-recovery.mjs) | 1,000,000 events with 1,000 restarts on a disk in memory, 100,000 events with 100 restarts on real files, 192 real `SIGKILL` at 12 steps and at any time, power cuts in a model of a disk |
| [test-two-phase.mjs](../test-two-phase.mjs) | Two-phase effects and bounded replay checks | Failures before and after a write, interrupted transports, snapshots, replay mismatches and callback rejections |
| [test-adversarial.mjs](../test-adversarial.mjs) | Multi-stream epoch swaps, tail cuts, weather station faults and equivalence | Seeded fault schedules (10,000 events × 100 schedules), negative controls, and session abort checks; see also [examples/weather-two-phase.mjs](../examples/weather-two-phase.mjs) and [bench-two-phase.mjs](../bench-two-phase.mjs) |
| [test-display.mjs](../test-display.mjs) | `consumeDisplayed` | 100,000 events with 10,000 random failures of the display, for three kinds of sources, with a fixed seed. A real `SIGKILL` between display and save. The programs of the guide and [examples/display-confirmed.mjs](../examples/display-confirmed.mjs) run, and their wiring has at most 10 lines. |
| [test-mux.mjs](../test-mux.mjs) | Multiplexer and session | 3,000 random schedules of 20 streams against a model. Compiles a strict consumer of 0.1.0. |
| [test-tasks.mjs](../test-tasks.mjs) | All parts together | The state of each client must equal the state of the server |
| [test-docs.mjs](../test-docs.mjs) | This documentation | Runs every JavaScript sample. Every public name and error code must be described, and every link must work. |
| [examples/reply-profile/check.mjs](../examples/reply-profile/check.mjs) | [A chat reply profile](../examples/reply-profile/README.md) | Run `node examples/reply-profile/check.mjs` alone or as part of integration. Compare each recording with its expected result and check invalid fields. |

A test name that begins with a letter and a number, for example `R04`, belongs to a defect that was found before 0.2.0.

[stress.mjs](../stress.mjs) writes a small case with raw bytes when it fails: `node stress.mjs --emit-repro repro.json`.

## Budgets

| Budget | Limit | Check |
| --- | --- | --- |
| Runtime dependencies | 0 | `test-pack.sh` |
| `dist/`, each file with gzip | 120,431 bytes (116,923 measured on Node 22/24 and 117,341 on Node 26 with display-confirmed advancement, opt-in HTTP error details and durable log recovery, plus 3 %) | `test-pack.sh` |
| Bytes in front of a ready chat event, next to a 5.8 MB value | 65,536 | `test-log.mjs` |
| Memory of an acknowledged event after a small collection | 100 bytes | `test-mux.mjs` |
| Memory that an adapter keeps for each chunk that it gave away | 100 bytes | `test-wire.mjs` |
| CPU time of an event | not slower than the version before, in the same process or in turn | `bench-compare.mjs`, by hand |

If a needed change passes a size limit, measure again and change the number in the same commit, with the reason.

The goal for the archive was 70 kB. It has 45 files and about 108 kB, and nothing was removed to reach the goal.

## Site

```sh
node site/aeo-gen.mjs --check
node site/stage.mjs --out .site
node site/check.mjs --only static
node site/aeo-audit.mjs
node site/set-install-pin.mjs --check
```

`site/entity.json` has the facts. `node site/aeo-gen.mjs` writes the other text files and the numbers on the page.
