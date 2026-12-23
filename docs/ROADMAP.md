# Roadmap

What exists is in the [changelog](../CHANGELOG.md). This page has what does not.

## Open

| Item | Why it is open | A good first step |
| --- | --- | --- |
| Numbers from a quiet machine | The present ones were taken under load | Run the commands in [PERFORMANCE.md](PERFORMANCE.md#measure-it-yourself) alone, on 0.1.0 and on `main` in turn |
| Growth of the resident memory in long runs | The heap is flat, but 30 minutes are too short to exclude a slow growth | A run of several hours with `process.memoryUsage()` each minute |
| Firefox, Safari, phones, sleep, background tabs | No test ran there | Open the [project page](https://phil8-li.github.io/open-resumable-chat-stream/) and run the lab, then a session against `examples/task-server.mjs` |
| Real networks, TLS, proxies | All tests use loopback or memory | A server behind a real proxy, with a break of the network by hand |
| CPU time of the multiplexer for short text | 0.68 of 0.1.0, the goal was 0.6 | Profile `push` after the scanner: frame, queue entry, position |
| Shared code of `reader.ts` and `session.ts` | Both have a timer for silence and a close with a limit | About 40 lines would go. The rules differ, so compare them first. |

## Will be built when somebody needs it

Expiry of a log by age, compaction by key, a window in bytes, one ordered feed of all streams. `truncate()` and a timer cover the first two today.

## Will not be built here

- **Drivers for databases.** `CheckpointStore` and `restore()` are the seam. The examples show files and IndexedDB.
- **Merge of shared documents, undo, approval.** They need the document. The event `ui.patch` carries `baseRevision` and `author` for them.
- **A binary format.** It breaks older readers and the possibility to read a stream with your eyes.
- **A promise that an effect happens only one time across processes.**
