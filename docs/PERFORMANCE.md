# Performance

**These are numbers of a development machine under load, not of a quiet one.** Counts, bytes and sizes do not depend on the load. CPU ratios come from the old and the new version in turn, or in one process. Times in milliseconds are only a guide.

| | |
| --- | --- |
| Before | 0.1.0, commit `4d01e6e` |
| After | 0.2.0, commit `e3b549d`. The compiled JavaScript did not change since. |
| Machine | Apple M5 Pro, 15 cores, 48 GB, macOS 27.2.1 |
| Runtime | Node.js 24.24.0, V8 13.6. No dependency. Load average 80 to 175 from other work. |
| Networks | Loopback only, or no network at all |

**Energy was not measured.** The CPU time below is the nearest value that we have.

"n" is the number of measured rounds. With n = 1 the value is one run, without percentiles. A ratio below 1 is better.

## One task does not hold back the others

100 tasks share one connection. 98 have 1,000 events of about 100 bytes. The consumer of one task is stopped. One task sends a result of 5.8 MB. The run counts events and bytes. n = 1, and each run gives the same counts.

```sh
node bench-isolation.mjs
node bench-isolation.mjs --target <folder with 0.1.0>
```

| | 0.1.0, default | 0.1.0 with `onStreamError` | 0.2.0 with `isolate` and a fair sender |
| --- | --- | --- | --- |
| Events of the 98 working tasks that arrive meanwhile | 6.5 % | 100 % | **100 %** |
| Events of the stopped task that are lost | 0 | 936 of 1,000 | **0** |
| Most bytes in front of a chat event that is ready | 8,858,419 | 8,858,419 | **41,749** |
| Peak of bytes that wait in the receiver | 5,790,521, no limit | the same | 6,551,085, limit 33,554,432 |

## Recovery

| Case | 0.1.0 | 0.2.0 | n |
| --- | --- | --- | --- |
| Clients that survive an outage of 30 s, 5 min and 30 min (200 clients, virtual clock) | 0 % with defaults | 100 % with `longRunning()` | 1 |
| Time until they are back after 30 min | | median 9.5 s, p95 22 s | 200 |
| Most connects in one millisecond, 1,000 clients after an outage (virtual clock) | 1,000 | median 64, p95 72 | 20 |
| Events that arrive with one break after each of 1,001 events | 0.4 % | 100 % | 1 |
| Events that a live process gets twice, 2,000 events, 8 open | 305 | 0 | 1 |
| Clean closes that look like a finished stream, one at each of 153 positions | 5 | 0 | 1 |
| Bytes sent again after a break at 5 MB of a 5.8 MB value | 5,000,000 | 833 | 1 |
| Events lost or repeated in the saved state, process killed 100 times at 4 points | no such function | 0 and 0 | 100 kills |
| Reconnect with 100 ms added on loopback HTTP and the delays of `createRetry()` | | median 128 ms, p95 601 ms | 150 |

The goal for the last row was a p95 of 130 ms. **It is not met on this loaded machine.** In six pairs in turn, 0.1.0 without any delay had a p95 of 177 to 246 ms, so most of the tail comes from the machine.

## Cost of an event

| CPU time | 0.1.0 | 0.2.0 | Ratio | n |
| --- | --- | --- | --- | --- |
| Multiplexer, 100 streams, text of 50 characters | 374 ns | 249 ns | 0.67; in one process 0.69 and 0.68 | 30, 40 |
| Multiplexer, 100 streams, object with 5 fields | 835 ns | 666 ns | 0.80; in one process 0.83 and 0.85 | 30, 40 |
| Multiplexer, 1,000 streams, 10 million events | 3.97 s | 2.71 s | 0.68 | 2 runs |
| `readFrames`, one stream, short text, each acknowledged | 525 ns | 336 ns | 0.64 | 30 |
| 10,000 reconnects, 100 readers, 1 million events | 0.93 s | 0.61 s | 0.66 | 2 runs |
| 100,000 reconnects, 1,000 readers, 10 million events | 10.5 s | 10.6 s | 0.73 to 1.22 in five pairs | 5 runs |
| `append` of text, `append` of an object | 722 ns, 1,825 ns | 533 ns, 1,237 ns | 0.74, 0.68 | 30 |

Values of two runs are their mean. In all these runs, 0 events were missing and 0 repeated. The row with 100,000 reconnects changes with the load. The number of executed instructions, which does not, was 0.61 of 0.1.0 in one run for each side.

## Server

| | 0.1.0 | 0.2.0 | n |
| --- | --- | --- | --- |
| 1,000 clients reconnect and each reads 1,024 events, CPU time | 669 ms with `replayAfter()` | 27 ms with `page()`, p95 40 ms | 30 |
| One page of 10,000 events, CPU time | 7.4 ms | 0.52 ms, p95 1.2 ms | 30 |
| Bytes in front of a chat event that is ready, next to a 5.8 MB value | the whole value | 32,768 | 30 |
| Memory of one idle stream in a sender | | 626 bytes | 1 |

## Memory

| | 0.1.0 | 0.2.0 |
| --- | --- | --- |
| Heap for an idle stream in the multiplexer, 64 KiB chunks | 64.7 KB | below what the run can measure |
| Memory that one kept short string holds | 65,985 bytes | 8,371 bytes |
| Bytes that wait when nobody reads 128 streams | 131 MB | 1,042,525 bytes, with a limit of 1 MiB |
| Finished tasks in one multiplexer | the 1,025th is refused | 100,000 one after the other |

**Soak.** 30.04 real minutes, 100 logs over loopback HTTP, a cut every 2 s: 2,441,000 events, 0 missing, 0 repeated. The heap did not grow (-13.9 MB per hour). The resident memory of the process grew in the first part and then stayed between about 360 and 460 MB. A straight line through it gives 28 MB per hour, above the goal of 5. In two later runs of 20 minutes it moved between 236 and 515 MB, and the line gave 86 and 223 MB per hour. The heap after a full collection was 89.5 MB in all of them. So 20 or 30 minutes are too short for this goal, and a slow growth is not excluded.

**Soak without a break.** 20 real minutes, 60 streams through the sender, `fetchFrames`, SSE and a session, on 41 connections that nobody cut: 1,377,480 events, 0 missing, 0 repeated. Heap and buffers after a full collection: 98.6 MB when the logs were full, 99.7 MB at the end. Resident memory: 11 MB per hour, also above the goal.

**Recovery soak.** 20 real minutes, 50 `consumeDurable` calls, 7 kinds of faults: 783,092 events, 0 wrong states, 0 repeated. Heap 0.26 MB per hour. The resident memory of this process, which also runs the server, grew by 117 MB per hour.

## What became slower or larger

- **Long lines in the bare `ChatNdjsonDecoder`:** 2.0 times the time at 5,000 characters (0.8 µs more for each line), 2.3 times at 20,000. It decodes windows of 16 KiB, so that a kept string does not hold a whole chunk. `reader` and the internal scanner, which also parse, are at 0.79 to 1.09.
- **Peak heap of a short multiplexer run:** 34.8 against 21.3 MiB for 100,000 events (median of 11 runs of `bench-compare.mjs`). In the run with 10 million events both versions peak at about 79 MB.
- **Bundle size:** a consumer of 0.1.0 pays about twice as much for the same function, because it now knows epochs, ends and parts.

| Bundle, minified, then with gzip | 0.1.0 | 0.2.0 |
| --- | --- | --- |
| `readFrames` | 15.4 kB, 5.2 | 32.8 kB, 11.0 |
| `createStreamMultiplexer` | 17.9 kB, 5.8 | 37.6 kB, 12.4 |
| `fetchFrames`, `readResumableFrames`, `longRunning` | | 42.6 kB, 14.0 |
| `consumeDurable`, `fetchFrames`, `longRunning` | | 44.9 kB, 14.8 |
| `createStreamSession`, `createRetry` | | 46.1 kB, 15.5 |
| Server: `createReplayBuffer`, `createFairSender`, `parseStreamRequest` | | 37.1 kB, 12.0 |
| Everything | 41.3 kB, 13.1 | 125.4 kB, 39.8 |

Measured with esbuild 0.28.1 (`--bundle --minify --format=esm`). 1 kB is 1,000 bytes.

## Goals that were missed

| Goal for 0.2.0 | Result | Why |
| --- | --- | --- |
| Multiplexer, text: 0.6 of the CPU time | 0.68 | The scanner alone reaches 0.43. The rest is spread over many small steps. |
| Multiplexer, objects: 0.85 | 0.83 and 0.853 | `JSON.parse` of the payload is most of the time. |
| `append` of an object: 0.5 | 0.68 | The result stays a plain object, as in 0.1.0. |
| 100,000 reconnects: 0.75 | 0.73 to 1.22 | Depends on the load. |
| Reconnect at 100 ms: p95 130 ms | 601 ms | Depends on the load. |
| Growth of the resident memory: 5 MB per hour | 11 to 223 | See the soaks above. |
| Package archive: 70 kB | about 93 kB, 34.7 kB before | Five new entry points and a scanner. |

## Measure it yourself

```sh
npm run test:performance
npm run test:soak
node bench-compare.mjs --baseline <folder with 0.1.0, built> --candidate .
```

`test:performance` runs `bench.mjs` (throughput, one run) and `bench-isolation.mjs`. `test:soak` runs `stress.mjs --challenge`: 1 million events and 10,000 reconnects in less than three minutes. It is a stress run, not hours of real time. `bench-compare.mjs` runs two checkouts in turn, checks that both give the same log of events, and reports time and memory. For 0.1.0 and 0.2.0 the logs are the same. Its times are wall-clock times, so run it on a quiet machine: under our load the same version changed by a factor of ten between rounds.

The tables above, except the first one, come from harnesses that are not in this repository. Each row names its input, so that you can build the case.
