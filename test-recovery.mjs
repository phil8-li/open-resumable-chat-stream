import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import { getEventListeners } from "node:events"
import { mkdtemp, rm } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test, { mock } from "node:test"
import { fileURLToPath } from "node:url"
import {
  ChatProtocolError, consumeDurable, createFairSender, createMemoryTransport, createReplayBuffer, createRetry, isRecoverableStreamError,
  longRunning, reader, readFrames, readResumableFrames, ReplayWindowExpiredError, StreamInterruptedError,
} from "./dist/index.js"
import { advance, checkFrame, createLane, dropHeld, HELD, laneCheckpoint, laneCursor, payloadOf } from "./dist/lane.js"
import { createFileStore } from "./examples/node-async-consumer.mjs"

const MB = 8 * 1024 * 1024
const at = (afterSequence, extra) => ({ stream: "s", afterSequence, ...extra })
const code = expected => error => error instanceof ChatProtocolError && error.code === expected

const timed = { timeout: 20_000 }
const text = new TextEncoder()
const line = (sequence, data, extra = {}) => text.encode(JSON.stringify({ stream: "s", sequence, ...extra, data }) + "\n")
const options = { cursor: at(0), parse: value => value }
const turns = async (n = 20) => { for (let i = 0; i < n; i++) await new Promise(resolve => setImmediate(resolve)) }
const interrupted = expected => error => error instanceof StreamInterruptedError && error.code === expected && isRecoverableStreamError(error)
/** Retries at once, and records what the reader reports. */
function instant() {
  const calls = []
  return { calls, next: error => { calls.push(error.code ?? error.message); return 0 }, progress: fresh => { calls.push(fresh) } }
}
async function collect(stream, seen = []) {
  for await (const { frame, ack } of stream) {
    seen.push(frame.data)
    ack()
  }
  return seen
}
/** A seeded generator, so a failure can be repeated. */
function seeded(seed) {
  return () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed / 2 ** 32
  }
}
function virtualClock(t) {
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 0 })
  t.after(() => mock.timers.reset())
  return async (ms, step = 1000) => {
    for (let passed = 0; passed < ms; passed += step) {
      mock.timers.tick(step)
      await turns(4)
    }
  }
}
/** An iterator that yields the given chunks and then runs `tail`. */
function source(chunks, tail = () => ({ done: true }), close = async () => ({ done: true })) {
  let i = 0
  return { [Symbol.asyncIterator]: () => ({ next: async () => i < chunks.length ? { done: false, value: chunks[i++] } : tail(), return: close }) }
}
/** The lines of one value, cut into `count` parts from sequence `first`. */
function partsOf(value, count, first, last = {}) {
  const json = JSON.stringify(value), size = Math.ceil(json.length / count)
  return Array.from({ length: count }, (_, i) => text.encode(JSON.stringify({
    stream: "s", sequence: first + i, ...(i === count - 1 && last), part: i + 1, parts: count, text: json.slice(i * size, (i + 1) * size),
  }) + "\n"))
}

/** Keeps every save, and can be slow. */
function memoryStore(first, saveMs = 0) {
  const saves = []
  let busy = 0
  return {
    saves,
    async load() { return saves.at(-1) ?? first },
    async save(stream, checkpoint) {
      assert.equal(++busy, 1, "two saves at once")
      const copy = structuredClone(checkpoint)
      await new Promise(resolve => setTimeout(resolve, saveMs))
      busy--
      saves.push(copy)
    },
  }
}
const durable = (store, extra) => ({
  stream: "s", store, parse: value => value, initial: () => [], apply: (state, frame) => [...state, frame.data],
  completion: "end", retry: createRetry({ firstDelayMs: 0, baseDelayMs: 1, maxDelayMs: 2 }), ...extra,
})
const numbers = (from, to) => Array.from({ length: to - from + 1 }, (_, i) => from + i)
/** Serves 1..total with an end, and cuts each connection after `every` frames. */
const cutting = (total, every, extra) => async function* ({ afterSequence }) {
  if (afterSequence === total) return yield line(total, total, { ...extra, end: "completed" })
  for (let s = afterSequence + 1; s <= total; s++) {
    yield line(s, s, { ...extra, ...(s === total && { end: "completed" }) })
    if (s % every === 0 && s < total) throw new Error("cut")
  }
}

/** Runs in its own process, reads 60 events and kills itself at a point of the consumer. */
async function crashChild({ dir, point, sequence }) {
  const die = (at, now) => { if (at === point && now === sequence) process.kill(process.pid, "SIGKILL") }
  const store = createFileStore(dir, { beforeRename: ({ cursor }) => { if (cursor.afterSequence >= sequence) die("during save", sequence) } })
  await consumeDurable(durable(store, {
    connect: cutting(60, 7, { epoch: "a" }), saveEveryFrames: 4, saveEveryMs: 5,
    apply(state, frame) { die("before apply", frame.sequence); return [...state, frame.data] },
    onState({ cursor }, stage) {
      if (stage === "applied") die("after apply", cursor.afterSequence)
      else if (cursor.afterSequence >= sequence) die("after save", sequence)
    },
  }))
  process.exit(0)
}

// The crash tests start this file again as a process that kills itself.
if (process.env.RECOVERY_CRASH) await crashChild(JSON.parse(process.env.RECOVERY_CRASH))

// --- Lane rules: one state machine for every reader ---

/** What a reader does with one frame: check, build the value, move on. */
function take(lane, frame, maxBytes = MB) {
  const next = checkFrame(lane, { stream: "s", ...frame })
  if (next === -1) return "duplicate"
  const value = payloadOf(lane, frame, frame.bytes ?? 10, maxBytes)
  advance(lane, frame, next)
  return value === HELD ? "held" : value
}

function refuses(lane, frame, expected) {
  const before = structuredClone(lane)
  assert.throws(() => take(lane, frame), expected)
  assert.deepEqual(lane, before)
}

test("lane: the first epoch is adopted, another or a lost epoch asks for a snapshot", () => {
  const lane = createLane(at(3))
  assert.equal(take(lane, { sequence: 4, epoch: "a", data: 1 }), 1)
  assert.deepEqual(laneCursor(lane), at(4, { epoch: "a" }))
  for (const epoch of ["b", undefined]) {
    // Both a new sequence and one that looks like a duplicate.
    for (const sequence of [2, 5, 9]) {
      refuses(lane, { sequence, epoch, data: 2 }, error => {
        assert.ok(error instanceof ReplayWindowExpiredError)
        assert.deepEqual(
          [error.reason, error.requestedAfterSequence, error.earliestSequence, error.latestSequence, error.epoch, error.stream],
          ["epoch", 4, sequence, sequence, epoch, "s"],
        )
        return true
      })
    }
  }
  assert.equal(take(lane, { sequence: 5, epoch: "a", data: 2 }), 2)
})

test("lane: nothing follows an end, and a repeated last frame teaches the end", () => {
  const lane = createLane(at(0))
  take(lane, { sequence: 1, data: 1 })
  take(lane, { sequence: 2, end: "failed", data: 2 })
  assert.equal(lane.end, "failed")
  refuses(lane, { sequence: 3, data: 3 }, code("STREAM_ENDED"))
  refuses(lane, { sequence: 9, data: 3 }, code("STREAM_ENDED"))
  assert.equal(take(lane, { sequence: 1, data: 1 }), "duplicate")
  for (const sequence of [2 ** 53, Infinity, 2.5, NaN, 0]) refuses(lane, { sequence, data: 3 }, code("INVALID_SEQUENCE"))
  // The first end stays, also when a repeated frame carries another one or none.
  for (const end of ["completed", undefined]) assert.equal(take(lane, { sequence: 2, end, data: 2 }), "duplicate")
  assert.equal(lane.end, "failed")

  const resumed = createLane(at(2))
  assert.equal(take(resumed, { sequence: 1, end: "completed", data: 1 }), "duplicate")
  assert.equal(resumed.end, undefined)
  assert.equal(take(resumed, { sequence: 2, end: "completed", data: 2 }), "duplicate")
  assert.equal(resumed.end, "completed")
  refuses(createLane(at(2)), { sequence: 1, cursor: 0, data: 1 }, code("INVALID_CURSOR"))
})

test("lane: parts keep their order, one total and one checkpoint", () => {
  const lane = createLane(at(3, { cursor: 30, epoch: "a" }))
  const part = (sequence, part, text, extra) => ({ sequence, part, parts: 3, epoch: "a", data: text, bytes: 40, ...extra })
  refuses(lane, part(4, 2, "x"), code("INVALID_FRAME"))
  assert.equal(take(lane, part(4, 1, '{"a":')), "held")
  assert.deepEqual([laneCursor(lane).afterSequence, laneCheckpoint(lane)], [4, at(3, { cursor: 30, epoch: "a" })])
  refuses(lane, part(5, 3, "x"), code("INVALID_FRAME"))
  refuses(lane, part(5, 2, "x", { parts: 4 }), code("INVALID_FRAME"))
  refuses(lane, { sequence: 5, epoch: "a", data: 1 }, code("INVALID_FRAME"))
  assert.equal(take(lane, part(4, 1, "x")), "duplicate")
  assert.equal(take(lane, part(5, 2, '"雨"')), "held")
  assert.equal(lane.heldBytes, 80)

  dropHeld(lane)
  dropHeld(lane)
  assert.deepEqual([lane.heldBytes, laneCursor(lane)], [0, at(3, { cursor: 30, epoch: "a" })])

  take(lane, part(4, 1, '{"a":'))
  take(lane, part(5, 2, '"雨"'))
  refuses(lane, part(6, 3, "]"), code("INVALID_JSON"))
  assert.deepEqual(take(lane, part(6, 3, "}", { cursor: 99, end: "completed" })), { a: "雨" })
  assert.deepEqual([lane.heldBytes, lane.held, lane.end], [0, undefined, "completed"])
  assert.deepEqual(laneCheckpoint(lane), at(6, { cursor: 99, epoch: "a" }))
})

test("lane: a value that did not arrive in full leaves no trace of its epoch", () => {
  const first = { sequence: 4, part: 1, parts: 2, epoch: "a", data: "[1," }
  const lane = createLane(at(3))
  take(lane, first)
  // The sender continues inside this run, but nothing of the run is applied yet.
  assert.deepEqual([laneCursor(lane), laneCheckpoint(lane)], [at(4, { epoch: "a" }), at(3)])
  dropHeld(lane)
  assert.deepEqual([laneCursor(lane), laneCheckpoint(lane)], [at(3), at(3)])
  assert.equal(take(lane, { sequence: 4, epoch: "b", data: 1 }), 1)
  assert.deepEqual(laneCheckpoint(lane), at(4, { epoch: "b" }))

  // Any mix of whole values, abandoned values and duplicates: the checkpoint is the last whole value.
  const random = seeded(42)
  for (let round = 0; round < 500; round++) {
    const mixed = createLane(at(0))
    let position = at(0)
    for (let step = 0; step < 8; step++) {
      const epoch = position.epoch ?? (random() < 0.5 ? "a" : undefined), sequence = position.afterSequence + 1
      if (random() < 0.5) {
        const parts = 2 + Math.floor(random() * 3), arrived = 1 + Math.floor(random() * (parts - 1))
        for (let part = 1; part <= arrived; part++) take(mixed, { sequence: position.afterSequence + part, epoch, part, parts, data: "1" })
        assert.deepEqual(laneCheckpoint(mixed), position)
        dropHeld(mixed)
      } else {
        take(mixed, { sequence, epoch, data: 1 })
        position = at(sequence, epoch && { epoch })
      }
      assert.deepEqual(laneCheckpoint(mixed), position)
      if (sequence > 1) assert.equal(take(mixed, { sequence: 1, epoch: position.epoch, data: 1 }), "duplicate")
    }
  }

  const sync = reader(at(0), () => { throw new Error("parse") })
  const [one, two] = partsOf("abc", 2, 1, { end: "completed" }).map(bytes => text.encode(new TextDecoder().decode(bytes).replace('"part"', '"epoch":"a","part"')))
  sync.push(one, () => {})
  assert.deepEqual(sync.cursor(), at(0))
  assert.throws(() => sync.push(two, () => {}), /parse/)
  assert.deepEqual(sync.cursor(), at(0))
})

test("lane: the parts of one value share one byte limit", () => {
  const lane = createLane(at(0))
  const part = (n, bytes) => ({ sequence: n, part: n, parts: 3, data: "1", bytes })
  take(lane, part(1, 40), 100)
  take(lane, part(2, 40), 100)
  assert.throws(() => take(lane, part(3, 21), 100), code("FRAME_BYTE_LIMIT"))
  assert.equal(take(lane, part(3, 20), 100), 111)
  const early = createLane(at(0))
  assert.throws(() => take(early, part(1, 101), 100), code("FRAME_BYTE_LIMIT"))
  assert.equal(early.held, undefined)
})

// --- Run identity ---

test("R01 a restart asks for a snapshot, whether the new run is longer or shorter than the cursor", async () => {
  const runB = length => Array.from({ length }, (_, i) => line(i + 1, `new${i + 1}`, { epoch: "b" }))
  for (const length of [2, 3, 6]) {
    for (const overlap of [0, 3]) {
      // A server that only compares numbers, as every 0.1.0 server does.
      const connect = ({ afterSequence }) => source(runB(length).slice(Math.max(0, afterSequence - overlap)))
      const stream = readResumableFrames(connect, { ...options, cursor: at(3, { epoch: "a" }) })
      const seen = []
      if (length - 3 + overlap > 0) {
        await assert.rejects(collect(stream, seen), error => error instanceof ReplayWindowExpiredError && error.reason === "epoch" && error.epoch === "b")
        assert.equal(stream.stats().resyncRequired, 1)
      }
      assert.deepEqual(seen, [])
    }
  }
  // A server that knows its epoch refuses the cursor itself.
  const frames = [1, 2, 3, 4].map(sequence => ({ stream: "s", sequence, data: sequence }))
  const { connect } = createMemoryTransport({ frames, epoch: "b" })
  await assert.rejects(readResumableFrames(connect, { ...options, cursor: at(1, { epoch: "a" }) }).next(), error => error.reason === "epoch")
})

test("R01 the first epoch goes into the checkpoint, and losing it asks for a snapshot", async () => {
  const stream = readFrames(source([line(1, "a", { epoch: "x", cursor: 7 }), line(2, "b", { epoch: "x" }), line(3, "c")]), options)
  const first = (await stream.next()).value
  assert.deepEqual(first.frame, { stream: "s", sequence: 1, cursor: 7, epoch: "x", data: "a" })
  assert.deepEqual(first.ack(), at(1, { cursor: 7, epoch: "x" }))
  assert.deepEqual((await stream.next()).value.ack(), at(2, { cursor: 7, epoch: "x" }))
  await assert.rejects(stream.next(), error => error.reason === "epoch" && error.epoch === undefined)

  const sync = reader(at(1, { epoch: "a" }), String)
  assert.throws(() => sync.push(line(2, "b", { epoch: "b" }), () => {}), error => error.reason === "epoch")
  assert.deepEqual(sync.cursor(), at(1, { epoch: "a" }))
})

test("onResync replaces the state, continues without a delay and refuses a snapshot that expires at once", timed, async () => {
  const asked = [], events = []
  let state = ["old1", "old2", "old3"]
  const stream = readResumableFrames(cursor => {
    asked.push(cursor)
    return source([line(cursor.epoch === "b" ? 5 : 4, "new", { epoch: "b" })])
  }, {
    ...options, cursor: at(3, { epoch: "a" }), backoffMs: () => assert.fail("no delay for a resync"), maxQueuedFrames: 4,
    onDiagnostic: event => events.push(event.type),
    onResync(error) {
      assert.equal(error.reason, "epoch")
      state = ["snapshot"]
      return at(4, { epoch: "b" })
    },
  })
  for await (const { frame, ack } of stream) { state.push(frame.data); ack() }
  assert.deepEqual(state, ["snapshot", "new"])
  assert.deepEqual(asked, [at(3, { epoch: "a" }), at(4, { epoch: "b" })])
  assert.deepEqual(events, ["resync_required"])
  assert.equal(stream.stats().resyncRequired, 1)

  let snapshots = 0
  const useless = readResumableFrames(() => source([line(9, "x", { epoch: "c" })]), {
    ...options, cursor: at(3, { epoch: "a" }), onResync: () => { snapshots++; return at(4, { epoch: "b" }) },
  })
  await assert.rejects(useless.next(), error => error.reason === "epoch")
  assert.equal(snapshots, 1)
  // Dropped connections, heartbeats and duplicates between two refusals are no progress. A new event is.
  for (const [between, progress] of [[[], false], [["\n"], false], [[line(4, "x", { epoch: "b" })], false], [[line(5, "x", { epoch: "b" })], true]]) {
    let connections = 0, calls = 0
    const stream = readResumableFrames(async function* ({ epoch }) {
      connections++
      if (epoch === "a" || connections > 3) return yield line(9, "x", { epoch: `run${connections}` })
      for (const bytes of between) yield typeof bytes === "string" ? text.encode(bytes) : bytes
      throw new Error("ECONNRESET")
    }, {
      ...options, cursor: at(3, { epoch: "a" }), retry: instant(), keepDeliveries: true, maxQueuedFrames: 4,
      onResync: () => { if (++calls === 3) throw new RangeError("enough"); return at(4, { epoch: "b" }) },
      shouldReconnect: error => error.message === "ECONNRESET",
    })
    await assert.rejects(collect(stream), error => progress ? error.message === "enough" || error.reason === "epoch" : error.reason === "epoch")
    assert.equal(calls, progress ? 2 : 1)
  }
  await assert.rejects(readResumableFrames(() => source([line(9, "x", { epoch: "c" })]), {
    ...options, cursor: at(3, { epoch: "a" }), onResync: () => ({ stream: "other", afterSequence: 0 }),
  }).next(), code("INVALID_CURSOR"))
})

test("a second restart while the task is quiet asks for a second snapshot, and a server that refuses each one still stops", timed, async t => {
  let now = 0
  const clock = performance.now
  performance.now = () => now
  t.after(() => { performance.now = clock })
  for (const [lived, connections, snapshots] of [[499, 2, 1], [500, 11, 10]]) {
    const calls = { connections: 0, snapshots: 0 }
    const stream = readResumableFrames(async function* ({ epoch }) {
      const run = ++calls.connections
      if (epoch !== `run${run}`) return yield line(9, "x", { epoch: `run${run}` })
      if (run === 11) return yield line(5, "at last", { epoch, end: "completed" })
      now += lived
      yield text.encode("\n") // the server took the snapshot, but the task is quiet
      yield line(9, "x", { epoch: "another" }) // and then it starts again
    }, { ...options, ...longRunning(), cursor: at(3, { epoch: "run0" }), onResync: () => at(4, { epoch: `run${++calls.snapshots + 1}` }) })
    if (snapshots === 1) await assert.rejects(collect(stream), { code: "REPLAY_WINDOW_EXPIRED" })
    else assert.deepEqual(await collect(stream), ["at last"])
    assert.deepEqual(calls, { connections, snapshots })
  }
})

test("two restarts between two heartbeats of a quiet task, with a sender at its defaults", timed, async t => {
  const pass = virtualClock(t), clock = performance.now
  performance.now = () => Date.now()
  t.after(() => { performance.now = clock })
  // A server may write an empty line after its headers, or only the headers. The first heartbeat comes after 15 s.
  for (const [first, quiet, snapshots] of [["\n", 10_000, 2], ["", 10_000, 2], ["\n", 400, 1], ["", 400, 1]]) {
    let run = 0, log, sender, asked = 0
    const restart = () => {
      log = createReplayBuffer({ stream: "s", epoch: `run${++run}` })
      log.append(run)
      sender?.close()
    }
    restart()
    const stream = readResumableFrames(async (cursor, signal) => {
      const mine = sender = createFairSender({ resolve: () => log, signal })
      mine.request({ type: "open", ...cursor })
      return (async function* () { if (first) yield text.encode(first); yield* mine })()
    }, { ...options, ...longRunning({ random: () => 0 }), onResync: () => { asked++; return log.latestCursor() } })
    const all = collect(stream).catch(error => error.code)
    await pass(1000)
    restart()
    await pass(quiet, 100)
    restart()
    await pass(1000, 100)
    log.end("done")
    await turns()
    assert.deepEqual([await all, asked], [snapshots === 2 ? [1, "done"] : "REPLAY_WINDOW_EXPIRED", snapshots], `${JSON.stringify(first)}, ${quiet} ms`)
  }
  // A server that takes its time to refuse each snapshot is still refusing.
  let asked = 0
  const slow = readResumableFrames(async function* ({ epoch }) {
    yield text.encode("\n")
    await new Promise(resolve => setTimeout(resolve, 2000))
    yield line(9, "x", { epoch: `not ${epoch}` })
  }, { ...options, ...longRunning(), cursor: at(3, { epoch: "a" }), onResync: () => { asked++; return at(4, { epoch: "b" }) } })
  const refused = assert.rejects(slow.next(), { code: "REPLAY_WINDOW_EXPIRED" })
  await pass(10_000)
  await refused
  assert.equal(asked, 1)
})

test("a repaired connection is reported with its first bytes, not with the next event", timed, async () => {
  const events = [], states = []
  let connections = 0, append
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    if (++connections === 2) throw new Error("ECONNREFUSED")
    if (connections === 1) { yield line(1, "a"); throw new Error("ECONNRESET") }
    assert.equal(afterSequence, 1)
    yield text.encode("\n")
    yield new Promise(resolve => { append = resolve })
  }, { ...options, ...longRunning({ wait: async () => {} }), onDiagnostic: event => { events.push(event.type); states.push([event.type, event.attempt]) } })
  const all = collect(stream)
  await turns()
  const quiet = ["connected", "recoverable_error", "reconnect_scheduled", "recoverable_error", "reconnect_scheduled", "connected"]
  assert.deepEqual(events, quiet)
  assert.deepEqual(states.filter(([type]) => type === "connected"), [["connected", 0], ["connected", 2]])
  append(line(2, "b", { end: "completed" }))
  assert.deepEqual([await all, events], [["a", "b"], [...quiet, "reconnect_succeeded"]])
  // A reader of 0.1.0 does not know this event, so it needs the new option.
  const old = []
  await collect(readResumableFrames(() => source([line(1, "a")]), { ...options, onDiagnostic: event => old.push(event) }))
  assert.deepEqual(old, [])
})

test("a resync voids open deliveries, and a snapshot that fails follows the retry policy", timed, async () => {
  let connections = 0, snapshots = 0
  const stream = readResumableFrames(({ afterSequence, epoch }) => {
    connections++
    if (epoch === "b") return source([line(afterSequence + 1, "tail", { epoch, end: "completed" })])
    return source([line(1, "old", { epoch: "a" }), line(1, "new", { epoch: "b" })])
  }, {
    ...options, completion: "end", retry: instant(), keepDeliveries: true, maxQueuedFrames: 4,
    async onResync(error, signal) {
      assert.equal(signal.aborted, false)
      if (++snapshots < 3) throw new TypeError("fetch failed")
      return at(7, { epoch: "b" })
    },
  })
  const old = (await stream.next()).value
  const tail = (await stream.next()).value
  assert.throws(old.ack, code("INVALID_ACK"))
  assert.deepEqual(tail.ack(), at(8, { epoch: "b" }))
  assert.equal((await stream.next()).done, true)
  assert.deepEqual([snapshots, connections, stream.stats().queuedFrames], [3, 4, 0])
})

// --- Retry ---

test("R02 1,000 drops with progress between them do not use up the retries", timed, async () => {
  const retry = createRetry({ firstDelayMs: 0, baseDelayMs: 0 })
  let connections = 0
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    connections++
    yield line(afterSequence + 1, afterSequence + 1, afterSequence === 1000 && { end: "completed" })
    if (afterSequence < 1000) throw new Error("socket closed")
  }, { ...options, completion: "end", retry })
  assert.equal((await collect(stream)).length, 1001)
  assert.equal(connections, 1001)
  await collect(readResumableFrames(async function* ({ afterSequence }) {
    yield line(afterSequence + 1, 1)
    if (afterSequence < 20) throw new Error("socket closed")
  }, { ...options, maxReconnects: Infinity }))
})

// 4,000 clock steps with 1,000 timers. It takes 8 s alone on Node 22, and longer beside the other test files.
test("R03 1,000 clients spread their reconnects over an outage", { timeout: 120_000 }, async t => {
  const tick = virtualClock(t)
  const arrivals = new Map(), random = seeded(3)
  let recovered = 0
  for (let i = 0; i < 1000; i++) {
    let started = false
    void collect(readResumableFrames(async function* () {
      if (!started) { started = true; throw new Error("down") }
      const now = Date.now()
      arrivals.set(now, (arrivals.get(now) ?? 0) + 1)
      if (now < 2000) throw new Error("down")
      yield line(1, "x", { end: "completed" })
    }, { ...options, completion: "end", retry: createRetry({ random }) })).then(() => { recovered++ })
  }
  await turns()
  await tick(50, 1)
  assert.ok(Math.max(...arrivals.values()) <= 100, `${Math.max(...arrivals.values())} first connects in one millisecond`)
  await tick(40_000, 10)
  assert.equal(recovered, 1000)
  assert.ok(Math.max(...arrivals.values()) <= 100, `${Math.max(...arrivals.values())} connects in one tick`)
})

test("createRetry: growing full jitter, Retry-After, progress and a clock that ignores sleep", () => {
  let now = 0
  const retry = createRetry({ random: () => 1, now: () => now })
  const steps = n => Array.from({ length: n }, () => retry.next(new Error("down")))
  assert.deepEqual(steps(9), [20, 500, 1000, 2000, 4000, 8000, 16_000, 30_000, 30_000])
  retry.progress(false)
  assert.deepEqual(steps(1), [30_000])
  retry.progress(true)
  assert.deepEqual(steps(2), [20, 500])
  assert.equal(retry.next({ retryAfterMs: 90_000 }), 90_020)
  assert.equal(createRetry({ random: () => 1 }).next({ retryAfterMs: 2 ** 31 - 1 }), 2 ** 31 - 1, "a longer timer fires at once")
  assert.deepEqual([-1, NaN, Infinity, "5"].map(retryAfterMs => retry.next({ retryAfterMs })), [2000, 4000, 8000, 16_000])

  retry.progress(true)
  let awake = 0
  retry.next()
  now += 2 * 3_600_000 // the lid was closed
  assert.notEqual(retry.next(), undefined)
  for (; retry.next() !== undefined; awake++) now += 30_000
  assert.ok(awake >= 115 && awake <= 120, `${awake} steps of 30 s`)

  const never = createRetry({ giveUpAfterMs: Infinity, now: () => (now += 1e9) })
  for (let i = 0; i < 2000; i++) assert.ok(never.next() <= 30_000)
  assert.equal(createRetry({ giveUpAfterMs: 0 }).next(new Error("down")), undefined)
  const short = createRetry({ firstDelayMs: 5000, maxDelayMs: 1000, random: () => 1 })
  assert.deepEqual([short.next(), short.next(), short.next(), short.next({ retryAfterMs: 3000 })], [1000, 500, 1000, 4000])
  for (const bad of [{ firstDelayMs: -1 }, { maxDelayMs: Infinity }, { baseDelayMs: NaN }, { giveUpAfterMs: "1" }, { random: 1 }, { wait: 1 }]) {
    assert.throws(() => createRetry(bad), code("INVALID_OPTIONS"))
  }
})

test("retry replaces the numeric options, reports progress and may wait on its own", timed, async () => {
  for (const [bad, message] of [
    [{ retry: instant(), maxReconnects: 1 }, /retry.*maxReconnects.*backoffMs/],
    [{ retry: instant(), backoffMs: 0 }, /retry.*maxReconnects.*backoffMs/],
    [{ retry: { next() {} } }, /retry policy/], [{ retry: null }, /retry policy/],
    [{ completion: "eol" }, /completion/], [{ idleTimeoutMs: 0 }, /idleTimeoutMs/], [{ connectTimeoutMs: Infinity }, /connectTimeoutMs/],
    [{ closeTimeoutMs: -1 }, /closeTimeoutMs/], [{ onResync: 1 }, /onResync/], [{ maxReconnects: -Infinity }, /maxReconnects/],
  ]) {
    await assert.rejects(readResumableFrames(() => assert.fail("must not connect"), { ...options, ...bad }).next(),
      error => code("INVALID_OPTIONS")(error) && message.test(error.message))
  }
  const calls = [], waits = []
  let connections = 0
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    if (++connections === 2) throw new Error("refused")
    if (connections === 3) { yield text.encode("\n"); throw new Error("heartbeat only") }
    yield new Uint8Array(0)
    yield line(afterSequence + 1, connections)
    if (connections === 1) throw new Error("cut")
  }, {
    ...options,
    retry: {
      next(error) { calls.push(error.message); return 5 }, progress(fresh) { calls.push(fresh) },
      async wait(ms, signal) { waits.push(ms, signal.aborted) },
    },
  })
  assert.deepEqual(await collect(stream), [1, 4])
  assert.deepEqual(calls, [false, true, "cut", "refused", false, "heartbeat only", false, true])
  assert.deepEqual(waits, [5, false, 5, false, 5, false])

  const cause = new Error("last")
  const gaveUp = readResumableFrames(() => { throw cause }, { ...options, retry: { next() {}, progress() {} } })
  await assert.rejects(gaveUp.next(), error => error === cause)
  assert.equal(gaveUp.stats().reconnects, 0)
  // A mistake in the host is not an outage, so it is not retried.
  const bug = new Error("bug in progress()")
  await assert.rejects(readResumableFrames(() => source([line(1, 1)]), { ...options, retry: { next: () => assert.fail(), progress() { throw bug } } }).next(), error => error === bug)
  // A policy without a delay must not stop the event loop.
  const controller = new AbortController(), stopped = new Error("stop")
  setTimeout(() => controller.abort(stopped), 20)
  await assert.rejects(readResumableFrames(() => { throw cause }, { ...options, retry: instant(), signal: controller.signal }).next(), error => error === stopped)
  for (const wrong of [
    () => [], () => undefined, () => null, () => 42, () => "text", () => true, async () => undefined, async () => "text", async () => ({}),
    () => ({ [Symbol.asyncIterator]: 1 }), () => ({ [Symbol.asyncIterator]() {} }),
  ]) {
    for (const extra of [{ maxReconnects: Infinity }, { retry: instant() }]) {
      let attempts = 0
      await assert.rejects(readResumableFrames(() => { attempts++; return wrong() }, { ...options, ...extra }).next(), code("INVALID_OPTIONS"))
      assert.equal(attempts, 1)
    }
  }
})

// --- Completion ---

test("R04 a clean close is complete only with an end", timed, async () => {
  const lines = [1, 2, 3].map(i => line(i, i, i === 3 && { end: "completed" }))
  const parts = partsOf({ big: "雨".repeat(40) }, 4, 4, { end: "failed" })
  const all = Buffer.concat(lines), whole = Buffer.concat([line(1, 1), line(2, 2), line(3, 3), ...parts])
  for (const [log, count, end] of [[all, 3, "completed"], [whole, 4, "failed"]]) {
    for (let cut = 0; cut <= log.length; cut++) {
      const single = readFrames(source([log.subarray(0, cut)]), { ...options, completion: "end" })
      const seen = [], complete = cut >= log.length - 1 // only the last LF is missing: the line is whole
      if (complete) await collect(single, seen)
      else await assert.rejects(collect(single, seen), interrupted("STREAM_INCOMPLETE"))
      assert.deepEqual([seen.length === count, single.ended()], [complete, complete ? end : undefined])
    }
    // The same cuts with reconnects: nothing is missing, nothing repeats.
    for (let cut = 1; cut < log.length; cut += 7) {
      let connections = 0
      const offsets = [0]
      log.forEach((byte, i) => { if (byte === 10) offsets.push(i + 1) })
      const stream = readResumableFrames(({ afterSequence }) => source([log.subarray(offsets[afterSequence], ++connections === 1 ? cut : undefined)]),
        { ...options, completion: "end" })
      assert.equal((await collect(stream)).length, count)
      const needed = cut === log.length - 1 ? 1 : 2
      assert.deepEqual([connections, stream.stats().reconnects, stream.stats().bufferedBytes], [needed, needed - 1, 0])
    }
  }
})

test("R04 a last line without LF counts when it is whole, and only a cut line is an interruption", timed, async () => {
  const ending = { ...options, completion: "end" }, bare = bytes => bytes.subarray(0, -1)
  // A server that joins its lines with LF and closes would otherwise be asked for its last event for an hour.
  const joined = Buffer.concat([line(1, "a"), bare(line(2, "b", { end: "failed" }))])
  const stream = readResumableFrames(() => source([joined]), { ...ending, retry: { next: () => assert.fail("no reconnect"), progress() {} } })
  assert.deepEqual([await collect(stream), stream.ended()], [["a", "b"], "failed"])
  // Without an end, the event counts and the next connection continues after it.
  const asked = []
  const cut = readResumableFrames(cursor => { asked.push(cursor.afterSequence); return source([asked.length === 1 ? bare(line(1, "a")) : line(2, "b", { end: "completed" })]) },
    { ...ending, maxReconnects: 1 })
  assert.deepEqual([await collect(cut), asked], [["a", "b"], [0, 1]])
  // Bad data does not become good by asking again.
  for (const [last, code] of [[line(5, "x"), "SEQUENCE_GAP"], [text.encode('{"stream":"t","sequence":1,"data":1}\n'), "WRONG_STREAM"], [text.encode('{"stream":"s"}\n'), "INVALID_FRAME"]]) {
    await assert.rejects(readFrames(source([bare(last)]), ending).next(), { code })
  }
  await assert.rejects(readFrames(source([bare(line(1, "x"))]), { ...ending, parse() { throw new SyntaxError("mine") } }).next(), /mine/)
  // The same for bytes that no character has. A character that was cut is only a cut, wherever the chunks end.
  const head = text.encode('{"stream":"s","sequence":2,"data":"雨')
  for (const [last, bad] of [[[0xff, 0xfe], true], [[0xc3, 0x28], true], [[0xed, 0xa0, 0x80], true], [[0xe9, 0x9b], false], [[0xf0, 0x9f, 0x8c], false]]) {
    for (const start of [new Uint8Array(0), head]) for (const size of [1, 7, 999]) for (const retry of [true, false]) {
      const wire = Buffer.concat([line(1, "a"), start, Uint8Array.from(last)]), seen = []
      const chunks = Array.from({ length: Math.ceil(wire.length / size) }, (_, i) => wire.subarray(i * size, (i + 1) * size))
      let connections = 0
      const stream = retry ? readResumableFrames(() => { connections++; return source(chunks) }, { ...ending, maxReconnects: 3 }) : readFrames(source(chunks), ending)
      await assert.rejects(collect(stream, seen), bad ? code("INVALID_UTF8") : interrupted("STREAM_INCOMPLETE"), `${last}, chunks of ${size}`)
      assert.deepEqual([seen, connections], [["a"], retry ? bad ? 1 : 4 : 0])
    }
  }
})

test("R04 an end finishes the stream while the connection stays open, also for a client that resumes at the end", timed, async () => {
  for (const completion of ["eof", "end"]) {
    let closed = 0
    const open = chunks => source(chunks, () => new Promise(() => {}), async () => { closed++; throw new Error("a late close error is not a stream error") })
    const last = line(2, "b", { end: "cancelled", epoch: "a" })
    const stream = readFrames(open([Buffer.concat([line(1, "a", { epoch: "a" }), last, line(3, "after")])]), { ...options, completion })
    assert.deepEqual(await collect(stream), ["a", "b"])
    const resumed = readFrames(open([last]), { ...options, completion, cursor: at(2, { epoch: "a" }) })
    assert.deepEqual(await collect(resumed), [])
    assert.deepEqual([closed, stream.ended(), resumed.ended(), resumed.stats().duplicatesSuppressed], [2, "cancelled", "cancelled", 1])
  }
  // A value that arrived in part is never "complete", also with the old rule.
  await assert.rejects(collect(readFrames(source(partsOf("abc", 2, 1).slice(0, 1)), options)), interrupted("STREAM_INCOMPLETE"))
  const sync = reader(at(0), String)
  sync.push(partsOf("abc", 2, 1)[0], () => assert.fail())
  assert.deepEqual(sync.cursor(), at(0))
  assert.throws(() => sync.finish(() => {}), interrupted("STREAM_INCOMPLETE"))
})

// --- Silence and stuck sockets ---

test("R05 a silent connection is replaced, and a slow consumer does not count as silence", timed, async t => {
  const tick = virtualClock(t)
  const frames = [1, 2, 3].map(sequence => ({ stream: "s", sequence, data: sequence, ...(sequence === 3 && { end: "completed" }) }))
  const transport = createMemoryTransport({ frames, epoch: "a", faults: [{ type: "silence", stream: "s", sequence: 2 }] })
  const signals = []
  const stream = readResumableFrames((cursor, signal) => { signals.push(signal); return transport.connect(cursor, signal) },
    { ...options, ...longRunning({ random: () => 1 }) })
  const seen = []
  const run = (async () => {
    for await (const { frame, ack } of stream) {
      seen.push([Date.now(), frame.data])
      if (frame.sequence === 1) await new Promise(resolve => setTimeout(resolve, 600_000))
      ack()
    }
  })()
  await turns()
  await tick(1_800_000)
  await run
  // The consumer held the reader for 600 s. The 45 s start after that.
  assert.deepEqual(seen.map(([, data]) => data), [1, 2, 3])
  assert.ok(seen[1][0] >= 645_000 && seen[1][0] <= 650_000, `recovered at ${seen[1][0]} ms`)
  assert.deepEqual([signals.length, signals.every(signal => signal.aborted), stream.stats().recoverableErrors], [2, true, 1])
})

test("R05 heartbeats keep a quiet connection, and empty chunks do not", timed, async t => {
  const tick = virtualClock(t)
  let connections = 0
  const beat = (bytes, count) => {
    let sent = 0
    return source([], () => new Promise(resolve => {
      if (sent++ < count) setTimeout(resolve, 30_000, { done: false, value: bytes })
    }))
  }
  const quiet = readResumableFrames(() => { connections++; return beat(text.encode("\n"), 40) }, { ...options, idleTimeoutMs: 45_000, maxReconnects: 0 })
  const failed = assert.rejects(quiet.next(), interrupted("IDLE_TIMEOUT"))
  await tick(40 * 30_000 + 44_000)
  assert.equal(quiet.stats().recoverableErrors, 0)
  await tick(3000)
  await failed
  const empty = readFrames(beat(new Uint8Array(0), 40), { ...options, idleTimeoutMs: 45_000 })
  const started = Date.now()
  const rejected = assert.rejects(empty.next(), interrupted("IDLE_TIMEOUT"))
  await tick(46_000)
  await rejected
  assert.equal(Date.now() - started, 46_000)
  assert.equal(connections, 1)
})

test("a connect that hangs is replaced, and its late connection is closed", timed, async t => {
  const tick = virtualClock(t)
  let connections = 0, late, closed = 0
  const stream = readResumableFrames(async () => {
    if (++connections === 1) return new Promise(resolve => { late = resolve })
    return source([line(1, "x", { end: "completed" })])
  }, { ...options, ...longRunning() })
  const run = collect(stream)
  await turns()
  await tick(16_000)
  assert.deepEqual(await run, ["x"])
  late(source([], undefined, async () => { closed++ }))
  await turns()
  assert.deepEqual([connections, closed], [2, 1])
})

test("R06 a close that never settles delays neither recovery nor break for long", timed, async () => {
  for (const closeTimeoutMs of [undefined, 40]) {
    let connections = 0
    const never = () => new Promise(() => {})
    const stream = readResumableFrames(() => ++connections === 1
      ? source([line(1, 1)], () => { throw new Error("reset") }, never)
      : source([line(2, 2), line(3, 3)], never, never), { ...options, closeTimeoutMs })
    const start = performance.now(), times = []
    for await (const { frame, ack } of stream) {
      times.push(performance.now() - start)
      ack()
      if (frame.sequence === 2) break
    }
    const total = performance.now() - start, limit = closeTimeoutMs ?? 500
    assert.ok(times[1] >= limit - 5, `${times[1]} ms`)
    assert.ok(total >= 2 * limit - 10 && total < 2 * limit + 2000, `${total} ms`)
    assert.equal(connections, 2)
  }
})

test("leaving a blocked source leaves no close timer, and an abort ends a close that hangs", timed, async () => {
  const never = () => new Promise(() => {})
  const timers = () => process.getActiveResourcesInfo().filter(name => name === "Timeout").length
  const before = timers()
  for (const leave of [stream => stream.return(), stream => stream.throw(new Error("left")).catch(() => {})]) {
    for (const waiting of [true, false]) {
      const stream = readFrames(source([line(1, 1)], never, never), { ...options, closeTimeoutMs: 60_000 })
      if (waiting) (await stream.next()).value.ack()
      const pull = waiting ? stream.next() : undefined
      await turns(1)
      await leave(stream)
      await pull?.catch(() => {})
      assert.equal(timers(), before)
    }
  }
  // The reader is closing a failed connection when the consumer leaves or aborts.
  for (const how of ["return", "abort"]) {
    const controller = new AbortController(), reason = new Error("stop")
    const stream = readResumableFrames(() => source([], () => { throw new Error("reset") }, never), { ...options, closeTimeoutMs: 60_000, signal: controller.signal })
    const pull = stream.next()
    await turns(2)
    if (how === "abort") { controller.abort(reason); await assert.rejects(pull, error => error === reason) }
    else { await stream.return(); assert.equal((await pull).done, true) }
    assert.equal(timers(), before)
  }
  // The consumer left with break, and the source does not answer the close.
  const controller = new AbortController(), start = performance.now()
  setTimeout(() => controller.abort(new Error("stop")), 20)
  for await (const { ack } of readFrames(source([line(1, 1)], never, never), { ...options, closeTimeoutMs: 10_000, signal: controller.signal })) { ack(); break }
  assert.ok(performance.now() - start < 5000)
  assert.equal(timers(), before)
  // A second return() does not cut the first one short, so the error of the close still arrives.
  const slow = readFrames(source([line(1, 1)], never, () => new Promise((_, reject) => { setTimeout(reject, 20, new Error("close failed")) })), options)
  ;(await slow.next()).value.ack()
  const leaving = slow.return()
  await turns(1)
  const [first, second] = await Promise.allSettled([leaving, slow.return()])
  assert.deepEqual([first.reason?.message, second.value], ["close failed", { value: undefined, done: true }])
})

test("without the new options connect gets the host's own signal; with them one signal per connection", timed, async () => {
  const { signal } = new AbortController()
  const seen = []
  const connect = (_, given) => { seen.push(given); return source([line(1, 1, { end: "completed" })]) }
  await collect(readResumableFrames(connect, { ...options, signal }))
  await collect(readResumableFrames(connect, options))
  await collect(readResumableFrames(connect, { ...options, signal, idleTimeoutMs: 1000 }))
  assert.equal(seen[0], signal)
  assert.equal(seen[1], undefined)
  assert.ok(seen[2] instanceof AbortSignal && seen[2] !== signal && seen[2].aborted)

  // A healthy source closes before our own abort, so leaving the loop is not an error.
  const controller = new AbortController()
  let own
  const body = (_, given) => { own = given; return new ReadableStream({ start(c) { given.addEventListener("abort", () => c.error(given.reason)); c.enqueue(line(1, 1)) } }) }
  for await (const { ack } of readResumableFrames(body, { ...options, signal: controller.signal, idleTimeoutMs: 1000 })) { ack(); break }
  assert.equal(own.aborted, true)
  const reason = new Error("stop")
  const stopped = readResumableFrames(body, { ...options, signal: controller.signal, idleTimeoutMs: 1000 })
  ;(await stopped.next()).value.ack()
  const pull = stopped.next()
  await turns(1)
  controller.abort(reason)
  await assert.rejects(pull, error => error === reason)
  assert.equal(own.reason, reason)
})

// --- Open deliveries ---

test("R07 eight open deliveries survive a reconnect and nothing repeats", timed, async () => {
  const asked = []
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    asked.push(afterSequence)
    for (let s = afterSequence + 1; s <= 20; s++) {
      yield line(s, s, { epoch: "a" })
      if (s % 5 === 0 && s < 20) throw new Error("socket closed")
    }
  }, { ...options, maxQueuedFrames: 8, backpressure: "wait", keepDeliveries: true, retry: instant() })
  const seen = [], open = []
  for await (const delivery of stream) {
    seen.push(delivery.frame.data)
    open.push(delivery)
    if (open.length === 8) for (const { ack } of open.splice(0)) ack()
  }
  assert.deepEqual(seen, Array.from({ length: 20 }, (_, i) => i + 1))
  assert.deepEqual(asked, [0, 5, 10, 15])
  // The last batch is still open after the normal end, and it can still be acknowledged.
  assert.deepEqual([open.length, stream.stats().queuedFrames], [4, 4])
  assert.throws(open[1].ack, code("INVALID_ACK"))
  assert.deepEqual(open.map(({ ack }) => ack().afterSequence), [17, 18, 19, 20])
  assert.deepEqual([stream.stats().queuedFrames, stream.stats().queuedBytes], [0, 0])
})

test("pulls without await keep their order across frames in memory, waits, errors and calls from inside parse", timed, async () => {
  const batches = [[1, 2, 3], [4], [5, 6, 7]].map(batch => Buffer.concat(batch.map(i => line(i, i))))
  const stream = readFrames(source(batches, () => { throw new Error("cut") }), { ...options, maxQueuedFrames: 9 })
  const pulls = await Promise.allSettled(Array.from({ length: 10 }, () => stream.next()))
  assert.deepEqual(pulls.map(({ value, reason }) => reason?.message ?? value.value?.frame.data ?? "done"), [1, 2, 3, 4, 5, 6, 7, "cut", "done", "done"])

  let nested
  const inside = readFrames(source(batches), { ...options, maxQueuedFrames: 9, parse(value) { if (value === 2) nested = inside.next(); return value } })
  await inside.next()
  const second = await inside.next()
  assert.deepEqual([second.value.frame.data, (await nested).value.frame.data, (await inside.next()).value.frame.data], [2, 3, 4])

  // A pull from inside parse comes before every pull that starts later, also when each parse pulls again.
  for (const [again, expected] of [[1, ["p1", "p2", "n2", "p3", "p4"]], [3, ["p1", "p2", "n2", "p3", "p4", "n3", "n4"]]]) {
    const order = [], all = []
    const pull = name => { all.push(stream.next().then(({ value }) => { order[value.frame.sequence - 1] = name })) }
    const stream = readFrames(source([Buffer.concat(numbers(1, 8).map(i => line(i, i)))]), {
      ...options, maxQueuedFrames: 9, parse(value) { if (value > 1 && value < 2 + again) pull(`n${value}`); return value },
    })
    pull("p1")
    await all[0]
    for (const name of ["p2", "p3", "p4"]) pull(name)
    for (const one of all) await one // Parse adds more while this runs.
    assert.deepEqual(order, expected)
  }

  // An error behind a delivered frame reaches the next pull, not the one before it, and ends the stream.
  const bad = readFrames(source([Buffer.concat([line(1, 1), line(3, 3), line(4, 4)])]), { ...options, maxQueuedFrames: 9 })
  const [one, gap, after] = await Promise.allSettled([bad.next(), bad.next(), bad.next()])
  assert.deepEqual([one.value.value.frame.data, gap.reason.code, after.value.done], [1, "SEQUENCE_GAP", true])
})

test("R15 a delivery shows its checkpoint before ack", async () => {
  const wire = [line(1, 1, { cursor: 10 }), line(2, 2), line(3, 3, { cursor: 30, epoch: "a" })]
  for await (const delivery of readFrames(source(wire), options)) {
    const { ack } = delivery
    const { cursor } = delivery
    assert.deepEqual(Object.keys(delivery), ["frame", "ack"])
    delivery.frame.sequence = 99
    delivery.cursor.afterSequence = 99
    assert.deepEqual(delivery.cursor, cursor)
    assert.deepEqual(ack(), cursor)
    assert.deepEqual(ack(), delivery.cursor)
  }
  const twice = readFrames(source(wire), { ...options, maxQueuedFrames: 2 })
  await twice.next()
  const second = (await twice.next()).value
  assert.deepEqual(second.cursor, at(2, { cursor: 10 }))
  assert.throws(second.ack, code("INVALID_ACK"))
  await twice.return()
  assert.deepEqual(second.cursor, at(2, { cursor: 10 }))
})

test("R17 one outage with several attempts is one recovery time", timed, async () => {
  let connections = 0
  const events = []
  const stream = readResumableFrames(async function* () {
    if (++connections <= 4) throw new Error("down")
    yield line(1, 1)
  }, { ...options, maxReconnects: 5, backoffMs: 25, onDiagnostic: event => events.push(event) })
  await collect(stream)
  const { lastRecoveryMs, maxRecoveryMs, totalRecoveryMs } = stream.stats()
  assert.ok(lastRecoveryMs >= 95, `${lastRecoveryMs} ms`)
  assert.deepEqual([maxRecoveryMs, totalRecoveryMs], [lastRecoveryMs, lastRecoveryMs])
  assert.equal(events.filter(event => event.type === "reconnect_succeeded").length, 1)
})

// --- Values in parts ---

test("R18 a value in 360 parts with a cut after every part is one delivery and one checkpoint", timed, async () => {
  const value = { rows: Array.from({ length: 500 }, (_, i) => [i, "雨 🌍", `"q${i}"`]) }
  const lines = [line(1, "before"), ...partsOf(value, 360, 2, { cursor: 900 }), line(362, "after", { end: "completed" })]
  let sent = 0, connections = 0
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    connections++
    sent += lines[afterSequence].length
    yield lines[afterSequence]
    if (afterSequence < 361) { yield lines[afterSequence + 1].subarray(0, 9); throw new Error("cut") }
  }, { ...options, completion: "end", keepDeliveries: true, retry: instant() })
  const cursors = []
  for await (const { frame, cursor, ack } of stream) {
    if (frame.sequence === 361) assert.deepEqual(frame.data, value)
    cursors.push(cursor)
    ack()
  }
  assert.deepEqual(cursors, [at(1), at(361, { cursor: 900 }), at(362, { cursor: 900 })])
  assert.deepEqual([connections, sent], [362, Buffer.concat(lines).length])
  assert.equal(stream.stats().framesDelivered, 3)
})

test("R18 without keepDeliveries, or after a crash, the value starts again", timed, async () => {
  const value = "0123456789".repeat(20), lines = partsOf(value, 10, 1, { end: "completed" })
  const asked = []
  let connections = 0
  const connect = async function* ({ afterSequence }) {
    asked.push(afterSequence)
    yield Buffer.concat(lines.slice(afterSequence, ++connections === 1 ? 6 : undefined))
    if (connections === 1) throw new Error("cut")
  }
  const stream = readResumableFrames(connect, options)
  assert.deepEqual(await collect(stream), [value])
  assert.deepEqual(asked, [0, 0])

  const half = readFrames(source([Buffer.concat(lines.slice(0, 6))], () => new Promise(() => {})), options)
  void half.next()
  await turns(2)
  assert.ok(half.stats().bufferedBytes > 100)
  await half.return()
  assert.equal(half.stats().bufferedBytes, 0)
  await assert.rejects(readFrames(source(lines), { ...options, maxQueuedBytes: 300 }).next(), code("QUEUE_BYTE_LIMIT"))
  await assert.rejects(readFrames(source(lines), { ...options, maxBytes: 300 }).next(), code("FRAME_BYTE_LIMIT"))
  const bad = lines.map(bytes => bytes.slice())
  bad[9][bad[9].lastIndexOf(34) - 1] = 48
  await assert.rejects(readFrames(source(bad), options).next(), code("INVALID_JSON"))
})

test("a notice on the wire is an expiry or a refusal, only for this stream", async () => {
  const notice = extra => text.encode(JSON.stringify({ stream: "s", notice: "expired", reason: "ahead", requested: 9, earliest: 1, latest: 6, epoch: "b", ...extra }) + "\n")
  const next = chunk => readFrames(source([chunk]), options).next()
  await assert.rejects(next(notice()), error => {
    assert.ok(error instanceof ReplayWindowExpiredError)
    assert.deepEqual([error.reason, error.requestedAfterSequence, error.earliestSequence, error.latestSequence, error.epoch], ["ahead", 9, 1, 6, "b"])
    return true
  })
  await assert.rejects(next(notice({ notice: "refused" })), code("REQUEST_REJECTED"))
  await assert.rejects(next(notice({ stream: "t" })), code("WRONG_STREAM"))
})

test("10,000 reconnects leave no listener on the host's signal and no timer", { timeout: 60_000 }, async () => {
  const { signal } = new AbortController()
  const timers = () => process.getActiveResourcesInfo().filter(name => name === "Timeout").length
  const before = timers()
  let most = 0
  const stream = readResumableFrames(async function* ({ afterSequence }) {
    if (afterSequence % 1000 === 0) most = Math.max(most, getEventListeners(signal, "abort").length)
    yield line(afterSequence + 1, 1, afterSequence === 10_000 && { end: "completed" })
    if (afterSequence < 10_000) throw new Error("cut")
  }, { ...options, ...longRunning({ firstDelayMs: 0 }), signal })
  assert.equal((await collect(stream)).length, 10_001)
  assert.deepEqual([stream.stats().reconnects, most, getEventListeners(signal, "abort").length], [10_000, 1, 0])
  assert.ok(timers() <= before, `${timers()} timers, ${before} before`)
})

// --- Durable consumer ---

test("consumeDurable saves state, cursor and end together, in batches, and returns at once when it is done", timed, async () => {
  const store = memoryStore(undefined, 3), stages = { applied: 0, committed: 0 }
  const result = await consumeDurable(durable(store, {
    connect: cutting(500, 7, { epoch: "a" }), saveEveryFrames: 16, saveEveryMs: 60_000, onState: (_, stage) => { stages[stage]++ },
  }))
  assert.deepEqual(result, { state: numbers(1, 500), cursor: at(500, { epoch: "a" }), end: "completed" })
  for (const { state, cursor, end } of store.saves) {
    assert.deepEqual([state.length, state.at(-1), end], [cursor.afterSequence, cursor.afterSequence, cursor.afterSequence === 500 ? "completed" : undefined])
  }
  assert.ok(store.saves.length >= 500 / 32 && store.saves.length <= 500 / 16 + 1, `${store.saves.length} saves`)
  assert.deepEqual(stages, { applied: 500, committed: store.saves.length })
  assert.deepEqual(await consumeDurable(durable(store, { connect: () => assert.fail("no connection") })), result)
})

test("consumeDurable saves on time while the next pull is open, and when the byte queue is full", timed, async () => {
  for (const extra of [{ saveEveryMs: 20 }, { saveEveryMs: 60_000, maxQueuedBytes: 100 }]) {
    const store = memoryStore(), controller = new AbortController(), reason = new Error("done")
    const run = consumeDurable(durable(store, {
      ...extra, signal: controller.signal, connect: () => source([line(1, 1), line(2, 2), line(3, 3)], () => new Promise(() => {})),
    }))
    const deadline = Date.now() + 5000
    while ((store.saves.at(-1)?.state.length ?? 0) < 2 && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 5))
    controller.abort(reason)
    await assert.rejects(run, error => error === reason)
    assert.ok(store.saves.at(-1).state.length >= 2)
  }
})

test("consumeDurable does not wait for the timer when the queue fills up during a save", timed, async () => {
  // Two events start a save. During it the third fits into the byte queue and the fourth does not, also not
  // after the first two are acknowledged. Only a save of the third makes room.
  const lines = [line(1, "a".repeat(15)), line(2, "b".repeat(15)), line(3, "c".repeat(25)), line(4, "d".repeat(95), { end: "completed" })]
  const store = memoryStore(undefined, 20), start = performance.now()
  const { cursor } = await consumeDurable(durable(store, { connect: () => source(lines), saveEveryFrames: 2, saveEveryMs: 15_000, maxQueuedBytes: 180 }))
  assert.ok(performance.now() - start < 10_000)
  assert.deepEqual([cursor, store.saves.map(({ state }) => state.length)], [at(4), [2, 3, 4]])
})

test("consumeDurable checks a stored checkpoint before it believes its end", timed, async () => {
  const run = (stored, extra) => consumeDurable(durable(memoryStore(stored), { connect: () => assert.fail("no connection"), ...extra }))
  for (const stored of [
    { cursor: { stream: "t", afterSequence: 5 }, end: "completed" }, { cursor: at(-1), end: "completed" }, { end: "completed" },
    { cursor: at(5, { epoch: "" }), end: "completed" }, { cursor: at(5), end: null }, { cursor: at(5), end: "done" }, {}, "",
  ]) await assert.rejects(run(typeof stored === "string" ? stored : { state: [], ...stored }), code("INVALID_CURSOR"))
  let loads = 0
  for (const stream of ["", undefined, 7]) {
    await assert.rejects(run(undefined, { stream, store: { load: async () => { loads++ }, save: async () => {} } }), code("INVALID_CURSOR"))
  }
  assert.equal(loads, 0)
  assert.deepEqual((await run({ state: ["x"], cursor: at(5), end: "failed" })).state, ["x"])
})

test("consumeDurable stops with the first error, never repeats a save and waits for the write in progress", timed, async () => {
  const broken = new Error("disk full")
  let saves = 0
  const failing = { load: async () => undefined, save: async () => { saves++; throw broken } }
  const applied = []
  await assert.rejects(consumeDurable(durable(failing, {
    connect: () => source([line(1, 1), line(2, 2)], () => new Promise(() => {})), saveEveryFrames: 2, onState: (_, stage) => applied.push(stage),
  })), error => error === broken)
  assert.deepEqual([saves, applied], [1, ["applied", "applied"]])
  await assert.rejects(consumeDurable(durable({ load: async () => undefined, save() { throw broken } }, { connect: cutting(3, 9) })), error => error === broken)

  const bug = new Error("bug in apply"), store = memoryStore(undefined, 30)
  let calls = 0
  await assert.rejects(consumeDurable(durable(store, {
    connect: cutting(9, 100), saveEveryFrames: 2, apply(state, frame) { if (frame.sequence === 5) { calls++; throw bug } return [...state, frame.data] },
  })), error => error === bug)
  // Frame 5 arrives while the second save runs. The call settles after that write, and nothing is saved later.
  assert.deepEqual([calls, store.saves.map(({ state }) => state)], [1, [[1, 2], [1, 2, 3, 4]]])
  await assert.rejects(consumeDurable(durable(memoryStore(), { connect: cutting(9, 100), apply: async () => [] })), code("INVALID_CALLBACK"))
  await assert.rejects(consumeDurable(durable(memoryStore({ state: [], cursor: { stream: "t", afterSequence: 0 } }), { connect: cutting(9, 100) })), code("INVALID_CURSOR"))
  for (const bad of [{ saveEveryFrames: 0 }, { saveEveryMs: Infinity }, { store: {} }, { apply: 1 }]) {
    await assert.rejects(consumeDurable(durable(memoryStore(), { connect: cutting(9, 100), ...bad })), code("INVALID_OPTIONS"))
  }
})

test("consumeDurable stores a snapshot before the first tail frame, and learns an end that it missed", timed, async () => {
  const store = memoryStore({ state: ["old"], cursor: at(1, { epoch: "a" }) })
  let sent = 0
  const extra = {
    connect: cursor => {
      if (cursor.epoch === "b") sent = Math.max(sent, store.saves.length)
      return cutting(12, 3, { epoch: "b" })(cursor)
    },
    snapshot: async error => { assert.equal(error.reason, "epoch"); return { state: ["snapshot"], cursor: at(10, { epoch: "b" }) } },
  }
  const result = await consumeDurable(durable(store, extra))
  assert.deepEqual(result, { state: ["snapshot", 11, 12], cursor: at(12, { epoch: "b" }), end: "completed" })
  assert.deepEqual(store.saves[0], { state: ["snapshot"], cursor: at(10, { epoch: "b" }) })
  assert.ok(sent >= 1)
  await assert.rejects(consumeDurable(durable(memoryStore({ state: [], cursor: at(1, { epoch: "a" }) }), { ...extra, snapshot: undefined })), error => error.reason === "epoch")

  // A snapshot that arrives after the abort must not overwrite what another consumer saved in the meantime.
  const late = memoryStore({ state: ["old"], cursor: at(1, { epoch: "a" }) }), controller = new AbortController()
  let answer
  const run = consumeDurable(durable(late, { ...extra, signal: controller.signal, snapshot: () => new Promise(resolve => { answer = resolve }) }))
  while (!answer) await turns(1)
  controller.abort(new Error("stop"))
  await assert.rejects(run, /stop/)
  answer({ state: ["late"], cursor: at(10, { epoch: "b" }) })
  await turns()
  assert.deepEqual(late.saves, [])

  const missed = memoryStore({ state: ["all"], cursor: at(12, { epoch: "b" }) })
  assert.deepEqual(await consumeDurable(durable(missed, extra)), { state: ["all"], cursor: at(12, { epoch: "b" }), end: "completed" })
  assert.equal(missed.saves.length, 1)
})

test("consumeDurable: SIGKILL at four points, 25 times each, repeats and loses nothing in the saved state", { timeout: 300_000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), "orcs-crash-"))
  t.after(() => rm(root, { recursive: true, force: true }))
  const random = seeded(17), jobs = []
  for (const point of ["before apply", "after apply", "during save", "after save"]) {
    for (let i = 0; i < 25; i++) jobs.push({ point, sequence: 1 + Math.floor(random() * 59) })
  }
  const env = { ...process.env }
  delete env.NODE_TEST_CONTEXT
  const run = job => new Promise((resolve, reject) => {
    let errors = ""
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url)], { env: { ...env, RECOVERY_CRASH: JSON.stringify(job) }, stdio: ["ignore", "ignore", "pipe"] })
    child.stderr.on("data", chunk => { errors += chunk })
    child.on("error", reject).on("close", (status, signal) => resolve({ status, signal, errors }))
  })
  let killed = 0
  await Promise.all(Array.from({ length: 4 }, async () => {
    for (let job; (job = jobs.pop());) {
      const dir = await mkdtemp(join(root, "run-"))
      const first = await run({ ...job, dir })
      assert.equal(first.signal, "SIGKILL", `${job.point} at ${job.sequence}: ${first.errors}`)
      killed++
      const second = await run({ dir })
      assert.equal(second.status, 0, second.errors)
      assert.deepEqual(await createFileStore(dir).load("s"), { state: numbers(1, 60), cursor: at(60, { epoch: "a" }), end: "completed" })
    }
  }))
  assert.equal(killed, 100)
})

// --- Types ---

test("typed code from 0.1.0 compiles, also code that builds the types itself", { timeout: 120_000 }, async () => {
  // Not at the top: the crash test starts this file 200 times.
  const { default: ts } = await import("typescript")
  const file = fileURLToPath(new URL("./old-consumer.ts", import.meta.url))
  const program = `
    import { readFrames, readResumableFrames, type Cursor, type FrameDelivery, type FrameStream, type ResumableConnect, type StreamStats } from "./dist/index.js"
    export function wrap(gen: AsyncGenerator<FrameDelivery<string>, void, unknown>, stats: () => StreamStats): FrameStream<string> {
      return Object.assign(gen, { stats })
    }
    export const fake: FrameDelivery<string> = { frame: { stream: "s", sequence: 1, data: "x" }, ack: () => ({ stream: "s", afterSequence: 1 }) }
    export async function use(connect: ResumableConnect, source: AsyncIterable<Uint8Array>): Promise<Cursor[]> {
      const options = { cursor: { stream: "s", afterSequence: 0 }, parse: String }
      const streams: FrameStream<string>[] = [readResumableFrames(connect, options), readFrames(source, options)]
      const seen: Cursor[] = []
      for (const stream of streams) for await (const { frame, ack } of stream) if (frame.data) seen.push(ack())
      // New code reads the new members without a check.
      const stream = readFrames(source, options)
      for await (const { cursor } of stream) seen.push(cursor)
      const end: "completed" | "failed" | "cancelled" | undefined = stream.ended()
      return end ? seen : []
    }`
  const settings = { strict: true, noEmit: true, types: [], target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext }
  const host = ts.createCompilerHost(settings), { readFile, fileExists } = host
  host.readFile = name => name === file ? program : readFile(name)
  host.fileExists = name => name === file || fileExists(name)
  host.getSourceFile = (name, version) => { const content = host.readFile(name); return content === undefined ? undefined : ts.createSourceFile(name, content, version) }
  const problems = ts.getPreEmitDiagnostics(ts.createProgram([file], settings, host))
  assert.deepEqual(problems.map(({ messageText }) => ts.flattenDiagnosticMessageText(messageText, "\n")), [])
})
