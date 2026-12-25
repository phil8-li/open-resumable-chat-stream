import assert from "node:assert/strict"
import test from "node:test"
import {
  consumeTwoPhase, createFairSender, createReplayBuffer, createReplayCheck, createRetry, createStreamMultiplexer,
  createStreamSession, encode, readFrames, readResumableFrames, settlePending, StreamInterruptedError,
} from "./dist/index.js"
import {
  checkSchedule, createRandom, createVerifier, createWorkload, fault, FAULTS, position, randomSchedule, runEquivalence, SEED,
} from "./bench-two-phase.mjs"

const limits = { timeout: 30_000 }
const parse = value => value
const accept = () => "accepted"
const tick = () => new Promise(resolve => setImmediate(resolve))
const interruption = () => new StreamInterruptedError("connection lost", "STREAM_INCOMPLETE")
async function* bytes(...chunks) { yield* chunks }

/** Waits for a condition of another task, without a clock. */
async function until(condition) {
  while (!condition()) await tick()
}

/** The run of a fictional weather station: two readings, and the end. */
const READINGS = [["A", 10, 21.5], ["B", 40, 19], ["done", 99, 0]]
const at = (stream, n, epoch = "run-1") => ({ stream, afterSequence: n, ...(n > 0 && { cursor: READINGS[n - 1][1] }), epoch })
const positions = Array.from({ length: 4 }, (_, n) => at("station-a", n))

function stationLog(stream = "station-a", epoch = "run-1", note = "☀ 21 °C") {
  const log = createReplayBuffer({ stream, epoch })
  for (const [id, cursor, celsius] of READINGS) {
    if (id === "done") log.end({ id, celsius, note }, "completed", cursor)
    else log.append({ id, celsius, note }, cursor)
  }
  return log
}

/** A connection to one log. It throws when the log no longer has the history. */
function serve(log, cursor) {
  log.replayOrThrow(cursor)
  return log.page(cursor).bytes
}

/** What a consumer without any stream makes of the same readings. */
const FROM_SCRATCH = READINGS.map(([id, , celsius]) => `${id}:${celsius}`)
/** An outside system without protection against repeats. */
const write = (ledger, { data }) => { ledger.push(`${data.id}:${data.celsius}`) }

function watchRejections(t) {
  const leaks = [], record = error => leaks.push(error)
  process.on("unhandledRejection", record)
  t.after(() => process.off("unhandledRejection", record))
  return leaks
}

// ---- 1. Several streams, a change of run, and late acknowledgements ----

/** Deliveries of one stream of a multiplexer, as an iterable. `ended` is set by the test, as a session does it. */
function inbox() {
  const queue = [], waiting = []
  let over = false
  return {
    push(delivery) {
      if (waiting.length > 0) waiting.shift()({ done: false, value: delivery })
      else queue.push(delivery)
      if (delivery.frame.end !== undefined) over = true
    },
    next: () => new Promise(resolve => {
      if (queue.length > 0) resolve({ done: false, value: queue.shift() })
      else if (over) resolve({ done: true, value: undefined })
      else waiting.push(resolve)
    }),
    async return() { return { done: true, value: undefined } },
    [Symbol.asyncIterator]() { return this },
  }
}

for (const isolate of [false, true]) {
  test(`multiplexer, isolate ${isolate}: a late write of run-1 cannot move run-2, and station-b goes on`, limits, async () => {
    const boxes = { "station-a": inbox(), "station-b": inbox() }, errors = []
    const mux = createStreamMultiplexer({
      parse, isolate, onStreamError: (stream, error) => errors.push([stream, error.code]), ...(isolate && { onRequest() {} }),
    })
    mux.register(at("station-a", 0))
    mux.register(at("station-b", 0))
    const push = chunk => mux.push(chunk, delivery => boxes[delivery.stream].push(delivery))
    const started = Promise.withResolvers(), receipt = Promise.withResolvers(), ledger = []
    const old = consumeTwoPhase(boxes["station-a"], {
      cursor: at("station-a", 0),
      apply(frame) { write(ledger, frame); started.resolve(); return receipt.promise },
    })
    const other = consumeTwoPhase(boxes["station-b"], { cursor: at("station-b", 0), apply: accept })
    push(serve(stationLog(), at("station-a", 0)))
    await started.promise
    push(serve(stationLog("station-b"), at("station-b", 0)))
    assert.deepEqual(await other, { status: "finished", committed: at("station-b", 3), end: "completed" })
    assert.deepEqual(mux.cursor("station-a"), at("station-a", 0))

    mux.resync(at("station-a", 0, "run-2"))
    boxes["station-a"] = inbox()
    const seen = []
    const fresh = consumeTwoPhase(boxes["station-a"], {
      cursor: at("station-a", 0, "run-2"),
      async apply(frame) {
        seen.push([frame.epoch, frame.data.id])
        if (frame.sequence > 1) return "accepted"
        // The first event of run-2 waits in the queue now, at the place of the old one.
        receipt.resolve("accepted")
        const stale = await old
        assert.equal(stale.status, "stale")
        assert.equal(stale.error.code, "INVALID_ACK")
        assert.deepEqual(stale.pending.committed, at("station-a", 0))
        assert.deepEqual(mux.cursor("station-a"), at("station-a", 0, "run-2"))
        return "accepted"
      },
    })
    const lines = stationLog("station-a", "run-2").replayAfter(0).encoded
    push(lines[0])
    await until(() => mux.cursor("station-a").afterSequence === 1)
    push(lines[1])
    push(lines[2])
    assert.deepEqual(await fresh, { status: "finished", committed: at("station-a", 3, "run-2"), end: "completed" })
    assert.deepEqual(seen, READINGS.map(([id]) => ["run-2", id]))
    assert.deepEqual(ledger, FROM_SCRATCH.slice(0, 1))
    assert.deepEqual(mux.cursor("station-a"), at("station-a", 3, "run-2"))
    assert.deepEqual(errors, [])
    mux.close()
  })
}

/** A real session over real senders. `cut()` ends the connection as a network does. */
function sessionOver(logs, options) {
  let sender
  const requests = []
  const session = createStreamSession({
    parse, retry: createRetry({ firstDelayMs: 0, baseDelayMs: 1 }),
    connect(first, signal) {
      const own = sender = createFairSender({ resolve: stream => logs[stream], signal })
      const send = request => { requests.push(request); own.request(request) }
      first.forEach(send)
      return { source: own, send }
    },
    ...options,
  })
  return { session, requests, cut: () => sender.close() }
}

// The old write returns before the new run is open, during its first event, or after its end.
for (const moment of ["before open", "during the first event", "after the end"]) {
  test(`session: station-a opens again on run-2, and the old write returns ${moment}`, limits, async () => {
    const logs = { "station-a": stationLog(), "station-b": stationLog("station-b") }
    const { session, cut } = sessionOver(logs)
    try {
      const started = Promise.withResolvers(), receipt = Promise.withResolvers()
      const start = at("station-a", 0), first = session.open(start)
      const old = consumeTwoPhase(first, { cursor: start, apply() { started.resolve(); return receipt.promise } })
      await started.promise
      const otherStart = at("station-b", 0)
      assert.deepEqual(await consumeTwoPhase(session.open(otherStart), { cursor: otherStart, apply: accept }), {
        status: "finished", committed: at("station-b", 3), end: "completed",
      })

      logs["station-a"] = stationLog("station-a", "run-2")
      cut()
      await first.return()
      const release = async () => {
        receipt.resolve("accepted")
        const stale = await old
        assert.equal(stale.status, "stale")
        assert.equal(stale.error.code, "INVALID_ACK")
        assert.deepEqual(stale.pending.committed, start)
      }
      if (moment === "before open") await release()
      const next = at("station-a", 0, "run-2"), commits = []
      const result = await consumeTwoPhase(session.open(next), {
        cursor: next,
        async apply({ sequence }) {
          if (sequence === 1 && moment === "during the first event") await release()
          return "accepted"
        },
        onCommit: cursor => commits.push(cursor),
      })
      if (moment === "after the end") await release()
      assert.deepEqual(result, { status: "finished", committed: at("station-a", 3, "run-2"), end: "completed" })
      assert.deepEqual(commits, [1, 2, 3].map(n => at("station-a", n, "run-2")))
    } finally { session.close() }
  })
}

test("session: a server that restarts with run-2 fails station-a only, and the reopened stream ignores the old write", limits, async () => {
  const open = createReplayBuffer({ stream: "station-b", epoch: "run-1" })
  open.append({ id: "A" }, 10)
  const logs = { "station-a": stationLog(), "station-b": open }
  // One event at a time, so that station-a still needs the server when it restarts.
  const { session, cut } = sessionOver(logs, { maxQueuedFramesPerStream: 1 })
  try {
    const start = at("station-a", 0), otherStart = at("station-b", 0)
    const started = Promise.withResolvers(), receipt = Promise.withResolvers(), seen = []
    const first = session.open(start)
    const old = consumeTwoPhase(first, { cursor: start, apply() { started.resolve(); return receipt.promise } })
    const other = consumeTwoPhase(session.open(otherStart), {
      cursor: otherStart, apply({ data }) { seen.push(data.id); return "accepted" },
    })
    await started.promise
    await until(() => seen.length === 1)
    logs["station-a"] = stationLog("station-a", "run-2")
    cut()
    const failure = await first.next().then(assert.fail, error => error)
    assert.deepEqual([failure.code, failure.reason, failure.epoch], ["REPLAY_WINDOW_EXPIRED", "epoch", "run-2"])
    const next = at("station-a", 0, failure.epoch), fresh = session.open(next)
    receipt.resolve("accepted")
    const stale = await old
    assert.deepEqual([stale.status, stale.error.code], ["stale", "INVALID_ACK"])
    assert.deepEqual(await consumeTwoPhase(fresh, { cursor: next, apply: accept }), {
      status: "finished", committed: at("station-a", 3, "run-2"), end: "completed",
    })
    open.append({ id: "B" }, 40)
    open.end({ id: "done" }, "completed", 99)
    assert.deepEqual(await other, { status: "finished", committed: at("station-b", 3), end: "completed" })
    assert.deepEqual(seen, ["A", "B", "done"])
  } finally { session.close() }
})

test("session: a slow station-a parks with one event in its queue, and station-b gets all of its events", limits, async () => {
  const many = createReplayBuffer({ stream: "station-b", epoch: "run-1" })
  for (let n = 1; n < 500; n++) many.append({ n })
  many.end({ n: 500 })
  const logs = { "station-a": stationLog(), "station-b": many }
  // This server ignores the window of the client, so the client must protect itself.
  const pages = [], opened = []
  let wake = () => {}
  const send = request => {
    if (request.type !== "open") return
    opened.push([request.stream, request.afterSequence])
    pages.push(serve(logs[request.stream], request))
    wake()
  }
  const session = createStreamSession({
    parse, retry: createRetry(), maxQueuedFramesPerStream: 1,
    connect(requests, signal) {
      requests.forEach(send)
      return {
        send,
        source: (async function* () {
          signal.addEventListener("abort", () => wake())
          while (!signal.aborted) {
            if (pages.length > 0) yield pages.shift()
            else await new Promise(resolve => { wake = resolve })
          }
        })(),
      }
    },
  })
  try {
    const start = at("station-a", 0), otherStart = { stream: "station-b", afterSequence: 0, epoch: "run-1" }
    const started = Promise.withResolvers(), gate = Promise.withResolvers(), ledger = []
    const slow = consumeTwoPhase(session.open(start), {
      cursor: start,
      async apply(frame) { started.resolve(); await gate.promise; write(ledger, frame); return "accepted" },
    })
    await started.promise
    let seen = 0
    const done = await consumeTwoPhase(session.open(otherStart), {
      cursor: otherStart, apply({ data }) { assert.equal(data.n, ++seen); return "accepted" },
    })
    assert.deepEqual(done, { status: "finished", committed: { ...otherStart, afterSequence: 500 }, end: "completed" })
    assert.deepEqual(ledger, [])
    assert.equal(session.stats().parkedStreams, 1)
    assert.ok(session.stats().parkedFramesDropped > 0)
    gate.resolve()
    assert.deepEqual(await slow, { status: "finished", committed: at("station-a", 3), end: "completed" })
    assert.deepEqual(ledger, FROM_SCRATCH)
    assert.deepEqual(opened.filter(([stream]) => stream === "station-a").map(([, after]) => after), [0, 1, 2])
    assert.equal(session.stats().peakQueuedFrames, 1)
    assert.equal(session.stats().reconnects, 0)
  } finally { session.close() }
})

// ---- 2. The last frame: cut, or whole without its line end ----

const tailLine = (n, extra) => encode({ stream: "tail", sequence: n, data: { note: "21 °C ☀ 🌧" }, ...extra })
const tail = n => ({ stream: "tail", afterSequence: n })

/** Reads `first`, and `second` after a reconnect. */
async function readTail(completion, first, second, options) {
  const starts = [], seen = [], causes = []
  const frames = readResumableFrames(cursor => {
    starts.push(cursor.afterSequence)
    return bytes(starts.length === 1 ? first : second)
  }, { cursor: tail(0), parse, completion, onReconnect: ({ error }) => causes.push(error.code), ...options })
  const outcome = await consumeTwoPhase(frames, { apply({ sequence }) { seen.push(sequence); return "accepted" } })
    .then(({ status, end }) => [status, end], error => error.code)
  return { outcome, starts, seen, causes, committed: frames.committed().afterSequence }
}

test("a last frame cut at any byte: completion \"end\" reads it again, completion \"eof\" stops without a retry", limits, async () => {
  const start = tailLine(1), last = tailLine(2, { end: "completed" })
  const kinds = new Set()
  for (let size = 1; size < last.length - 1; size++) {
    const cut = Buffer.concat([start, last.subarray(0, size)])
    const inside = (last[size] & 0xc0) === 0x80 // The next byte continues a character.
    const code = inside ? "INVALID_UTF8" : "INVALID_JSON"
    kinds.add(code)
    assert.deepEqual(await readTail("end", cut, last), {
      outcome: ["finished", "completed"], starts: [0, 1], seen: [1, 2], causes: ["STREAM_INCOMPLETE"], committed: 2,
    }, `cut after byte ${size}`)
    assert.deepEqual(await readTail("eof", cut, last), {
      outcome: code, starts: [0], seen: [1], causes: [], committed: 1,
    }, `cut after byte ${size}`)
  }
  assert.deepEqual(kinds, new Set(["INVALID_JSON", "INVALID_UTF8"]))
})

test("a whole last frame without its line end counts, and only `end` completes the stream", limits, async () => {
  const bare = line => line.subarray(0, -1)
  const marked = bare(tailLine(1, { end: "completed" })), plain = bare(tailLine(1)), rest = tailLine(2, { end: "completed" })
  const one = { starts: [0], seen: [1], causes: [], committed: 1 }
  assert.deepEqual(await readTail("end", marked), { ...one, outcome: ["finished", "completed"] })
  assert.deepEqual(await readTail("eof", marked), { ...one, outcome: ["finished", "completed"] })
  assert.deepEqual(await readTail("eof", plain), { ...one, outcome: ["finished", undefined] })
  // The event counts before the interruption, so the next connection starts after it.
  assert.deepEqual(await readTail("end", plain, rest, { maxReconnects: 0 }), { ...one, outcome: "STREAM_INCOMPLETE" })
  assert.deepEqual(await readTail("end", plain, rest), {
    outcome: ["finished", "completed"], starts: [0, 1], seen: [1, 2], causes: ["STREAM_INCOMPLETE"], committed: 2,
  })
})

// ---- 3. The weather station, stopped at every point ----

test("weather a: a connection that breaks after any byte recovers, with a clean close or an error", limits, async () => {
  const log = stationLog(), wire = serve(log, positions[0])
  for (const broken of [false, true]) for (let size = 0; size <= wire.length; size++) {
    const ledger = [], commits = []
    let connects = 0
    const frames = readResumableFrames(async function* (cursor) {
      const chunk = serve(log, cursor)
      if (++connects > 1) return yield chunk
      yield chunk.subarray(0, size)
      if (broken) throw new TypeError("fetch failed")
    }, { cursor: positions[0], parse, completion: "end", replay: createReplayCheck({ eventId: ({ data }) => data.id }) })
    const result = await consumeTwoPhase(frames, {
      apply(frame) { write(ledger, frame); return "accepted" }, onCommit: cursor => commits.push(cursor),
    })
    assert.deepEqual(result, { status: "finished", committed: positions[3], end: "completed" }, `after byte ${size}`)
    assert.deepEqual(ledger, FROM_SCRATCH, `after byte ${size}`)
    assert.deepEqual(commits, positions.slice(1))
    // With a clean close, the last event also counts without its line end.
    assert.equal(connects, size >= wire.length - (broken ? 0 : 1) ? 1 : 2, `after byte ${size}`)
  }
})

const lost = interruption()
/** [name, status, was the reading written, the hook, how it stops] */
const STOPS = [
  ["b: validate returns false", "rejected", false, "validate", () => false],
  ["b: validate throws", "rejected", false, "validate", () => { throw lost }],
  ["b: validate rejects", "rejected", false, "validate", async () => { throw lost }],
  ["c: apply throws before the write", "unknown", false, "apply", () => { throw lost }],
  ["c: apply refuses before the write", "rejected", false, "apply", () => "rejected"],
  ["d: the receipt is lost after the write", "unknown", true, "apply", save => { save(); return "unknown" }],
  ["d: apply throws after the write", "unknown", true, "apply", save => { save(); throw lost }],
  ["d: apply says nothing after the write", "unknown", true, "apply", save => { save() }],
  ["e: apply rejects before the write", "unknown", false, "apply", async () => { throw lost }],
  ["e: apply rejects after the write", "unknown", true, "apply", async save => { save(); await tick(); throw lost }],
]

for (const [name, status, written, hook, stop] of STOPS) {
  test(`weather ${name}: no retry, no new position, and a settled restart equals a run from scratch`, limits, async t => {
    const leaks = watchRejections(t), log = stationLog()
    for (const target of [1, 2, 3]) {
      const ledger = [], commits = [], starts = []
      const open = cursor => readResumableFrames(start => {
        starts.push(start)
        return bytes(serve(log, start))
      }, { cursor, parse, completion: "end", shouldReconnect: () => true })
      const frames = open(positions[0])
      let calls = 0
      const result = await consumeTwoPhase(frames, {
        eventId: ({ data }) => data.id,
        onCommit: cursor => commits.push(cursor),
        validate({ sequence }) {
          if (hook !== "validate" || sequence !== target) return true
          calls++
          return stop()
        },
        apply(frame) {
          const save = () => write(ledger, frame)
          if (hook !== "apply" || frame.sequence !== target) { save(); return "accepted" }
          calls++
          return stop(save)
        },
      })
      await tick()
      const before = positions[target - 1], after = positions[target]
      assert.equal(result.status, status)
      assert.deepEqual(result.pending, {
        stream: "station-a", epoch: "run-1", sequence: target, eventId: READINGS[target - 1][0], cursor: after, committed: before,
      })
      assert.deepEqual([calls, starts], [1, [positions[0]]])
      assert.deepEqual(frames.committed(), before)
      assert.deepEqual(commits, positions.slice(1, target))
      assert.deepEqual(ledger, FROM_SCRATCH.slice(0, written ? target : target - 1))

      // The host looks into the ledger. Only its answer lets the stream go on.
      const pending = JSON.parse(JSON.stringify(result.pending))
      const outcome = ledger.some(entry => entry.startsWith(`${pending.eventId}:`)) ? "applied" : "not_applied"
      assert.equal(outcome, written ? "applied" : "not_applied")
      const cursor = settlePending(pending, outcome)
      assert.deepEqual(cursor, written ? after : before)
      assert.deepEqual(await consumeTwoPhase(open(cursor), { apply(frame) { write(ledger, frame); return "accepted" } }), {
        status: "finished", committed: positions[3], end: "completed",
      })
      assert.deepEqual(ledger, FROM_SCRATCH)
      assert.deepEqual(starts, [positions[0], cursor])
    }
    assert.deepEqual(leaks, [])
  })
}

/** [who gets the signal, the events where the write hangs, the error of the late acknowledgement] */
const ABORTS = [
  ["reader", [1, 2, 3], "the user left"],
  ["session", [1, 2, 3], "INVALID_ACK"],
  // The signal of one stream counts until the session has received its last event, so here that one never comes.
  ["session stream", [1, 2], "the user left"],
]

for (const [owner, targets, expected] of ABORTS) {
  test(`weather f: an abort of a ${owner} during a pending write never publishes its position`, limits, async t => {
    const leaks = watchRejections(t)
    for (const target of targets) {
      const controller = new AbortController(), { signal } = controller
      const started = Promise.withResolvers(), receipt = Promise.withResolvers(), commits = [], calls = []
      const log = owner === "session stream" ? createReplayBuffer({ stream: "station-a", epoch: "run-1" }) : stationLog()
      if (owner === "session stream") for (const [id, cursor] of READINGS) log.append({ id }, cursor)
      const session = owner === "reader" ? undefined : sessionOver({ "station-a": log }, owner === "session" ? { signal } : {}).session
      const source = session?.open(positions[0], owner === "session stream" ? { signal } : {}) ??
        readResumableFrames(cursor => bytes(serve(log, cursor)), { cursor: positions[0], parse, signal, shouldReconnect: () => true })
      const result = consumeTwoPhase(source, {
        cursor: positions[0], onCommit: cursor => commits.push(cursor),
        apply({ sequence }) {
          calls.push(sequence)
          if (sequence !== target) return "accepted"
          started.resolve()
          return receipt.promise
        },
      })
      await started.promise
      controller.abort(new Error("the user left"))
      await tick()
      receipt.resolve("accepted")
      const { status, error, pending } = await result
      await tick()
      assert.deepEqual([status, error?.code ?? error?.message], ["stale", expected])
      assert.deepEqual(pending.committed, positions[target - 1])
      assert.deepEqual(commits, positions.slice(1, target))
      assert.deepEqual(calls, [1, 2, 3].slice(0, target))
      if (owner === "reader") assert.deepEqual(source.committed(), positions[target - 1])
      session?.close()
    }
    assert.deepEqual(leaks, [])
  })
}

test("weather g, h: a break, lost history, a new run and a late write of station-a never disturb station-b", limits, async t => {
  const leaks = watchRejections(t)
  const other = createReplayBuffer({ stream: "station-b", epoch: "run-1" })
  const logs = { "station-a": stationLog(), "station-b": other }
  const { session, requests, cut } = sessionOver(logs, { maxQueuedFramesPerStream: 1 })
  const otherStart = at("station-b", 0), seen = []
  let sent = 0
  /** station-b sends one more event, and it must arrive although station-a is stuck. */
  async function otherMoves() {
    other.append({ n: ++sent })
    await until(() => seen.length === sent)
  }
  try {
    const otherResult = consumeTwoPhase(session.open(otherStart), {
      cursor: otherStart, apply({ data }) { seen.push(data.n); return "accepted" },
    })
    await otherMoves()

    // station-a commits A, and its write of B hangs.
    const started = Promise.withResolvers(), receipt = Promise.withResolvers(), ledger = []
    const first = session.open(positions[0])
    const old = consumeTwoPhase(first, {
      cursor: positions[0],
      apply(frame) {
        write(ledger, frame)
        if (frame.sequence === 1) return "accepted"
        started.resolve()
        return receipt.promise
      },
    })
    await started.promise
    await otherMoves()

    // The connection breaks. The stream asks for its place again, and the hanging event does not come twice.
    cut()
    await otherMoves()
    assert.equal(session.stats().reconnects, 1)
    assert.deepEqual(ledger, FROM_SCRATCH.slice(0, 2))

    // The history is gone: the reader of the old position must take a snapshot.
    await first.return()
    logs["station-a"].truncate(2)
    const expired = await session.open(positions[1]).next().then(assert.fail, error => error)
    assert.deepEqual(
      [expired.code, expired.reason, expired.epoch, expired.requestedAfterSequence, expired.earliestSequence],
      ["REPLAY_WINDOW_EXPIRED", "evicted", "run-1", 1, 3],
    )
    await otherMoves()

    // The station starts again. The first run is over, and its position names another run.
    logs["station-a"] = stationLog("station-a", "run-2")
    const changed = await session.open(positions[1]).next().then(assert.fail, error => error)
    assert.deepEqual([changed.code, changed.reason, changed.epoch], ["REPLAY_WINDOW_EXPIRED", "epoch", "run-2"])
    const start = at("station-a", 0, changed.epoch), commits = [], fresh = []
    const result = await consumeTwoPhase(session.open(start), {
      cursor: start,
      async apply(frame) {
        if (frame.sequence === 2) {
          // h: B of run-1 has the same number as this event.
          receipt.resolve("accepted")
          const stale = await old
          assert.deepEqual([stale.status, stale.error.code], ["stale", "INVALID_ACK"])
          assert.deepEqual(stale.pending.committed, positions[1])
          assert.deepEqual(commits, [at("station-a", 1, "run-2")])
        }
        await otherMoves()
        write(fresh, frame)
        return "accepted"
      },
      onCommit: cursor => commits.push(cursor),
    })
    assert.deepEqual(result, { status: "finished", committed: at("station-a", 3, "run-2"), end: "completed" })
    assert.deepEqual(commits, [1, 2, 3].map(n => at("station-a", n, "run-2")))
    assert.deepEqual(fresh, FROM_SCRATCH)

    other.end({ n: ++sent })
    assert.deepEqual(await otherResult, { status: "finished", committed: { ...otherStart, afterSequence: sent }, end: "completed" })
    assert.deepEqual(seen, Array.from({ length: sent }, (_, i) => i + 1))
    // Only the broken connection made station-b open again, and from its own position.
    assert.equal(requests.filter(({ type, stream }) => type === "open" && stream === "station-b").length, 2)
    await tick()
    assert.deepEqual(leaks, [])
  } finally { session.close() }
})

test("weather g: a reader takes a snapshot for lost history and for a new run, and continues from it", limits, async () => {
  const evicted = stationLog()
  evicted.truncate(2)
  // The server answers with an error of its own log, or a client sees lines of another run.
  for (const [reason, epoch, log, connect] of [
    ["evicted", "run-1", evicted, serve],
    ["epoch", "run-2", stationLog("station-a", "run-2"), serve],
    ["epoch", "run-2", stationLog("station-a", "run-2"), (log, cursor) => log.page(cursor.afterSequence).bytes],
  ]) {
    const errors = [], ledger = [FROM_SCRATCH[0]]
    const replay = createReplayCheck({ eventId: ({ data }) => data.id })
    const frames = readResumableFrames(cursor => bytes(connect(log, cursor)), {
      cursor: positions[1], parse, completion: "end", replay,
      onResync(error) {
        errors.push([error.code, error.reason, error.epoch])
        ledger.splice(0, Infinity, ...FROM_SCRATCH.slice(0, 2))
        return at("station-a", 2, epoch)
      },
    })
    const result = await consumeTwoPhase(frames, { apply(frame) { write(ledger, frame); return "accepted" } })
    assert.deepEqual(errors, [["REPLAY_WINDOW_EXPIRED", reason, epoch]])
    assert.deepEqual(result, { status: "finished", committed: at("station-a", 3, epoch), end: "completed" })
    assert.deepEqual(ledger, FROM_SCRATCH)
  }
})

// ---- 4. Fault schedules, and proof that the verifier notices a broken consumer ----

const small = createWorkload({ events: 300 })
/** Every kind of fault once, 25 events apart. */
const inOrder = (types, index) => ({ index, chunkBytes: 700, faults: types.map((type, i) => fault(type, 25 * (i + 1), 7 + i)) })

function assertEqualToScratch(run, workload) {
  assert.equal(run.status, "finished")
  assert.deepEqual(run.state, workload.reference[workload.events])
}

test("schedules: every fault in a fixed order equals a run from scratch, and an open outcome stops it", limits, async () => {
  const plan = inOrder(FAULTS, "in order"), run = await checkSchedule(small, plan)
  assertEqualToScratch(run, small)
  assert.deepEqual(run.injected, Object.fromEntries(FAULTS.map(type => [type, 1])))
  assert.equal(run.unknownHalts, 2)
  for (const type of ["unknown_applied", "unknown_not_applied"]) for (const size of [0, 1, 2]) {
    const { status, pending, state } = await checkSchedule(small, { ...plan, faults: [fault(type, 50, size)] }, { reconcile: null })
    assert.equal(status, "unknown")
    assert.deepEqual([pending.sequence, pending.committed], [50, position(0, 49)])
    assert.deepEqual(state, small.reference[type === "unknown_applied" ? 50 : 49])
  }
})

test(`schedules: 200 random orders and places with seed ${SEED} equal a run from scratch`, limits, async () => {
  const random = createRandom(SEED)
  for (let index = 0; index < 100; index++) {
    const run = await checkSchedule(small, inOrder(random.shuffle(FAULTS), `order ${index}`))
    assertEqualToScratch(run, small)
    assert.ok(run.unknownHalts > 0)
    assertEqualToScratch(await checkSchedule(small, randomSchedule(small, index, 10)), small)
  }
})

test("control: the same schedule gives the same run", limits, async () => {
  const plan = randomSchedule(small, 1)
  assert.deepEqual(await checkSchedule(small, plan), await checkSchedule(small, plan))
})

const withFaults = (...faults) => ({ index: "control", chunkBytes: 700, faults })
/** A noise that has nothing to do with the bug. The report must not blame it. */
const noise = [fault("drop", 10, 1), fault("duplicate", 20, 5), fault("rejected", 30, 1)]

/** Works like `consumeTwoPhase` without a fault. `broken` replaces one of its steps. */
const handWritten = broken => async (frames, { validate, apply, onCommit }) => {
  for await (const { frame, cursor, ack } of frames) {
    const pending = { sequence: frame.sequence, cursor, committed: frames.committed() }
    const step = {
      validate: () => validate(frame),
      apply: async () => apply(frame),
      commit: () => onCommit(ack()),
      ...broken,
    }
    if (step.commitFirst) step.commit()
    if (await Promise.resolve().then(step.validate).catch(() => false) !== true) return { status: "rejected", pending }
    let answer = await step.apply().catch(() => "unknown")
    for (let i = 0; step.retryUnknown && answer === "unknown" && i < 3; i++) answer = await step.apply().catch(() => "unknown")
    if (answer !== "accepted") return { status: answer, pending }
    if (!step.commitFirst) step.commit()
  }
  return { status: "finished", committed: frames.committed(), end: frames.ended() }
}

/** [what is broken, the rule that must catch it, the one fault it needs, the broken part] */
const BROKEN = [
  ["commits before the effect", "COMMIT_BEFORE_EFFECT", undefined, { consume: handWritten({ commitFirst: true }) }],
  ["repeats an unknown effect at once, after a write", "OPEN_OUTCOME_IGNORED", fault("unknown_applied", 60, 1), { consume: handWritten({ retryUnknown: true }) }],
  ["repeats an unknown effect at once, before a write", "OPEN_OUTCOME_IGNORED", fault("unknown_not_applied", 60, 1), { consume: handWritten({ retryUnknown: true }) }],
  ["always repeats an unknown event", "LOST_OR_REPEATED", fault("unknown_applied", 60, 1), { reconcile: () => "not_applied" }],
  ["always skips an unknown event", "LOST_OR_REPEATED", fault("unknown_not_applied", 60, 1), { reconcile: () => "applied" }],
  ["skips a rejected event", "OPEN_OUTCOME_IGNORED", fault("rejected", 60, 1), {
    consume: (frames, hooks) => consumeTwoPhase(frames, {
      ...hooks, validate: () => true, apply: async frame => await Promise.resolve(frame).then(hooks.validate).catch(() => false) === true ? hooks.apply(frame) : "accepted",
    }),
  }],
  ["never compares the id of a repeat", "CONFLICT_IGNORED", fault("conflict", 60, 1), {
    replayCheck: options => ({ ...createReplayCheck(options), check: ({ sequence }, last = 0) => sequence <= last ? "duplicate" : "new" }),
  }],
  ["loses an effect", "COMMIT_BEFORE_EFFECT", undefined, {
    consume: (frames, hooks) => consumeTwoPhase(frames, { ...hooks, apply: frame => frame.sequence === 60 ? "accepted" : hooks.apply(frame) }),
  }],
  ["changes a value on the way", "STATE", undefined, {
    consume: (frames, hooks) => consumeTwoPhase(frames, {
      ...hooks, apply: frame => hooks.apply(frame.sequence === 60 ? { ...frame, data: { ...frame.data, tenths: 9999 } } : frame),
    }),
  }],
]

test("control: correct consumers pass the schedules that the broken ones must fail", limits, async () => {
  const faults = BROKEN.flatMap(([, , needed]) => needed ?? [])
  for (const consume of [consumeTwoPhase, handWritten()]) {
    for (const one of [undefined, ...faults]) assertEqualToScratch(await checkSchedule(small, withFaults(...noise, ...(one ? [one] : [])), { consume }), small)
  }
})

for (const [name, rule, needed, broken] of BROKEN) {
  test(`control: the verifier catches a consumer that ${name}`, limits, async () => {
    const plan = withFaults(...noise, ...(needed ? [needed] : []))
    const error = await checkSchedule(small, plan, broken).then(() => assert.fail("the verifier did not notice"), error => error)
    assert.equal(error.rule, rule, error.message)
    // The report has the seed and only the fault that matters.
    assert.deepEqual(error.faults, needed ? [needed] : [])
    assert.match(error.message, new RegExp(`seed ${SEED}, schedule control[^]*fewest faults[^]*last steps: .+`))
    assert.ok(error.trace.length > 0 && error.trace.length <= 12)
  })
}

test("control: the verifier catches a late write that moves the new run", limits, async () => {
  for (const broken of [false, true]) {
    const verify = createVerifier(small), started = Promise.withResolvers(), receipt = Promise.withResolvers()
    const line = small.line(0, 1), frames = readFrames(bytes(line), { cursor: position(0, 0), parse })
    // The broken host has its own position store, and writes there without asking the stream.
    async function* source() { for await (const { frame, cursor, ack } of frames) yield { frame, cursor, ack: broken ? () => cursor : ack } }
    let caught
    const old = consumeTwoPhase(source(), {
      cursor: position(0, 0), apply() { started.resolve(); return receipt.promise },
      onCommit(cursor) { try { verify.committed(cursor) } catch (error) { caught = error } },
    })
    await started.promise
    void frames.return()
    verify.snapshot(position(1, 0), small.reference[0])
    receipt.resolve("accepted")
    assert.equal((await old).status, broken ? "finished" : "stale")
    assert.equal(caught?.rule, broken ? "OLD_RUN" : undefined)
  }
})

// ---- 5. The large run ----

test("10,000 events against 100 fault schedules equal a run from scratch, and an open outcome always stops", { timeout: 120_000 }, async t => {
  const report = await runEquivalence({ events: 10_000, schedules: 100, seed: SEED })
  t.diagnostic(JSON.stringify(report))
  // Each failure names the seed, the schedule, the fewest faults that show it and the last steps.
  assert.equal(report.mismatches, 0, report.failures.slice(0, 3).join("\n\n"))
  assert.equal(report.distinctSchedules, 100)
  assert.equal(report.unknownHaltsLeftOpen, 100)
  assert.ok(report.unknownHaltsSettled >= 100)
  assert.ok(report.stateComparisons >= 900_000)
  for (const type of FAULTS) assert.ok(report.faultsInjected[type] >= 90, `${type}: ${report.faultsInjected[type]}`)
  assert.ok(report.duplicatesSuppressed > 0 && report.evictedRepeats > 0 && report.replayWindowEvictions > 0)
})
