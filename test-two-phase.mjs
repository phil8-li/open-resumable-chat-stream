import assert from "node:assert/strict"
import test from "node:test"
import {
  applySequence, consumeDurable, consumeTwoPhase, createFairSender, createReplayBuffer, createReplayCheck, createRetry,
  createSequenceState, createStreamSession, encode, encodeBatch, reader, readFrames, readResumableFrames, settlePending,
  StreamInterruptedError,
} from "./dist/index.js"

const at = (afterSequence, extra) => ({ stream: "s", afterSequence, ...extra })
const frame = (sequence, data, extra) => ({ stream: "s", sequence, data, ...extra })
const line = (...args) => encode(frame(...args))
async function* bytes(...chunks) { yield* chunks }
const parse = value => value
const options = { cursor: at(0), parse }
const eventId = frame => frame.data
const accept = () => "accepted"
const interruption = () => new StreamInterruptedError("disconnected", "STREAM_INCOMPLETE")

// The same exception can come before or after an effect. Its type cannot tell us which.
const failure = interruption()
const fail = () => { throw failure }
for (const [name, status, { validate, apply, error, writes = 0 }] of [
  ["validate throws", "rejected", { validate: fail, error: failure }],
  ["validate returns false", "rejected", { validate: async () => false }],
  ["apply throws before write", "unknown", { apply: fail, error: failure }],
  ["apply throws after write", "unknown", { apply: log => { log.push(2); fail() }, error: failure, writes: 1 }],
  ["apply rejects asynchronously", "unknown", { apply: async () => fail(), error: failure }],
  ["apply returns nothing", "unknown", { apply: () => {} }],
  ["explicit rejection", "rejected", { apply: () => "rejected" }],
  ["explicit unknown", "unknown", { apply: () => "unknown" }],
]) test(`two-phase: ${name} — no acknowledgement or retry`, async () => {
  const log = [], commits = []
  let calls = 0, connects = 0
  const frames = readResumableFrames(() => {
    connects++
    return bytes(encodeBatch([frame(1, "a", { cursor: 10 }), frame(2, "b", { cursor: 20 }), frame(3, "c")]))
  }, { ...options, shouldReconnect: () => true })
  const result = await consumeTwoPhase(frames, {
    eventId, onCommit: cursor => commits.push(cursor),
    validate: ({ sequence }) => sequence === 1 || !validate || validate(),
    apply({ sequence }) {
      if (sequence === 1) return "accepted"
      calls++
      return apply(log)
    },
  })
  const committed = at(1, { cursor: 10 }), cursor = at(2, { cursor: 20 })
  assert.equal(result.status, status)
  assert.deepEqual(result.pending, { stream: "s", sequence: 2, eventId: "b", cursor, committed })
  assert.deepEqual([connects, calls, log.length], [1, validate ? 0 : 1, writes])
  assert.deepEqual(commits, [committed])
  assert.deepEqual(frames.committed(), committed)
  assert.equal(frames.stats().framesDelivered, 2)
  assert.equal(frames.stats().queuedFrames, 0)
  if (error) assert.equal(result.error, error)
  if (name === "apply returns nothing") assert.equal(result.error.code, "INVALID_CALLBACK")
  const saved = JSON.parse(JSON.stringify(result.pending))
  assert.deepEqual(settlePending(saved, "applied"), cursor)
  assert.deepEqual(settlePending(saved, "not_applied"), committed)
})

test("transport interruption resumes at the last ack with and without a two-phase consumer", async () => {
  for (const twoPhase of [false, true]) {
    const starts = [], seen = []
    const frames = readResumableFrames(async function* (cursor) {
      starts.push(cursor)
      if (starts.length === 1) {
        yield line(1, "a")
        throw interruption()
      }
      yield line(2, "b", { end: "completed" })
    }, options)
    if (twoPhase) {
      const result = await consumeTwoPhase(frames, { apply: f => { seen.push(f.data); return "accepted" } })
      assert.deepEqual(result, { status: "finished", committed: at(2), end: "completed" })
    } else {
      for await (const { frame, ack } of frames) { seen.push(frame.data); ack() }
    }
    assert.deepEqual(starts, [at(0), at(1)])
    assert.deepEqual(seen, ["a", "b"])
    assert.equal(frames.stats().reconnects, 1)
  }
})

test("connect errors still retry by default; a host can limit retries to transport interruptions", async () => {
  const error = new Error("order refused")
  for (const explicit of [false, true]) {
    let calls = 0
    const frames = readResumableFrames(() => {
      if (++calls === 1) throw error
      return bytes(line(1, "a"))
    }, { ...options, ...(explicit && { shouldReconnect: e => e instanceof StreamInterruptedError }) })
    const result = consumeTwoPhase(frames, { apply: accept })
    if (explicit) await assert.rejects(result, e => e === error)
    else assert.deepEqual(await result, { status: "finished", committed: at(1) })
    assert.equal(calls, explicit ? 1 : 2)
  }
})

test("applySequence still ignores a changed repeat, carries the cursor and leaves a gap atomic", () => {
  const state = createSequenceState()
  for (const [sequence, cursor, v, answer, lastSequence, lastCursor] of [
    [1, 10, "A", true, 1, 10], [1, 10, "B", false, 1, 10], [2, undefined, "C", true, 2, 10],
    [4, 40, "D", "SEQUENCE_GAP", 2, 10], [3, 40, "E", true, 3, 40],
  ]) {
    const take = () => applySequence({ sequence, cursor, v }, state)
    if (answer === "SEQUENCE_GAP") assert.throws(take, { code: answer })
    else assert.equal(take(), answer)
    assert.deepEqual(state, { lastSequence, lastCursor, sawSequencedEvent: true, sawUnsequencedEvent: false })
  }
})

test("only one event awaits acceptance even with queue room and a whole batch in memory", async () => {
  const batch = encodeBatch(Array.from({ length: 50 }, (_, i) => frame(i + 1, String(i))))
  const frames = readFrames(bytes(batch), { ...options, maxQueuedFrames: 20 })
  const before = []
  const result = await consumeTwoPhase(frames, {
    async apply() {
      await Promise.resolve()
      before.push(frames.committed().afterSequence)
      return "accepted"
    },
    onCommit(cursor) { cursor.afterSequence = 99 },
  })
  assert.deepEqual(result, { status: "finished", committed: at(50) })
  assert.deepEqual(before, Array.from({ length: 50 }, (_, i) => i))
  assert.equal(frames.stats().peakQueuedFrames, 1)
})

test("a consumer cannot rewrite the pending event or either settlement position", async () => {
  const epoch = "r1", start = at(0, { epoch }), next = at(1, { epoch })
  const frames = readFrames(bytes(line(1, "a", { epoch })), { ...options, cursor: start })
  frames.committed().afterSequence = 10
  const { pending } = await consumeTwoPhase(frames, {
    cursor: at(14), // The reader, not this option, owns the position.
    apply(_, p) {
      p.sequence = 5
      p.cursor.afterSequence = 99
      p.committed.afterSequence = 55
      return "unknown"
    },
  })
  assert.deepEqual(pending, { stream: "s", sequence: 1, epoch, committed: start, cursor: next })
  settlePending(pending, "not_applied").afterSequence = 88
  assert.deepEqual(settlePending(pending, "not_applied"), start)
  assert.deepEqual(settlePending(pending, "applied"), next)
  assert.throws(() => settlePending({ ...pending, cursor: at(-1) }, "applied"), { code: "INVALID_CURSOR" })
})

test("plain iterables must start after the given cursor in the same stream and run", async () => {
  const plain = async function* () { yield* readFrames(bytes(line(1, "a", { epoch: "r1" })), options) }
  for (const [cursor, code] of [[undefined, "INVALID_OPTIONS"], [at(14), "INVALID_CURSOR"],
    [at(0, { epoch: "r2" }), "INVALID_CURSOR"], [at(0, { stream: "t" }), "WRONG_STREAM"]]) {
    await assert.rejects(consumeTwoPhase(plain(), { cursor, apply: accept }), { code })
  }
})

test("a close error cannot mask a rejected, unknown or stale outcome", async () => {
  const error = new Error("stale")
  for (const status of ["rejected", "unknown", "stale"]) {
    let closed = false
    async function* source() {
      try { yield { frame: frame(1, "a"), cursor: at(1), ack() { throw error } } }
      finally { closed = true; throw new Error("close") }
    }
    const result = await consumeTwoPhase(source(), { cursor: at(0), apply: () => status === "stale" ? "accepted" : status })
    assert.equal(closed, true)
    assert.equal(result.status, status)
    assert.equal(result.error, status === "stale" ? error : undefined)
    assert.deepEqual(result.pending.committed, at(0))
  }
})

test("bounded replay check distinguishes duplicates, conflicts and missing history", () => {
  const check = createReplayCheck({ eventId, maxEntries: 2 })
  assert.equal(check.check(frame(1, "a"), 1), "evicted") // restarted with an empty window
  for (const [sequence, id, expected] of [
    [1, "a", "new"], [1, "a", "duplicate"], [1, "z", "conflict"], [2, "b", "new"],
    [1, "a", "duplicate"], [3, "c", "new"], [1, "a", "evicted"], [4, "d", "new"],
  ]) assert.equal(check.check(frame(sequence, id)), expected)
  assert.equal(check.check(frame(4, "d", { epoch: "r2" })), "conflict")
  assert.equal(check.check(frame(5, "e", { epoch: "r2" })), "conflict")
  assert.throws(() => check.check(frame(5, "e", { stream: "other" })), { code: "WRONG_STREAM" })
  const totals = { evictions: 2, duplicates: 2, conflicts: 3, unverified: 2 }
  assert.deepEqual(check.stats(), { entries: 2, evictedThrough: 2, ...totals })
  check.reset()
  assert.deepEqual(check.stats(), { entries: 0, evictedThrough: 0, ...totals })
  assert.equal(check.check(frame(1, "a", { stream: "other", epoch: "r2" })), "new")
})

test("invalid sequences and event ids never enter the replay window or reach apply", async () => {
  const check = createReplayCheck({ eventId })
  for (const n of [NaN, Infinity, 1.5, -1, "1", Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => check.check(frame(n, "a")), { code: "INVALID_SEQUENCE" })
    assert.throws(() => check.check(frame(1, "a"), n), { code: "INVALID_SEQUENCE" })
  }
  assert.throws(() => check.check(frame(0, "a")), { code: "INVALID_SEQUENCE" })
  for (const id of ["", null, 7, "x".repeat(1025)]) {
    assert.throws(() => check.check(frame(1, id)), { code: "INVALID_CALLBACK" })
    const result = await consumeTwoPhase(readFrames(bytes(line(1, "a")), options), { eventId: () => id, apply: accept })
    assert.equal(result.status, "rejected")
    assert.equal(result.error.code, "INVALID_CALLBACK")
  }
  assert.equal(check.stats().entries, 0)
  for (let i = 1; i <= 1025; i++) check.check(frame(i, "x".repeat(1024)))
  assert.equal(check.stats().entries, 1024)
  assert.equal(check.stats().evictedThrough, 1)
})

for (const [outcome, code] of [["conflict", "REPLAY_CONFLICT"], ["evicted", "REPLAY_UNVERIFIED"]]) {
  test(`strict ${outcome} bypasses retry even on the fast path`, async () => {
    const batch = [frame(1, "a")]
    if (outcome === "evicted") batch.push(frame(2, "b"))
    batch.push(frame(1, "z", { end: "failed" }))
    for (const onReplayMismatch of [undefined, () => "stop", () => {}]) {
      const frames = readResumableFrames(() => bytes(encodeBatch(batch)), {
        ...options, keepDeliveries: true, replay: createReplayCheck({ eventId, maxEntries: 1 }),
        shouldReconnect: () => true, onReplayMismatch,
      })
      await assert.rejects(consumeTwoPhase(frames, { apply: accept }), { code })
      assert.equal(frames.ended(), undefined)
      assert.equal(frames.stats().reconnects, 0)
      assert.equal(frames.stats().protocolErrors, 1)
      assert.equal(frames.stats().duplicatesSuppressed, 0)
    }
  })

  test(`unacknowledged redelivery cannot continue after ${outcome}`, async () => {
    const replay = createReplayCheck({ eventId, maxEntries: 1 }), mismatches = []
    const first = await consumeTwoPhase(readFrames(bytes(line(1, "a")), { ...options, replay }), { apply: () => "unknown" })
    if (outcome === "evicted") replay.check(frame(2, "b"))
    const cursor = settlePending(first.pending, "not_applied")
    const next = readFrames(bytes(line(1, "z")), {
      cursor, parse, replay, onReplayMismatch(m) { mismatches.push(m); return "continue" },
    })
    await assert.rejects(consumeTwoPhase(next, { apply: accept }), { code })
    assert.deepEqual(mismatches, [{ outcome, dropped: false, stream: "s", sequence: 1 }])
    assert.deepEqual(next.committed(), at(0))
    if (outcome === "conflict") {
      const same = readFrames(bytes(line(1, "a")), { cursor, parse, replay })
      assert.deepEqual(await consumeTwoPhase(same, { apply: accept }), { status: "finished", committed: at(1) })
      assert.equal(same.stats().duplicatesSuppressed, 0)
    }
  })
}

test("continued mismatches do not count as duplicates or change the stream end", async () => {
  const epoch = "r1", mismatches = [], seen = []
  const batch = [frame(1, "a"), frame(1, "a"), frame(1, "z", { end: "failed" }), frame(2, "b"),
    frame(1, "a"), frame(2, "b", { end: "completed" }), frame(2, "z", { end: "failed" })]
  const frames = readFrames(bytes(encodeBatch(batch.map(f => ({ ...f, epoch })))), {
    ...options, replay: createReplayCheck({ eventId, maxEntries: 1 }),
    onReplayMismatch(m) { mismatches.push(m); return "continue" },
  })
  const result = await consumeTwoPhase(frames, { apply: f => { seen.push(f.data); return "accepted" } })
  assert.deepEqual(seen, ["a", "b"])
  assert.deepEqual(mismatches, ["conflict", "evicted"].map(outcome => ({ outcome, dropped: true, stream: "s", sequence: 1, epoch })))
  assert.deepEqual(result, { status: "finished", committed: at(2, { epoch }), end: "completed" })
  assert.equal(frames.ended(), "completed")
  assert.equal(frames.stats().duplicatesSuppressed, 2)
})

test("a continued conflict does not set the end", async () => {
  const frames = readFrames(bytes(line(1, "a"), line(1, "z", { end: "failed" })), {
    ...options, replay: createReplayCheck({ eventId }), onReplayMismatch: () => "continue",
  })
  assert.deepEqual(await consumeTwoPhase(frames, { apply: accept }), { status: "finished", committed: at(1) })
  assert.equal(frames.ended(), undefined)
  assert.equal(frames.stats().duplicatesSuppressed, 0)
})

test("restarting at the end with an empty window requires explicit permission to trust the end marker", async () => {
  const last = line(3, "c", { end: "completed" })
  for (const onReplayMismatch of [undefined, () => "continue"]) {
    const frames = readResumableFrames(() => bytes(last), {
      cursor: at(3), parse, completion: "end", replay: createReplayCheck({ eventId }), onReplayMismatch,
    })
    const result = consumeTwoPhase(frames, { apply: assert.fail })
    if (onReplayMismatch) assert.deepEqual(await result, { status: "finished", committed: at(3), end: "completed" })
    else await assert.rejects(result, { code: "REPLAY_UNVERIFIED" })
    assert.equal(frames.ended(), onReplayMismatch ? "completed" : undefined)
    assert.equal(frames.stats().reconnects, 0)
    assert.equal(frames.stats().duplicatesSuppressed, 0)
  }
})

test("a repeated value in parts is unverified, not a match", async () => {
  const log = createReplayBuffer({ stream: "s", epoch: "r1", maxFrameBytes: 1024 })
  log.append({ id: "a", text: "x".repeat(4000) })
  const page = log.page(at(0)).bytes, replay = createReplayCheck({ eventId: f => f.data.id })
  const frames = readFrames(bytes(page, page), { ...options, replay })
  await assert.rejects(consumeTwoPhase(frames, { apply: accept }), { code: "REPLAY_UNVERIFIED" })
  assert.equal(frames.stats().framesDelivered, 1)
})

const snapshot = at(10, { epoch: "r2", cursor: 100 })
function resync(chunk, extra) {
  return readResumableFrames(cursor => cursor.epoch === "r2" ? bytes(chunk) :
    bytes(line(1, "a", { epoch: "r1" }), line(1, "b", { epoch: "r2" })), {
    ...options, onResync: () => snapshot, ...extra,
  })
}

test("pending follows a snapshot, not the last ack of the old run", async () => {
  for (const status of ["unknown", "rejected"]) {
    const replay = createReplayCheck({ eventId })
    const frames = resync(line(11, "b", { epoch: "r2", cursor: 120 }), { replay })
    const result = await consumeTwoPhase(frames, { apply: f => f.epoch === "r1" ? "accepted" : status })
    assert.equal(result.status, status)
    assert.deepEqual(settlePending(result.pending, "not_applied"), snapshot)
    assert.deepEqual(settlePending(result.pending, "applied"), at(11, { epoch: "r2", cursor: 120 }))
    assert.equal(replay.stats().entries, 1)
  }
})

function sessionFor(resolve) {
  return createStreamSession({
    parse, retry: createRetry(),
    connect(requests, signal) {
      const sender = createFairSender({ resolve, signal })
      for (const request of requests) sender.request(request)
      return { source: sender, send: request => sender.request(request) }
    },
  })
}

test("a snapshot, a reader or a session starting at the end reports the end without a new event", async () => {
  const last = line(10, "last", { epoch: "r2", cursor: 100, end: "completed" })
  const finished = { status: "finished", committed: snapshot, end: "completed" }
  assert.deepEqual(await consumeTwoPhase(resync(last), { apply: accept }), finished)
  const frames = readFrames(bytes(last), { cursor: snapshot, parse })
  assert.deepEqual(await consumeTwoPhase(frames, { apply: assert.fail }), finished)
  const log = createReplayBuffer({ stream: "s", epoch: "r2" })
  log.end("last")
  const session = sessionFor(() => log)
  try {
    const cursor = at(1, { epoch: "r2" })
    const result = await consumeTwoPhase(session.open(cursor), { cursor, apply: assert.fail })
    assert.deepEqual(result, { ...finished, committed: cursor })
  } finally { session.close() }
})

test("a session keeps other streams moving and rejects late acks after a change of run", { timeout: 5000 }, async () => {
  const logs = {
    a: createReplayBuffer({ stream: "a", epoch: "r1" }),
    b: createReplayBuffer({ stream: "b", epoch: "r1" }),
  }
  logs.a.append("a")
  logs.b.end("b")
  const session = sessionFor(stream => logs[stream])
  const waiting = Promise.withResolvers(), receipt = Promise.withResolvers()
  try {
    const cursor = at(0, { stream: "a", epoch: "r1" }), first = session.open(cursor)
    const old = consumeTwoPhase(first, { cursor, apply() { waiting.resolve(); return receipt.promise } })
    await waiting.promise
    const other = at(0, { stream: "b", epoch: "r1" })
    const done = await consumeTwoPhase(session.open(other), { cursor: other, apply: accept })
    assert.deepEqual(done, { status: "finished", committed: { ...other, afterSequence: 1 }, end: "completed" })
    await first.return()
    const next = { ...cursor, epoch: "r2" }
    logs.a = createReplayBuffer({ stream: "a", epoch: "r2" })
    logs.a.end("new")
    const fresh = session.open(next)
    receipt.resolve("accepted")
    const stale = await old
    assert.equal(stale.status, "stale")
    assert.equal(stale.error.code, "INVALID_ACK")
    assert.deepEqual(stale.pending.committed, cursor)
    assert.deepEqual(await consumeTwoPhase(fresh, { cursor: next, apply: accept }), {
      status: "finished", committed: { ...next, afterSequence: 1 }, end: "completed",
    })
  } finally { session.close() }
})

test("an abort during apply leaves the acknowledgement stale", async () => {
  const controller = new AbortController()
  const frames = readFrames(bytes(line(1, "a")), { ...options, signal: controller.signal })
  const result = await consumeTwoPhase(frames, { async apply() { controller.abort(); return "accepted" } })
  assert.equal(result.status, "stale")
  assert.equal(result.error, controller.signal.reason)
  assert.deepEqual(frames.committed(), at(0))
})

test("host failures in replay callbacks are terminal even under an unconditional retry policy", async () => {
  const error = interruption(), fail = () => { throw error }
  const replay = createReplayCheck({ eventId }), retry = { ...options, shouldReconnect: () => true }
  for (const frames of [
    resync(line(11, "a"), { ...retry, replay: { ...replay, reset: fail } }),
    readResumableFrames(() => bytes(line(1, "a")), { ...retry, replay: createReplayCheck({ eventId: fail }) }),
    readResumableFrames(() => bytes(encodeBatch([frame(1, "a"), frame(1, "b")])), {
      ...retry, replay: createReplayCheck({ eventId }), onReplayMismatch: fail,
    }),
  ]) {
    await assert.rejects(consumeTwoPhase(frames, { apply: accept }), e => e === error)
    assert.equal(frames.stats().reconnects, 0)
  }
})

test("rejected promises from synchronous hooks and commit observers never escape", async t => {
  const leaks = [], record = error => leaks.push(error)
  process.on("unhandledRejection", record)
  t.after(() => process.off("unhandledRejection", record))
  const fail = async () => { throw interruption() }
  const invalid = { code: "INVALID_CALLBACK" }, chunk = line(1, "a")
  let connects = 0
  await assert.rejects(consumeDurable({
    stream: "s", parse, connect: () => { connects++; return bytes(chunk) },
    store: { load: async () => undefined, save: assert.fail }, initial: () => 0, apply: fail,
  }), invalid)
  assert.equal(connects, 1)
  const sync = reader(at(0), parse)
  assert.throws(() => sync.push(chunk, fail), invalid)
  assert.deepEqual(sync.cursor(), at(0))
  const tail = reader(at(0), parse)
  tail.push(chunk.subarray(0, -1), assert.fail)
  assert.throws(() => tail.finish(fail), invalid)
  const read = () => readFrames(bytes(chunk), options)
  const badId = await consumeTwoPhase(read(), { eventId: fail, apply: accept })
  assert.equal(badId.status, "rejected")
  assert.equal(badId.error.code, invalid.code)
  assert.equal((await consumeTwoPhase(read(), { apply: fail })).status, "unknown")
  assert.equal((await consumeTwoPhase(read(), { apply: accept, onCommit: fail })).status, "finished")
  const replay = createReplayCheck({ eventId }), retry = { ...options, shouldReconnect: () => true }
  for (const [frames, code] of [
    [resync(line(11, "a"), { ...retry, replay: { ...replay, reset: fail } }), invalid.code],
    [readResumableFrames(() => bytes(chunk), { ...retry, replay: { ...replay, check: fail } }), invalid.code],
    [readResumableFrames(() => bytes(chunk), { ...retry, replay: createReplayCheck({ eventId: fail }) }), invalid.code],
    [readResumableFrames(() => bytes(chunk, line(1, "b")), {
      ...retry, replay: createReplayCheck({ eventId }), onReplayMismatch: fail,
    }), "REPLAY_CONFLICT"],
  ]) {
    await assert.rejects(consumeTwoPhase(frames, { apply: accept }), { code })
    assert.equal(frames.stats().reconnects, 0)
  }
  await new Promise(resolve => setImmediate(resolve))
  assert.deepEqual(leaks, [])
})
