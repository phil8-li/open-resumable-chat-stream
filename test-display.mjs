// consumeDisplayed: the position moves only after your display worked. Every failure here is one that a host can have:
// a display that throws or rejects, a save that fails, a broken connection, a refusal, a process that dies.
import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import { mkdtemp, readFile, rm } from "node:fs/promises"
import { readFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test from "node:test"
import { fileURLToPath } from "node:url"
import * as lib from "./dist/index.js"

const {
  ChatProtocolError, consumeDisplayed, createFairSender, createReplayBuffer, createRetry, createStreamSession, encode, fetchFrames,
  readFrames, readResumableFrames, ReplayWindowExpiredError, StreamInterruptedError,
} = lib
const root = fileURLToPath(new URL(".", import.meta.url))
const at = (afterSequence, extra) => ({ stream: "notes", afterSequence, ...extra })
const code = expected => ({ name: /Error$/, code: expected })
const parse = value => value
const instant = () => createRetry({ firstDelayMs: 0, baseDelayMs: 0 })

/** Invented reading notes, as an ordinary stream gives them: a number and your own fields. */
const notes = (count, first = 1) => Array.from({ length: count }, (_, i) => ({ sequence: first + i, id: `note-${first + i}`, text: `Page ${first + i}` }))
function logOf(count, options) {
  const log = createReplayBuffer({ stream: "notes", maxFrames: count * 2, ...options })
  for (const { id, text } of notes(count - 1)) log.append({ id, text })
  log.end({ id: `note-${count}`, text: `Page ${count}` })
  return log
}
/** One page for each pull, so a reader never gets the whole log at once. */
const connectTo = (log, maxFrames = 64) => async function* (cursor) {
  for (let after = cursor.afterSequence; ;) {
    const page = log.page({ ...cursor, afterSequence: after }, { maxFrames })
    if (page.frames === 0) return
    yield page.bytes
    after += page.frames
  }
}
const idOf = event => (event.data ?? event).id
/** A seeded generator, so a failure can be repeated. */
function seeded(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32
  }
}

/** Each opens five events after a cursor. Ordinary events and deliveries go through the same function. */
const five = logOf(5)
const sources = {
  "a list after the cursor": ({ afterSequence }) => notes(5).slice(afterSequence),
  "a list that always starts at event 1": () => notes(5),
  "an async generator": async function* ({ afterSequence }) { yield* notes(5).slice(afterSequence) },
  "a promise of frames from a log": async ({ afterSequence }) => five.replayAfter(afterSequence).frames,
  "readResumableFrames": cursor => readResumableFrames(connectTo(five), { cursor, parse }),
  "readFrames with a queue": cursor => readFrames(connectTo(five)(cursor), { cursor, parse, maxQueuedFrames: 4, backpressure: "wait" }),
  "deliveries of 0.1.0, without cursor": ({ afterSequence }) => five.replayAfter(afterSequence).frames
    .map(frame => ({ frame, ack: () => at(frame.sequence) })),
}

// --- A failed display ---

for (const [name, open] of Object.entries(sources)) {
  for (const kind of ["throws", "rejects"]) {
    test(`display ${kind} at event 3, ${name}: the position stays at 2, then 3, 4, 5`, async () => {
      for (const opened of ["by consumeDisplayed", "before"]) {
        const failure = new Error("the renderer broke")
        const shown = [], saved = [], tried = []
        let cursor = at(0), broken = true
        const run = async () => consumeDisplayed(opened === "before" ? await open(cursor) : open, {
          cursor,
          display(event) {
            tried.push(idOf(event))
            if (broken && idOf(event) === "note-3") {
              if (kind === "throws") throw failure
              return new Promise((_, reject) => setImmediate(reject, failure))
            }
            shown.push(idOf(event))
          },
          save(next) {
            saved.push(next.afterSequence)
            cursor = structuredClone(next)
          },
        })
        await assert.rejects(run(), error => error === failure) // the same object, so your own check of it works
        assert.deepEqual([shown, saved, cursor.afterSequence], [["note-1", "note-2"], [1, 2], 2])
        assert.deepEqual(tried, ["note-1", "note-2", "note-3"], "nobody tried again")

        broken = false
        shown.length = saved.length = 0
        const result = await run()
        assert.deepEqual([shown, saved], [["note-3", "note-4", "note-5"], [3, 4, 5]])
        assert.deepEqual(result.cursor, at(5))
      }
    })
  }
}

test("a promise of display is awaited, and the position moves only after it", async () => {
  const steps = []
  const slow = (name, ms) => new Promise(resolve => setTimeout(() => { steps.push(name); resolve() }, ms))
  const deliveries = notes(2).map(({ sequence }) => ({ frame: { stream: "notes", sequence, data: 0 }, ack() { steps.push(`ack ${sequence}`); return at(sequence) } }))
  await consumeDisplayed(deliveries, {
    cursor: at(0),
    display: ({ sequence }) => slow(`shown ${sequence}`, 5),
    save: ({ afterSequence }) => slow(`saved ${afterSequence}`, 5),
  })
  assert.deepEqual(steps, ["shown 1", "saved 1", "ack 1", "shown 2", "saved 2", "ack 2"])
})

test("after a failed display a reader is not acknowledged, and it closes its connection", async () => {
  let closed = 0
  const reader = readResumableFrames(async function* (cursor) {
    try { yield* connectTo(five)(cursor) } finally { closed++ }
  }, { cursor: at(0), parse })
  const saved = []
  await assert.rejects(consumeDisplayed(reader, {
    display: ({ sequence }) => { if (sequence === 3) throw new StreamInterruptedError("looks like a network error", "STREAM_INCOMPLETE") },
    save: cursor => { saved.push(cursor) },
  }), /looks like a network error/)
  assert.deepEqual([reader.committed(), saved.at(-1), closed, reader.stats().reconnects], [at(2), at(2), 1, 0])
})

test("100,000 events, 10,000 random failures of display: no premature position, no automatic second try, nothing missing", { timeout: 300_000 }, async t => {
  const EVENTS = 100_000, FAILURES = 10_000, SEED = 20261230
  const events = notes(EVENTS), log = logOf(EVENTS)
  const ordinary = function* ({ afterSequence }) { for (let i = afterSequence; i < EVENTS; i++) yield events[i] }
  const breaking = random => async function* (cursor) {
    for (const event of ordinary(cursor)) {
      if (random() < 0.02) throw new StreamInterruptedError("disconnected", "STREAM_INCOMPLETE")
      yield event
    }
  }
  const kinds = {
    "ordinary events": { open: () => ordinary },
    "ordinary events, with breaks and retry": { open: breaking, retry: true },
    "readResumableFrames": { open: () => cursor => readResumableFrames(connectTo(log, 32), { cursor, parse }) },
  }
  for (const [name, { open, retry }] of Object.entries(kinds)) {
    const random = seeded(SEED), source = open(seeded(SEED + 1))
    /** Failures that are left for each event. Some events fail two or three times. */
    const left = new Uint8Array(EVENTS + 1)
    for (let i = 0; i < FAILURES; i++) left[1 + Math.floor(random() * EVENTS)]++
    // The judge: `shown` changes only when a display succeeded. It knows nothing of the library.
    let shown = 0, saved = at(0), stops = 0, attempts = 0, sync = 0
    let prematureAdvances = 0, wrongStarts = 0, automaticRetries = 0, unsavedStops = 0, opens = 0
    while (saved.afterSequence < EVENTS) {
      let first = true, failed = false
      const failure = random() < 0.5
        ? new Error("the renderer broke") // the same class as a broken connection, so its type cannot decide
        : new StreamInterruptedError("the renderer broke", "STREAM_INCOMPLETE")
      try {
        await consumeDisplayed(cursor => { opens++; return source(cursor) }, {
          cursor: saved,
          ...(retry && { retry: instant() }),
          display(event) {
            const { sequence } = event
            attempts++
            if (failed) automaticRetries++
            if (saved.afterSequence !== shown) prematureAdvances++
            if (sequence !== shown + 1 || idOf(event) !== `note-${sequence}`) wrongStarts++
            first = false
            if (left[sequence] > 0) {
              left[sequence]--
              failed = true
              if (random() < 0.5) {
                sync++
                throw failure
              }
              return Promise.reject(failure)
            }
            if (random() < 0.1) return Promise.resolve().then(() => { shown = sequence })
            shown = sequence
          },
          save(cursor) {
            if (failed || cursor.afterSequence !== shown) prematureAdvances++
            saved = cursor
          },
        })
      } catch (error) {
        assert.equal(error, failure)
        assert.equal(first, false)
        stops++
        if (saved.afterSequence !== shown) unsavedStops++
      }
    }
    const report = { prematureAdvances, wrongStarts, automaticRetries, unsavedStops, stops, shown, attempts, saved: saved.afterSequence }
    t.diagnostic(`${name}, seed ${SEED}: ${JSON.stringify({ ...report, thrown: sync, rejected: stops - sync, opens })}`)
    assert.deepEqual(report, {
      prematureAdvances: 0, wrongStarts: 0, automaticRetries: 0, unsavedStops: 0,
      stops: FAILURES, shown: EVENTS, attempts: EVENTS + FAILURES, saved: EVENTS,
    }, name)
    assert.ok(sync > 4000 && sync < 6000, `${sync} of ${stops} failures were thrown`)
    if (retry) assert.ok(opens > FAILURES + 1000, `${opens} connections`)
    else assert.ok(opens <= FAILURES + 1)
  }
})

// --- Between display and save ---

test("save fails after display worked: the event comes again, and its id makes the second time harmless", async () => {
  for (const [name, open] of Object.entries(sources)) for (const kind of ["throws", "rejects"]) {
    const full = new Error("disk full")
    const appended = [], rows = new Map()
    let cursor = at(0), broken = true
    const run = () => consumeDisplayed(open, {
      cursor,
      display(event) {
        appended.push(idOf(event)) // the wrong way: a second time is visible
        rows.set(idOf(event), (event.data ?? event).text ?? "") // the right way: a place with the name of the event
      },
      save(next) {
        if (broken && next.afterSequence === 3) {
          if (kind === "throws") throw full
          return Promise.reject(full)
        }
        cursor = next
      },
    })
    await assert.rejects(run(), error => error === full)
    assert.deepEqual([cursor, appended.length, rows.size], [at(2), 3, 3], name)
    broken = false
    await run()
    assert.deepEqual(appended, ["note-1", "note-2", "note-3", "note-3", "note-4", "note-5"], `${name}: at least once`)
    assert.deepEqual([...rows.keys()], ["note-1", "note-2", "note-3", "note-4", "note-5"], name)
  }
})

test("a reader is not acknowledged when save fails", async () => {
  const reader = readResumableFrames(connectTo(five), { cursor: at(0), parse })
  await assert.rejects(consumeDisplayed(reader, { display() {}, save({ afterSequence }) { if (afterSequence === 3) throw new Error("disk full") } }), /disk full/)
  assert.deepEqual(reader.committed(), at(2))
})

test("an error while the source closes does not hide the error of display, save or ack", async () => {
  async function* leaking() {
    try { yield* notes(3) } finally { throw new Error("close failed") }
  }
  for (const [hook, message] of [["display", "no display"], ["save", "no save"]]) {
    const options = { cursor: at(0), display() {}, save() {}, retry: instant(), [hook]() { throw new Error(message) } }
    await assert.rejects(consumeDisplayed(leaking, options), { message })
  }
  const refused = new ChatProtocolError("too late", "INVALID_ACK"), saved = []
  const delivery = { frame: { stream: "notes", sequence: 1, data: 0 }, ack() { throw refused } }
  await assert.rejects(consumeDisplayed([delivery], { cursor: at(0), display() {}, save: c => saved.push(c) }), error => error === refused)
  assert.deepEqual(saved, [at(1)]) // it was shown, so it is saved
})

test("SIGKILL between display and save: the next process shows that event again and loses none", { timeout: 60_000, skip: process.platform === "win32" }, async t => {
  const dir = await mkdtemp(join(tmpdir(), "orcs-display-"))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const program = kill => `
    import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs"
    import { consumeDisplayed } from "@phil8-li/open-resumable-chat-stream"
    const place = ${JSON.stringify(join(dir, "cursor.json"))}, screen = ${JSON.stringify(join(dir, "shown.txt"))}
    await consumeDisplayed(({ afterSequence }) => [1, 2, 3, 4, 5].slice(afterSequence).map(sequence => ({ sequence })), {
      cursor: existsSync(place) ? JSON.parse(readFileSync(place, "utf8")) : { stream: "notes", afterSequence: 0 },
      display: ({ sequence }) => appendFileSync(screen, sequence + "\\n"),
      save(cursor) {
        if (cursor.afterSequence === ${kill}) process.kill(process.pid, "SIGKILL")
        writeFileSync(place, JSON.stringify(cursor))
      },
    })`
  const start = kill => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--input-type=module"], { cwd: root, stdio: ["pipe", "ignore", "inherit"] })
    child.on("error", reject).on("close", (status, signal) => resolve(signal ?? status))
    child.stdin.end(program(kill))
  })
  const saved = async () => JSON.parse(await readFile(join(dir, "cursor.json"), "utf8")).afterSequence
  assert.deepEqual([await start(3), await saved()], ["SIGKILL", 2])
  assert.deepEqual([await start(0), await saved()], [0, 5])
  assert.equal(await readFile(join(dir, "shown.txt"), "utf8"), "1\n2\n3\n3\n4\n5\n")
})

// --- The connection ---

test("retry opens the source again from the saved position after a break, also after a failed open", async () => {
  const starts = [], shown = []
  const result = await consumeDisplayed(async function* (cursor) {
    starts.push(cursor.afterSequence)
    if (starts.length === 2) throw new TypeError("fetch failed")
    for (const note of notes(8).slice(cursor.afterSequence)) {
      yield note
      if (note.sequence % 3 === 0) throw new StreamInterruptedError("disconnected", "STREAM_INCOMPLETE")
    }
  }, { cursor: at(0), display: note => { shown.push(note.sequence) }, save() {}, retry: instant() })
  assert.deepEqual([starts, shown, result], [[0, 3, 3, 6], [1, 2, 3, 4, 5, 6, 7, 8], { cursor: at(8) }])
})

test("without retry a break is thrown, and the policy decides when to give up", async () => {
  const lost = new TypeError("fetch failed")
  let opens = 0
  const source = () => { opens++; throw lost }
  const options = { cursor: at(0), display() {}, save() {} }
  await assert.rejects(consumeDisplayed(source, options), error => error === lost)
  assert.equal(opens, 1)
  const asked = [], waits = [], policy = {
    next: error => { asked.push(error); return asked.length < 3 ? 7 : undefined },
    progress: () => assert.fail("nothing arrived"),
    wait: async ms => { waits.push(ms) },
  }
  await assert.rejects(consumeDisplayed(source, { ...options, retry: policy }), error => error === lost)
  assert.deepEqual([opens, asked, waits], [4, [lost, lost, lost], [7, 7]])
  await assert.rejects(consumeDisplayed(source, { ...options, retry: { next: () => -1, progress() {} } }), code("INVALID_OPTIONS"))
})

test("a refusal and a protocol error stop at once, also with retry. A 503 is tried again", async () => {
  for (const [status, refusal] of [[401, "REQUEST_REJECTED"], [403, "REQUEST_REJECTED"], [404, "REQUEST_REJECTED"], [410, "REPLAY_WINDOW_EXPIRED"], [503]]) {
    for (const kind of ["reader", "ordinary"]) {
      let requests = 0
      const shown = [], connect = fetchFrames({
        request: ({ afterSequence }) => ({ url: `https://notes.example/${afterSequence}` }),
        fetch: async url => ++requests === 1
          ? new Response("private words of a note", { status })
          : new Response(five.page(Number(new URL(url).pathname.slice(1))).bytes),
      })
      const source = kind === "reader"
        ? cursor => readResumableFrames(connect, { cursor, parse, maxReconnects: 0 })
        : async function* (cursor, signal) { for await (const { frame } of readFrames(await connect(cursor, signal), { cursor, parse, maxQueuedFrames: 9 })) yield frame }
      const run = consumeDisplayed(source, { cursor: at(0), display: event => { shown.push(event.sequence) }, save() {}, retry: instant() })
      if (refusal) await assert.rejects(run, error => error.code === refusal && !error.message.includes("private"), `${status}`)
      else await run
      assert.deepEqual([requests, shown.length], refusal ? [1, 0] : [2, 5], `${kind}, ${status}`)
    }
  }
  const secret = "private words of a note"
  for (const [expected, events] of [
    ["SEQUENCE_GAP", [{ sequence: 1 }, { sequence: 3, text: secret }]],
    ["INVALID_CURSOR", [{ sequence: 1, cursor: 9 }, { sequence: 2, cursor: 5, text: secret }]],
    ["INVALID_CURSOR", [{ sequence: 1 }, { sequence: 2, cursor: "5", text: secret }]],
    ["INVALID_SEQUENCE", [{ sequence: 1 }, { text: secret }]],
    ["INVALID_SEQUENCE", [{ sequence: 1 }, null]],
    ["WRONG_STREAM", [{ sequence: 1 }, { sequence: 2, stream: "other", text: secret }]],
    ["REPLAY_WINDOW_EXPIRED", [{ sequence: 1, epoch: "a" }, { sequence: 2, epoch: "b", text: secret }]],
  ]) {
    let opens = 0
    const saved = []
    await assert.rejects(consumeDisplayed(() => { opens++; return events }, {
      cursor: at(0), display() {}, save: cursor => { saved.push(cursor.afterSequence) }, retry: instant(),
    }), error => error instanceof ChatProtocolError && error.code === expected &&
      !`${error.message} ${error.stack} ${JSON.stringify(error)}`.includes(secret), expected)
    assert.deepEqual([opens, saved], [1, [1]], expected)
  }
})

test("deliveries of another stream, of another run or from an older position never reach display", async () => {
  const delivery = (sequence, extra) => ({ frame: { stream: "notes", sequence, data: 0, ...extra }, ack: () => at(sequence) })
  const seen = []
  const run = (source, cursor) => consumeDisplayed(source, { cursor, display: event => { seen.push(event) }, save() {} })
  await assert.rejects(run([delivery(1, { stream: "other" })], at(0)), code("WRONG_STREAM"))
  await assert.rejects(run([delivery(2)], at(2)), code("INVALID_CURSOR"))
  await assert.rejects(run([delivery(3, { epoch: "b" })], at(2, { epoch: "a" })), code("INVALID_CURSOR"))
  // A function that forgets the cursor would show old events again and move the saved position back.
  await assert.rejects(run(() => readResumableFrames(connectTo(five), { cursor: at(0), parse }), at(2)), code("INVALID_CURSOR"))
  // Even when the saved cursor has an epoch and the forgotten reader has none.
  await assert.rejects(run(() => readResumableFrames(connectTo(five), { cursor: at(0), parse }), at(2, { epoch: "a" })), code("INVALID_CURSOR"))
  // A function that returns a reader for another stream must be rejected with WRONG_STREAM.
  const otherLog = createReplayBuffer({ stream: "other" })
  otherLog.end({ id: "x", text: "y" })
  await assert.rejects(run(() => readResumableFrames(connectTo(otherLog), { cursor: { stream: "other", afterSequence: 0 }, parse }), at(0)), code("WRONG_STREAM"))
  assert.deepEqual(seen, [])
})

test("a FrameDelivery source stops immediately on frame.end without displaying later deliveries", async () => {
  const shown = [], saved = []
  const deliveries = [
    { frame: { stream: "notes", sequence: 1, data: "first", end: "completed" }, ack: () => at(1) },
    { frame: { stream: "notes", sequence: 2, data: "after-end" }, ack: () => at(2) },
  ]
  const res = await consumeDisplayed(deliveries, {
    cursor: at(0),
    display: frame => { shown.push(frame.sequence) },
    save: c => { saved.push(c.afterSequence) },
  })
  assert.deepEqual(shown, [1])
  assert.deepEqual(saved, [1])
  assert.deepEqual(res, { cursor: at(1), end: "completed" })
})

test("an abort during display stops immediately without pulling the next event", async () => {
  const controller = new AbortController(), reason = new Error("stop-now")
  const pulled = [], shown = [], saved = []
  async function* slow() {
    for (let i = 1; i <= 4; i++) {
      if (i === 3) await new Promise(resolve => setTimeout(resolve, 500))
      pulled.push(i)
      yield { sequence: i, id: `n-${i}` }
    }
  }
  const t0 = performance.now()
  await assert.rejects(consumeDisplayed(slow(), {
    cursor: at(0),
    signal: controller.signal,
    display: event => {
      shown.push(event.sequence)
      if (event.sequence === 2) controller.abort(reason)
    },
    save: c => { saved.push(c.afterSequence) },
  }), error => error === reason)
  assert.ok(performance.now() - t0 < 350, "did not wait for event 3")
  assert.deepEqual([pulled, shown, saved], [[1, 2], [1, 2], [1, 2]])
})

// --- Kinds of sources ---

test("a value in parts takes several numbers, and its position is that of the delivery", async () => {
  const log = createReplayBuffer({ stream: "notes", epoch: "r", maxFrameBytes: 1024 })
  log.append({ id: "long", text: "x".repeat(5000) })
  log.end({ id: "last", text: "" })
  const saved = [], open = cursor => readResumableFrames(connectTo(log, 2), { cursor, parse })
  const first = consumeDisplayed(open, { cursor: at(0), display: ({ data }) => { if (data.id === "last") throw new Error("broke") }, save: c => { saved.push(c) } })
  await assert.rejects(first, /broke/)
  assert.deepEqual(saved, [at(log.latestCursor().afterSequence - 1, { epoch: "r" })])
  assert.ok(saved[0].afterSequence > 3)
  const shown = []
  const result = await consumeDisplayed(open, { cursor: saved[0], display: ({ data }) => { shown.push(data.id) }, save() {} })
  assert.deepEqual([shown, result], [["last"], { cursor: log.latestCursor(), end: "completed" }])
})

test("a delivery saves its own cursor only at the frame sequence", async () => {
  const cursor = at(7, { cursor: 90, epoch: "r" }), saved = []
  const frame = { stream: "notes", sequence: 6, data: 0 }
  await assert.rejects(consumeDisplayed([{ frame, cursor, ack: assert.fail }], {
    cursor: at(5), display: assert.fail, save: assert.fail,
  }), code("SEQUENCE_GAP"))
  await consumeDisplayed([{ frame: { ...frame, sequence: 7 }, cursor, ack: () => cursor }], {
    cursor: at(6), display() {}, save: c => { saved.push(c) },
  })
  assert.deepEqual(saved, [cursor])
})

test("the end comes from the last event, from a reader, from a session, and from a repeated last event", async () => {
  const options = { cursor: at(0), display() {}, save() {} }
  const frames = five.replayAfter(0).frames, done = { cursor: at(5), end: "completed" }
  assert.deepEqual(await consumeDisplayed(frames, options), done)
  assert.deepEqual(await consumeDisplayed(sources.readResumableFrames, options), done)
  assert.deepEqual(await consumeDisplayed(sources["deliveries of 0.1.0, without cursor"], options), done)
  // Resumed exactly at the end: the server repeats its last event, and nobody shows it a second time.
  const none = { cursor: at(5), display: () => assert.fail("shown again"), save: () => assert.fail("saved again") }
  assert.deepEqual(await consumeDisplayed(frames, none), done)
  assert.deepEqual(await consumeDisplayed(sources.readResumableFrames, none), done)
  assert.deepEqual(await consumeDisplayed([], none), { cursor: at(5) })
  // A connection that breaks after the last event, or while it closes, has nothing left to give.
  let opens = 0
  const breaking = events => async function* () { opens++; try { yield* events } finally { throw new Error("reset") } }
  for (const events of [frames, sources["deliveries of 0.1.0, without cursor"](at(0))]) {
    opens = 0
    assert.deepEqual(await consumeDisplayed(breaking(events), { ...options, retry: instant() }), done)
    assert.deepEqual([opens, await consumeDisplayed(breaking(events)(), options)], [1, done])
  }

  const log = logOf(5, { epoch: "r" }), shown = []
  const session = createStreamSession({ parse, retry: instant(), connect(requests, signal) {
    const sender = createFairSender({ resolve: () => log, signal })
    for (const request of requests) sender.request(request)
    return { source: sender, send: request => sender.request(request) }
  } })
  const display = ({ sequence }) => { shown.push(sequence) }
  assert.deepEqual(await consumeDisplayed(session.open(at(0)), { ...options, display }), { cursor: at(5, { epoch: "r" }), end: "completed" })
  assert.deepEqual(await consumeDisplayed(session.open(at(5, { epoch: "r" })), { ...none, cursor: at(5, { epoch: "r" }) }), { cursor: at(5, { epoch: "r" }), end: "completed" })
  assert.deepEqual(shown, [1, 2, 3, 4, 5])
  session.close()
})

test("the log position and the run of an ordinary event are saved with it", async () => {
  const saved = [], events = [{ sequence: 1, epoch: "r" }, { sequence: 2, epoch: "r", cursor: 40 }, { sequence: 2, epoch: "r", cursor: 40 }, { sequence: 3, epoch: "r" }]
  await consumeDisplayed(events, { cursor: at(0), display() {}, save: c => { saved.push(c) } })
  assert.deepEqual(saved, [at(1, { epoch: "r" }), at(2, { epoch: "r", cursor: 40 }), at(3, { epoch: "r", cursor: 40 })])
  await assert.rejects(consumeDisplayed([{ sequence: 4 }], { cursor: saved.at(-1), display: () => assert.fail("shown"), save() {} }), error => error instanceof ReplayWindowExpiredError)
})

test("your event reaches display unchanged, and a changed cursor changes nothing", async () => {
  const events = notes(3), got = [], saved = []
  const result = await consumeDisplayed(events, {
    cursor: at(0),
    display(event, cursor) { got.push(event); assert.equal(cursor.afterSequence, event.sequence); cursor.afterSequence = 99 },
    save(cursor, event) { saved.push([cursor.afterSequence, event.id]); cursor.afterSequence = 99 },
  })
  got.forEach((event, i) => assert.equal(event, events[i]))
  assert.deepEqual([saved, result], [[[1, "note-1"], [2, "note-2"], [3, "note-3"]], { cursor: at(3) }])
})

test("a snapshot of a reader moves the position between two events", async () => {
  const old = at(2, { epoch: "a" }), log = logOf(5, { epoch: "b" }), saved = []
  const reader = readResumableFrames(cursor => {
    const page = log.page(cursor)
    if (page.gap) throw new ReplayWindowExpiredError({ stream: "notes", requestedAfterSequence: 2, earliestSequence: 1, latestSequence: 5, reason: page.reason })
    return connectTo(log)(cursor)
  }, { cursor: old, parse, onResync: () => at(1, { epoch: "b" }) })
  const result = await consumeDisplayed(reader, { display() {}, save: c => { saved.push(c.afterSequence) } })
  assert.deepEqual([saved, result], [[2, 3, 4, 5], { cursor: at(5, { epoch: "b" }), end: "completed" }])
})

// --- Stop ---

test("an abort during display saves what was shown and stops", async () => {
  for (const [name, open] of Object.entries(sources)) {
    const controller = new AbortController(), reason = new Error("the user left"), shown = [], saved = []
    const run = consumeDisplayed(open, {
      cursor: at(0), signal: controller.signal, retry: instant(),
      async display(event) {
        await Promise.resolve()
        shown.push(idOf(event))
        if (shown.length === 2) controller.abort(reason)
      },
      save: ({ afterSequence }) => { saved.push(afterSequence) },
    })
    await assert.rejects(run, error => error === reason, name)
    assert.deepEqual([shown.length, saved], [2, [1, 2]], name)
  }
})

test("an abort ends a wait for the next attempt and a source that uses the signal, and leaves no listener", async () => {
  const { getEventListeners } = await import("node:events")
  const options = { cursor: at(0), display() {}, save() {} }
  for (const source of [
    () => { throw new TypeError("offline") },
    (_, signal) => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true })),
  ]) {
    const controller = new AbortController(), reason = new Error("the user left")
    const run = consumeDisplayed(source, { ...options, signal: controller.signal, retry: { next: () => 60_000, progress() {} } })
    setTimeout(() => controller.abort(reason), 10)
    await assert.rejects(run, error => error === reason)
    assert.equal(getEventListeners(controller.signal, "abort").length, 0)
  }
  await assert.rejects(consumeDisplayed(() => assert.fail("opened"), { ...options, signal: AbortSignal.abort(new Error("before")) }), /before/)
})

// --- Options, types and the text ---

test("a wrong option throws INVALID_OPTIONS with its name, before the source opens", async () => {
  const hook = () => {}, open = () => assert.fail("opened"), retry = { next: hook, progress: hook }
  const good = { cursor: at(0), display: hook, save: hook }
  for (const [name, source, options] of [
    ["source", undefined, good], ["source", null, good], ["source", {}, good], ["source", "text", good],
    ["display", open, undefined], ["display", open, { ...good, display: undefined }], ["display", open, { ...good, display: "x" }],
    ["save", open, { ...good, save: undefined }], ["save", open, { ...good, save: null }],
    ["cursor", open, { ...good, cursor: undefined }], ["cursor", [], { ...good, cursor: undefined }],
    ["retry", open, { ...good, retry: {} }], ["retry", open, { ...good, retry: null }], ["retry", open, { ...good, retry: { ...retry, wait: 1 } }],
    ["retry", [], { ...good, retry }], ["signal", open, { ...good, signal: {} }], ["signal", open, { ...good, signal: null }],
  ]) {
    await assert.rejects(consumeDisplayed(source, options), error => error instanceof ChatProtocolError && error.code === "INVALID_OPTIONS" && error.message.includes(name), name)
  }
  await assert.rejects(consumeDisplayed(open, { ...good, cursor: { stream: "notes" } }), code("INVALID_CURSOR"))
  let opens = 0
  await assert.rejects(consumeDisplayed(() => { opens++; return 5 }, { ...good, retry: { ...retry, next: () => 0 } }), error => error.code === "INVALID_OPTIONS" && error.message.includes("source"))
  assert.equal(opens, 1)
})

test("typed code compiles with every strict flag, and display knows its event", { timeout: 120_000 }, async () => {
  const { default: ts } = await import("typescript")
  const file = join(root, "typed-display.ts")
  const program = `
    import { consumeDisplayed, longRunning, readResumableFrames, type Cursor, type DisplayOptions, type DisplayResult, type Frame, type ResumableConnect, type StreamSession } from "./dist/index.js"
    import { consumeDisplayed as same, type Retry } from "./dist/durable.js"
    type Note = { sequence: number; id: string; text: string }
    /** Your own wrapper for any data. */
    export const follow = <T>(connect: ResumableConnect, cursor: Cursor, parse: (value: unknown) => T, show: (data: T) => void) =>
      consumeDisplayed(readResumableFrames(connect, { cursor, parse }), { display: frame => show(frame.data), save: () => {} })
    export async function use(notes: AsyncIterable<Note>, connect: ResumableConnect, session: StreamSession<string>, cursor: Cursor, retry: Retry) {
      const save = (next: Cursor) => { cursor = next }
      const results: DisplayResult[] = [
        await consumeDisplayed(notes, { cursor, display: note => { const text: string = note.text; return text }, save }),
        await consumeDisplayed((from, signal) => { signal?.throwIfAborted(); return from.afterSequence ? [] : notes }, { cursor, display: note => note.id.length, save, retry }),
        await consumeDisplayed([{ sequence: 1, id: "a" }], { cursor, display: note => note.id, save: async (_, note) => { note.id } }),
        await same(readResumableFrames(connect, { ...longRunning(), cursor, parse: String }), { display: async frame => frame.data.length, save }),
        await same(from => readResumableFrames(connect, { cursor: from, parse: String }), { cursor, display: frame => frame.data.length, save, retry }),
        await same(session.open(cursor), { cursor, display: frame => frame.data.length, save }),
      ]
      await consumeDisplayed(from => readResumableFrames(connect, { cursor: from, parse: String }), { cursor, display: frame => frame.data.length, save })
      const options: DisplayOptions<Frame<string>> = { display: frame => frame.data, save }
      // @ts-expect-error A caller that saves nothing must write that down.
      void consumeDisplayed(notes, { cursor, display: () => {} })
      // @ts-expect-error An ordinary event needs a number.
      void consumeDisplayed([{ id: "a" }], { cursor, display: () => {}, save })
      return [results.map(({ cursor, end }) => [cursor.afterSequence, end]), options]
    }`
  const settings = {
    strict: true, exactOptionalPropertyTypes: true, noUncheckedIndexedAccess: true, noEmit: true, types: [],
    target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext,
  }
  const host = ts.createCompilerHost(settings), { readFile, fileExists } = host
  host.readFile = name => name === file ? program : readFile(name)
  host.fileExists = name => name === file || fileExists(name)
  host.getSourceFile = (name, version) => { const content = host.readFile(name); return content === undefined ? undefined : ts.createSourceFile(name, content, version) }
  const problems = ts.getPreEmitDiagnostics(ts.createProgram([file], settings, host))
  assert.deepEqual(problems.map(({ messageText }) => ts.flattenDiagnosticMessageText(messageText, "\n")), [])
})

const lines = text => text.trimEnd().split("\n").length
/** The complete programs of the guide: every line that a user writes, with the import, the storage and empty lines. */
function wirings() {
  const guide = readFileSync(join(root, "docs/RECOVERY.md"), "utf8")
  const section = guide.split(/^## /m).find(text => text.startsWith("Show, then save"))
  assert.ok(section, "docs/RECOVERY.md has the section")
  return [...section.matchAll(/^```js\n([\s\S]*?)^```$/gm)].map(match => match[1])
}

test("the complete wiring has at most 10 lines, with the import and the storage, and it recovers in two processes", { timeout: 60_000 }, () => {
  const programs = wirings()
  assert.equal(programs.length, 2)
  for (const program of programs) {
    assert.ok(lines(program) <= 10, `${lines(program)} lines`)
    assert.match(program, /^import \{[^}]*consumeDisplayed[^}]*\} from "@phil8-li\/open-resumable-chat-stream"\n/)
    for (const line of program.split("\n")) assert.ok(line.length <= 140 && !line.includes(";"), `no hidden lines: ${line}`)
    // What an application has already: a stream, a way to show an event, and the storage of the browser.
    const run = (stored, broken) => {
      const world = `
        import * as lib from "@phil8-li/open-resumable-chat-stream"
        const stored = ${JSON.stringify(stored)}, shown = []
        Object.defineProperty(globalThis, "localStorage", { value: { getItem: key => stored[key] ?? null, setItem: (key, text) => { stored[key] = text } } })
        const log = lib.createReplayBuffer({ stream: "notes-1", epoch: "r" })
        for (let i = 1; i < 5; i++) log.append({ id: "n" + i, text: "Page " + i })
        log.end({ id: "n5", text: "Page 5" })
        globalThis.fetch = async url => {
          const query = new URL(url, "http://localhost").searchParams
          return new Response(log.page({ stream: "notes-1", afterSequence: Number(query.get("after")), ...(query.has("epoch") && { epoch: query.get("epoch") }) }).bytes)
        }
        const openNotes = ({ afterSequence }) => log.replayAfter(afterSequence).frames.map(({ sequence, data }) => ({ sequence, ...data }))
        const showNote = note => {
          if (${broken} && note.id === "n3") throw new Error("the renderer broke")
          shown.push(note.id)
        }
        const rows = { set: (id, text) => showNote({ id, text }) }
        process.on("exit", () => console.log(JSON.stringify({ stored, shown })))\n`
      const { status, stdout, stderr } = spawnSync(process.execPath, ["--input-type=module"], { cwd: root, input: world + program, encoding: "utf8" })
      return { status, stderr, ...JSON.parse(stdout) }
    }
    const first = run({}, true)
    assert.match(first.stderr, /the renderer broke/)
    assert.deepEqual([first.status, first.shown, JSON.parse(first.stored["notes-1"]).afterSequence], [1, ["n1", "n2"], 2])
    const second = run(first.stored, false)
    assert.deepEqual([second.status, second.shown, JSON.parse(second.stored["notes-1"]).afterSequence], [0, ["n3", "n4", "n5"], 5], second.stderr)
  }
})

test("the example runs, and its wiring has at most 10 lines", { timeout: 60_000 }, () => {
  const file = join(root, "examples/display-confirmed.mjs"), text = readFileSync(file, "utf8")
  const part = name => text.split(`// ${name}\n`)[1]?.split(`// end of ${name}\n`)[0]
  const wiring = part("wiring"), before = part("what you delete")
  assert.match(wiring, /^import \{ consumeDisplayed, createRetry \} from "\.\.\/dist\/index\.js"\n/)
  assert.ok(lines(wiring) <= 10, `${lines(wiring)} lines`)
  assert.ok(lines(before) >= 25, `${lines(before)} lines by hand`)
  const { status, stdout, stderr } = spawnSync(process.execPath, [file], { encoding: "utf8" })
  assert.equal(status, 0, stderr)
  assert.match(stdout, new RegExp(`${lines(before)} lines by hand, ${lines(wiring)} with consumeDisplayed`))
})

test("reader ahead of saved position", async () => {
  const open = () => readFrames(connectTo(logOf(3))(at(2)), { cursor: at(2), parse })
  const seen = []
  await assert.rejects(consumeDisplayed(open, {
    cursor: at(0), display: frame => seen.push(frame.sequence), save: cursor => seen.push(cursor.afterSequence),
  }), code("INVALID_CURSOR"))
  assert.deepEqual(seen, [])
})

test("delivery cursor identity", async () => {
  const frame = { stream: "notes", sequence: 1, data: 0, epoch: "r" }
  for (const cursor of [at(99, { stream: "other", epoch: "r" }), at(1, { epoch: "other" })]) {
    await assert.rejects(consumeDisplayed([{ frame, cursor, ack: assert.fail }], {
      cursor: at(0), display: assert.fail, save: assert.fail,
    }), code("INVALID_CURSOR"))
  }
})

test("delivery cursor cannot advance a repeated frame", async () => {
  const frame = { stream: "notes", sequence: 1, data: 0 }
  await assert.rejects(consumeDisplayed([{ frame, cursor: at(2), ack: assert.fail }], {
    cursor: at(1), display: assert.fail, save: assert.fail,
  }), code("INVALID_CURSOR"))
})

test("legacy delivery missing epoch", async () => {
  const frame = { stream: "notes", sequence: 1, data: 0 }
  await assert.rejects(consumeDisplayed([{ frame, ack: assert.fail }], {
    cursor: at(0, { epoch: "r" }), display: assert.fail, save: assert.fail,
  }), code("REPLAY_WINDOW_EXPIRED"))
})

test("mixed source overlap", async () => {
  const frame = { stream: "notes", sequence: 1, data: 0 }
  const shown = [], saved = []
  await consumeDisplayed([{ frame, ack: () => at(1) }, { sequence: 1 }, { sequence: 2 }], {
    cursor: at(0), display: event => shown.push(event.sequence), save: c => saved.push(c.afterSequence),
  })
  assert.deepEqual([shown, saved], [[1, 2], [1, 2]])
})

test("reader starting position", async () => {
  for (const direct of [false, true]) {
    for (const position of [101, 2, 11, 100, 102, 999, undefined]) {
      const cursor = at(1, { cursor: 101 })
      const open = () => readFrames((async function* () {
        yield encode({ stream: "notes", sequence: 2, cursor: (position ?? 1) + 1, data: 0 })
      })(), { cursor: at(1, { cursor: position }), parse })
      const calls = []
      const run = consumeDisplayed(direct ? open() : open, {
        cursor, display: () => calls.push("shown"), save: c => calls.push(c.cursor),
      })
      if (position === 101) {
        await run
        assert.deepEqual(calls, ["shown", 102])
      } else {
        await assert.rejects(run, code("INVALID_CURSOR"))
        assert.deepEqual(calls, [])
      }
    }
  }
})

test("delivery position never regresses", async () => {
  for (const legacy of [false, true]) {
    for (const position of [102, 500, 11, 1, 2, 50, 99, 100]) {
      const calls = []
      const frame = { stream: "notes", sequence: 2, cursor: position, data: 0 }
      const cursor = at(2, { cursor: position })
      const run = consumeDisplayed([{ frame, cursor: legacy ? undefined : cursor, ack: () => calls.push("ack") }], {
        cursor: at(1, { cursor: 101 }), display: () => calls.push("shown"), save: c => calls.push(c.cursor),
      })
      if (position > 101) {
        await run
        assert.deepEqual(calls, ["shown", position, "ack"])
      } else {
        await assert.rejects(run, code("INVALID_CURSOR"))
        assert.deepEqual(calls, [])
      }
    }
  }
})

test("reader updates cannot roll back a saved position within a run", async () => {
  const cursor = at(5, { cursor: 101 })
  for (const stale of [at(4, { cursor: 102 }), at(6, { cursor: 100 }), at(6)]) {
    for (const empty of [false, true]) {
      let current = cursor
      const source = {
        committed: () => current,
        *[Symbol.iterator]() {
          current = stale
          if (!empty) yield { frame: { stream: "notes", sequence: 7, cursor: 103 }, ack() {} }
        },
      }
      await assert.rejects(consumeDisplayed(source, { cursor, display() {}, save() {} }), code("INVALID_CURSOR"))
    }
  }
})

test("a snapshot introducing an epoch starts a new history", async () => {
  for (const position of [3, 5, 12, 4, 8, 17, 24, 31, 75, 101]) {
    for (const epoch of [undefined, "old"]) {
      const cursor = at(position, { epoch, cursor: 100 + position })
      const log = logOf(2, { epoch: "b" }), calls = []
      const reader = readResumableFrames(from => {
        if (from.epoch !== "b") throw new ReplayWindowExpiredError({
          stream: "notes", requestedAfterSequence: position, earliestSequence: 1, latestSequence: 2, reason: "ahead",
        })
        return connectTo(log)(from)
      }, { cursor, parse, onResync: () => at(1, { epoch: "b" }) })
      const result = await consumeDisplayed(reader, {
        display: frame => calls.push(frame.sequence), save: saved => calls.push(saved),
      })
      assert.deepEqual(calls, [2, log.latestCursor()])
      assert.deepEqual(result, { cursor: log.latestCursor(), end: "completed" })
    }
  }
})

test("explicit delivery cursors must advance while omitted cursors can carry forward", async () => {
  for (const position of [1, 2, 5, 9, 10, 20, 80, 100, 231, 1000]) {
    const saved = position + 100
    for (const legacy of [true, false]) {
      for (const cursor of [saved, saved + 1, undefined]) {
        const calls = [], sequence = position + 1
        const frame = { stream: "notes", sequence, cursor, data: 0 }
        const next = at(sequence, { cursor: cursor ?? saved })
        const run = consumeDisplayed([{ frame, cursor: legacy ? undefined : next, ack: () => calls.push("ack") }], {
          cursor: at(position, { cursor: saved }), display: () => calls.push("display"), save: c => calls.push(c),
        })
        if (cursor === saved) {
          await assert.rejects(run, code("INVALID_CURSOR"))
          assert.deepEqual(calls, [])
        } else {
          await run
          assert.deepEqual(calls, ["display", next, "ack"])
        }
      }
    }
  }
})

test("a delivery introducing an epoch cannot reset the log cursor without a snapshot", async () => {
  for (const position of [1, 2, 3, 5, 8, 10, 11, 12, 15, 40]) {
    const frame = { stream: "notes", sequence: position + 1, epoch: "b", data: 0 }
    const cursor = at(frame.sequence, { epoch: "b", cursor: position + 2 })
    await assert.rejects(consumeDisplayed([{ frame, cursor, ack: assert.fail }], {
      cursor: at(position, { cursor: position + 100 }), display: assert.fail, save: assert.fail,
    }), code("INVALID_CURSOR"))
  }
})

for (const queued of [false, true]) {
  test(queued ? "queued deliveries cannot skip outstanding events" : "wrapped deliveries must follow the saved sequence", async () => {
    const failures = []
    for (const position of [0, 1, 2, 4, 7, 15, 23, 50, 100, 1000]) {
      for (const skip of [0, 1, 2]) {
        const cursor = at(position)
        const reader = readFrames((async function* () {
          for (let i = queued ? 1 : skip + 1; i <= skip + 1; i++) {
            yield encode({ stream: "notes", sequence: position + i, data: i })
          }
        })(), { cursor: queued ? cursor : at(position + skip), parse, maxQueuedFrames: 3 })
        if (queued) for (let i = 0; i < skip; i++) await reader.next()
        const events = queued ? reader : (async function* () { yield* reader })()
        const calls = []
        const result = await consumeDisplayed(events, {
          cursor, display: frame => calls.push(frame.sequence), save: next => calls.push(next.afterSequence),
        }).catch(error => error.code)
        if (skip === 0) {
          assert.deepEqual(calls, [position + 1, position + 1])
          assert.deepEqual(result.cursor, at(position + 1))
        } else if (calls.length || result !== "SEQUENCE_GAP") failures.push({ position, skip, calls, result })
      }
    }
    assert.deepEqual(failures, [])
  })
}

test("multipart deliveries must start at the next unsaved part", async () => {
  const failures = []
  for (let count = 2; count <= 11; count++) {
    for (const skip of [0, 1]) {
      const chunks = []
      if (skip) chunks.push(encode({ stream: "notes", sequence: 1, data: 0 }))
      for (let part = 1; part <= count; part++) {
        const line = { stream: "notes", sequence: skip + part, part, parts: count, text: part === 1 ? "1" : "0" }
        chunks.push(new TextEncoder().encode(JSON.stringify(line) + "\n"))
      }
      const reader = readFrames((async function* () { yield* chunks })(), { cursor: at(0), parse, maxQueuedFrames: 3 })
      if (skip) await reader.next()
      const mux = lib.createStreamMultiplexer({ parse })
      for (const chunk of chunks) mux.push(chunk)
      for (const source of [reader, mux.drain("notes").slice(skip)]) {
        const calls = []
        const result = await consumeDisplayed(source, {
          cursor: at(0), display: frame => calls.push(frame.sequence), save: c => calls.push(c.afterSequence),
        }).catch(error => error.code)
        if (!skip) assert.deepEqual([calls, result.cursor], [[count, count], at(count)])
        else if (calls.length || result !== "SEQUENCE_GAP") failures.push({ count, calls, result })
      }
    }
  }
  assert.deepEqual(failures, [])
})

test("delivery checkpoints cannot skip later events", async () => {
  const failures = []
  for (const position of [0, 1, 2, 4, 8, 15, 31, 64, 100, 1000]) {
    for (const jump of [0, 1, 2, 10]) {
      const sequence = position + 1, cursor = at(sequence + jump)
      const frame = { stream: "notes", sequence, data: 0 }
      const calls = []
      const result = await consumeDisplayed([{ frame, cursor, ack() { calls.push("ack"); return cursor } },
        ...notes(2, sequence + 1)], {
        cursor: at(position), display: e => calls.push(e.sequence), save: c => calls.push(c.afterSequence),
      }).catch(error => error.code)
      if (!jump) {
        assert.deepEqual(calls, [sequence, sequence, "ack", sequence + 1, sequence + 1, sequence + 2, sequence + 2])
        assert.deepEqual(result.cursor, at(sequence + 2))
      } else if (calls.length || result !== "SEQUENCE_GAP") failures.push({ position, jump, calls, result })
    }
  }
  assert.deepEqual(failures, [])
})

test("mapped multipart deliveries preserve their sequence range", async () => {
  const failures = []
  for (let n = 0; n < 10; n++) {
    const log = createReplayBuffer({ stream: "notes", epoch: "r", maxFrameBytes: 1024 })
    for (let i = 0; i < n; i++) log.append(i)
    const text = "x".repeat(1500 + 1000 * n)
    log.end(text)
    const cursor = at(n, { epoch: "r" })
    const chunks = connectTo(log, 2)(cursor)
    const mux = lib.createStreamMultiplexer({ parse })
    for await (const chunk of connectTo(log)(at(0))) mux.push(chunk)
    const deliveries = mux.drain("notes")
    for (const delivery of deliveries.splice(0, n)) delivery.ack()
    for (const source of [readFrames(chunks, { cursor, parse }), deliveries]) {
      async function* mapped() {
        for await (const { frame, cursor, ack } of source) yield { frame: { ...frame, data: frame.data.length }, cursor, ack }
      }
      const calls = []
      const result = await consumeDisplayed(mapped(), {
        cursor, display: frame => calls.push(frame.data), save: c => calls.push(c),
      }).catch(error => error.code)
      if (result.end !== "completed") failures.push({ n, result })
      else assert.deepEqual(calls, [text.length, log.latestCursor()])
    }
  }
  assert.deepEqual(failures, [])
})

test("onResync replaces the display position with or without an epoch", async () => {
  for (const [before, after] of [[undefined, undefined], ["a", "a"], ["a", undefined], [undefined, "b"], ["a", "b"]]) {
    for (const position of [1, 3, 5]) {
      for (const ended of [false, true]) {
        const cursor = at(7, { ...(before && { epoch: before }), ...(position !== 1 && { cursor: 100 }) })
        const snapshot = at(position, { ...(after && { epoch: after }), ...(position === 5 && { cursor: 10 }) })
        const sequence = ended ? position : position + 1
        const expected = { ...snapshot, afterSequence: sequence }
        const calls = []
        const connect = fetchFrames({
          request: from => ({ url: "https://notes.example/" + from.afterSequence }),
          fetch: async url => url.endsWith("/7")
            ? new Response(JSON.stringify({ reason: "ahead" }), { status: 410 })
            : new Response(encode({ stream: "notes", sequence, epoch: after, data: 1, end: "completed" })),
        })
        const reader = readResumableFrames(connect, { cursor, parse, onResync(error) {
          assert.equal(error.reason, "ahead")
          return snapshot
        } })
        const result = await consumeDisplayed(reader, {
          display: frame => calls.push(frame.sequence), save: saved => calls.push(saved),
        })
        assert.deepEqual(calls, ended ? [] : [sequence, expected])
        assert.deepEqual(result, { cursor: expected, end: "completed" })
      }
    }
  }
})
