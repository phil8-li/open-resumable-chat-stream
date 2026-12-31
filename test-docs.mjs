// The documentation is checked like code: every JavaScript sample runs, every public name and error code is described,
// and every link, command and count is right. A new sample needs an entry in SAMPLES.
import test from "node:test"
import assert from "node:assert/strict"
import { execFile, execFileSync } from "node:child_process"
import { existsSync, readdirSync, readFileSync } from "node:fs"
import { dirname, join, normalize } from "node:path"
import { fileURLToPath } from "node:url"
import * as lib from "./dist/index.js"

const root = fileURLToPath(new URL(".", import.meta.url))
const read = file => readFileSync(join(root, file), "utf8")
const pages = ["README.md", "AGENTS.md", "CONTRIBUTING.md", "CHANGELOG.md", "site/setup.md", ...readdirSync(join(root, "docs")).map(name => `docs/${name}`)]
const blocks = (file, language) => [...read(file).matchAll(/^```(\w*)\n([\s\S]*?)^```$/gm)].filter(match => match[1] === language).map(match => match[2])

/** Runs a module inside the package, so that it imports the package by its name, as a user does. */
function run(code) {
  return new Promise((resolve, reject) => {
    const child = execFile(process.execPath, ["--input-type=module"], { cwd: root, timeout: 60_000 },
      (error, stdout, stderr) => error ? reject(new Error(`${stderr || error}\n${stdout}`)) : resolve(stdout))
    child.stdin.end(code)
  })
}

const SETUP = `
import * as lib from "@phil8-li/open-resumable-chat-stream"
import assert from "node:assert/strict"
import { setTimeout as delay } from "node:timers/promises"
const signal = new AbortController().signal
/** A log with three events, and fetch() that serves its pages by the query of the request. */
const serveLog = (log, answer = () => undefined) => {
  let calls = 0
  globalThis.fetch = async (url) => {
    const query = new URL(url, "http://host").searchParams
    const page = log().page({ stream: log().latestCursor().stream, afterSequence: Number(query.get("after")), ...(query.has("epoch") && { epoch: query.get("epoch") }) })
    if (page.gap) return new Response(JSON.stringify({ notice: "expired", reason: page.reason, requested: 0, earliest: 1, latest: 1 }), { status: 410 })
    return answer(++calls, page) ?? new Response(page.bytes)
  }
}
const logOf = (stream, epoch, ...events) => {
  const log = lib.createReplayBuffer({ stream, epoch })
  for (const event of events.slice(0, -1)) log.append(event)
  log.end(events.at(-1))
  return log
}
const connectTo = log => async cursor => lib.fromReadableStream(new Response(log.page(cursor).bytes).body)
`

/** For each page, one entry for each sample: the code around it. */
const SAMPLES = {
  "README.md": [null], // has its own test
  "docs/RECOVERY.md": [
    [`
      let log = logOf("task-7", "run-1", "a", "b", "c")
      serveLog(() => log, (call, page) => {
        if (call > 1) return
        log = logOf("task-7", "run-2", "x", "y", "z") // the server starts again after two events
        return new Response(page.bytes.subarray(0, page.bytes.length / 3 * 2 + 9))
      })
      const seen = []
      const applyToState = data => { seen.push(data) }, replaceState = state => { seen.length = 0; seen.push(state) }
      const fetchSnapshot = async () => ({ state: "x", cursor: { stream: "task-7", afterSequence: 1, epoch: "run-2" } })`,
    `assert.deepEqual([stream.ended(), ...seen], ["completed", "x", "y", "z"])`],
    [`
      const connect = connectTo(logOf("task-7", "run-1", "a", "b", "c")), saves = []
      const store = { load: async () => undefined, save: async (_, checkpoint) => { saves.push(checkpoint) } }
      const fetchSnapshot = async () => assert.fail("no snapshot needed")`,
    `assert.deepEqual([state.text, end, saves.at(-1).cursor], ["abc", "completed", { stream: "task-7", afterSequence: 3, epoch: "run-1" }])`],
    [`
      const stream = lib.readFrames(await connectTo(logOf("s", "r", 1, 2))({ stream: "s", afterSequence: 0 }), { cursor: { stream: "s", afterSequence: 0 }, parse: v => v })
      const rows = [], db = { transaction: action => action({ insertEvent: async frame => { rows.push(frame.data) }, saveCursor: async cursor => { rows.push(cursor.afterSequence) } }) }`,
    `assert.deepEqual(rows, [1, 1, 2, 2])`],
    [`
      const table = new Map(), db = {
        transaction(name, mode, options) {
          assert.equal(name, "checkpoints")
          const tx = { error: null, objectStore: () => ({
            get: key => ({ result: table.get(key) }), put: (value, key) => { table.set(key, structuredClone(value)); return { result: key } },
          }) }
          queueMicrotask(() => tx.oncomplete())
          return tx
        },
      }`,
    `const connect = connectTo(logOf("s", "r", 1, 2, 3))
     const options = { stream: "s", connect, store, parse: v => v, initial: () => 0, apply: (sum, frame) => sum + frame.data }
     assert.equal((await lib.consumeDurable(options)).state, 6)
     assert.equal((await lib.consumeDurable({ ...options, connect: () => assert.fail("finished") })).state, 6)`],
    [`
      const items = {}, shown = [], showNote = async text => { shown.push(text) }
      Object.defineProperty(globalThis, "localStorage", { value: { getItem: key => items[key] ?? null, setItem: (key, text) => { items[key] = text } } })
      const log = logOf("notes-1", "r", "a", "b", "c")
      serveLog(() => log)`,
    `assert.deepEqual(shown, ["a", "b", "c"])
     assert.deepEqual(JSON.parse(items["notes-1"]), { stream: "notes-1", afterSequence: 3, epoch: "r" })`],
    [`
      const items = {}, rows = new Map([["n1", "one"]]) // the last run showed note 1 and stopped before it saved
      Object.defineProperty(globalThis, "localStorage", { value: { getItem: key => items[key] ?? null, setItem: (key, text) => { items[key] = text } } })
      const openNotes = ({ afterSequence }) => [1, 2].slice(afterSequence).map(sequence => ({ sequence, id: "n" + sequence, text: "note " + sequence }))`,
    `assert.deepEqual([...rows], [["n1", "note 1"], ["n2", "note 2"]])
     assert.deepEqual(JSON.parse(items["notes-1"]), { stream: "notes-1", afterSequence: 2 })`],
    [`
      const connect = connectTo(logOf("station-north", "run-1", { id: "r1", tempC: 18 }, { id: "r2", tempC: 19 }, { id: "r3", tempC: 20 }, { id: "r4", tempC: "invalid" }))
      const recorded = new Map(), checked = []
      let lostOnce = false
      const keyOf = pending => \`\${pending.stream}:\${pending.epoch}:\${pending.sequence}\`
      const publishReading = async (pending, data) => {
        if (data.id === "r2" && !lostOnce) { lostOnce = true; return "unknown" }
        recorded.set(keyOf(pending), { id: data.id, tempC: data.tempC })
        return "accepted"
      }
      const checkReadingRecorded = async pending => {
        checked.push(keyOf(pending))
        return recorded.has(keyOf(pending)) ? "applied" : "not_applied"
      }`,
    `assert.deepEqual(checked, ["station-north:run-1:2"])
     assert.deepEqual([...recorded.values()].map(entry => entry.id), ["r1", "r2", "r3"])
     assert.equal(replay.stats().duplicates, 1)
     assert.equal(result.status, "rejected")
     assert.equal(result.pending.eventId, "r4")
     assert.deepEqual(cursor, { stream: "station-north", afterSequence: 3, epoch: "run-1" })`],
  ],
  "docs/MULTIPLEXING.md": [
    [`${blocks("docs/SERVER.md", "js")[0]}
      await new Promise(ready => server.listen(0, "127.0.0.1", ready))
      const real = fetch, address = "http://127.0.0.1:" + server.address().port
      globalThis.fetch = (path, init) => real(address + path, init)
      const task = startTask("task-1"), other = startTask("task-2"), saved = []
      const saveEffectAndCursor = async (frame, cursor) => { saved.push(cursor.afterSequence) }
      setTimeout(() => { task.append({ rows: "x".repeat(100_000) }); task.end("done") }, 50)`,
    `assert.equal(task.size, 8)
     assert.deepEqual(saved, [7, 8])
     const second = session.open({ stream: "task-2", afterSequence: 0 })
     other.append(1)
     await second.next()
     second.cancel() // the server ends the log
     while (!other.ended) await delay(5)
     assert.equal(other.ended, "cancelled")
     assert.equal((await real(address + "/streams?link=1", { method: "POST", body: "no JSON" })).status, 400)
     session.close()
     while (senders.size > 0) await delay(5)
     server.close()`],
    [`
      const cursor = { stream: "s", afterSequence: 1, epoch: "old" }, shown = [], apply = frame => { shown.push(frame.data) }
      const render = state => { shown.push(state) }, log = logOf("s", "new", 1, 2)
      const loadSnapshot = async stream => ({ state: "snapshot of " + stream, cursor: { stream, afterSequence: 1, epoch: "new" } })
      const session = lib.createStreamSession({ parse: v => v, retry: lib.createRetry(), connect(requests, signal) {
        const sender = lib.createFairSender({ resolve: () => log, signal })
        for (const request of requests) sender.request(request)
        return { source: sender, send: request => sender.request(request) }
      } })`,
    `assert.deepEqual(shown, ["snapshot of s"])
     session.close()`],
    [`
      const log = logOf("task-1", "r", 1, 2, 3), lines = log.replayAfter(0).encoded, sent = [], shown = []
      const socket = { send: text => { sent.push(JSON.parse(text)) } }, newSocket = socket
      const showError = (stream, error) => assert.fail(error), apply = (stream, frame) => { shown.push(frame.data) }
      Object.defineProperty(globalThis, "bytes", { get: () => lines.shift() })`,
    `assert.deepEqual(shown, [1, 2])
     assert.deepEqual(sent.filter(r => r.type === "open").map(r => [r.afterSequence, r.priority]), [[0, "interactive"], [2, "interactive"]])`],
  ],
  "docs/SERVER.md": [
    ["", `
      assert.equal(startTask("a").epoch.length, 36)
      await new Promise(ready => server.listen(0, "127.0.0.1", ready)) // the session client above uses it too
      const post = (path, body) => fetch("http://127.0.0.1:" + server.address().port + path + "?link=1", { method: "POST", body: JSON.stringify(body) })
      const { body } = await post("/streams", [{ type: "open", stream: "a", afterSequence: 0 }]), pages = body.getReader()
      assert.equal(Buffer.from((await pages.read()).value).toString(), "\\n")
      logs.delete("a") // an old task leaves the map, and then its user presses "stop"
      assert.equal((await post("/requests", { type: "cancel", stream: "a" })).status, 204)
      assert.equal((await post("/requests", { type: "cancel", stream: "a" })).status, 204)
      await pages.cancel()
      server.close()`],
    [`
      const { parseStreamRequest } = lib, { EventEmitter } = await import("node:events")
      const sender = lib.createFairSender({ resolve: () => logOf("s", "r", 1, 2), closeWhenDone: true }), got = [], closed = []
      const ws = Object.assign(new EventEmitter(), { OPEN: 1, readyState: 1, send(page, done) { got.push(Buffer.from(page).toString()); setTimeout(done, 1) }, close: code => closed.push(code) })
      setTimeout(() => ws.emit("message", '{"type":"open","stream":"s","afterSequence":0}'), 1)`,
    `assert.match(got.join(""), /"end":"completed","data":2/)
     assert.equal(ws.listenerCount("close"), 1)
     ws.emit("message", "no JSON")
     assert.deepEqual(closed, [1008])`],
    [`
      const { createReplayBuffer } = lib, before = createReplayBuffer({ stream: "import-1", epoch: "run-1" })
      for (let i = 0; i < 4; i++) before.append({ rows: 1 })
      const lines = [before.page(0).bytes], store = { // the state covers two events, the lines have four
        load: async () => ({ state: { rows: 2 }, cursor: { stream: "import-1", afterSequence: 2, epoch: "run-1" } }), save: async () => {},
        readLines: async () => Buffer.concat(lines), appendLines: async (_, added) => { lines.push(added) }, forgetLines: async () => {},
      }`,
    `assert.deepEqual(snapshot, { state: { rows: 7 }, cursor: { stream: "import-1", afterSequence: 5, epoch: "run-1" } })
     assert.equal(task.stats().replayedFrames, 2)
     sender.request({ type: "open", stream: "import-1", afterSequence: 4 })
     assert.match(Buffer.from(sender.take()).toString(), /"sequence":5,.*"data":{"rows":3}/)
     assert.equal(lines.length, 2)`],
    [`
      const { createReplayBuffer } = lib, before = createReplayBuffer({ stream: "task-1", epoch: "run-1" })
      before.append(1)
      before.append(2)
      const saved = { epoch: "run-1", lines: Buffer.concat([before.page(0).bytes, Buffer.from('{"stream"')]) }, disk = [before.page(0).bytes]
      let finishWrite
      const saveLines = lines => new Promise((resolve, reject) => { finishWrite = error => { if (error) return reject(error); disk.push(lines); resolve() } })`,
    `assert.deepEqual([frames, droppedBytes, log.latestCursor().epoch], [2, 9, "run-1"])
     const big = { text: "\\u{1f30d}".repeat(9000) }, stored = append(big)
     await delay(1)
     assert.deepEqual([log.size, staged.size], [2, 0]) // no client can have it yet
     finishWrite()
     await stored
     assert.deepEqual(log.replayOrThrow(2).frames.map(frame => frame.data).join("").length, JSON.stringify(big).length)
     assert.deepEqual(Buffer.from(log.page(0).bytes), Buffer.concat(disk)) // both logs make the same bytes
     const [failed, later] = [assert.rejects(append(4), /disk full/), assert.rejects(append("last", "completed"), /disk full/)]
     await delay(1)
     finishWrite(new Error("disk full"))
     await Promise.all([failed, later])
     assert.deepEqual(Buffer.from(log.page(0).bytes), Buffer.concat(disk)) // nobody got what is not stored`],
    [`const log = logOf("task-1", "r", 1, 2, 3), state = {}, cursor = { stream: "task-1", afterSequence: 2 }, saveSnapshot = async () => {}`,
      `assert.deepEqual([log.size, log.page(1).reason, log.page(2).frames], [1, "evicted", 1])`],
    [`const { createReplayBuffer, createFairSender } = lib, sessionEpoch = "session-1"`,
      `for (let i = 1; i <= 512; i++) act(i)
       assert.throws(() => act(513), /full/)
       connected(500)
       assert.equal(Buffer.from(uplink.take()).toString().trim().split("\\n").length, 12)
       stored(511)
       assert.equal(outbox.size, 1)`],
  ],
  "docs/TRANSPORTS.md": [
    [`const log = logOf("chat-1", "r", 1, 2); serveLog(() => log)`, ""],
    [`globalThis.fetch = async () => Response.json({ error: { message: "Sign in again" } }, { status: 401 }); const shown = [], showError = text => { shown.push(text) }`, `assert.deepEqual(shown, ["Sign in again"])`],
  ],
  "docs/EVENTS.md": [[`
      const cursor = { stream: "s", afterSequence: 0 }, connect = connectTo(logOf("s", "r", { type: "text.delta", id: "1", text: "a" }, { type: "own" }))`, ""]],
  "docs/TROUBLESHOOTING.md": [[`
      const { readResumableFrames, longRunning } = lib, connect = () => { throw new lib.ChatProtocolError("no", "REQUEST_REJECTED") }, cursor = { stream: "s", afterSequence: 0 }, parse = v => v
      const events = []
      console.debug = event => events.push(event)`,
    `await assert.rejects(stream.next(), { code: "REQUEST_REJECTED" })
     assert.deepEqual(events, [{ type: "protocol_error", code: "REQUEST_REJECTED" }])`]],
  "docs/MIGRATION.md": [
    ["const { createReplayBuffer } = lib", `assert.equal(Buffer.from(bytes).toString().trim().split("\\n").length, 2); assert.equal(log.ended, "completed")`],
    [`
      const { readResumableFrames, longRunning } = lib, parse = v => v, saved = { stream: "s", afterSequence: 1 }, states = []
      const connect = connectTo(logOf("s", "r", 1, 2)), replaceState = state => states.push(state), fetchSnapshot = async () => assert.fail("no snapshot needed")`,
    `for await (const { frame, ack } of stream) { assert.equal(frame.data, 2); ack() }
     assert.equal(stream.ended(), "completed")`],
    [`
      const parse = v => v, cursor = { stream: "counter-1", afterSequence: 0 }
      const connect = connectTo(logOf("counter-1", "r1", { id: "c1", delta: 1 }, { id: "c2", delta: 2 }))
      const legacy = [], receipts = new Map(), lookups = []
      let attempts = 0
      const keyOf = pending => \`\${pending.stream}:\${pending.epoch}:\${pending.sequence}\`
      const recordLegacy = data => legacy.push(data.delta)
      const sendToCounter = async (pending, data) => {
        attempts++
        receipts.set(keyOf(pending), data.delta)
        return attempts === 1 ? "unknown" : "accepted"
      }
      const lookupCounterReceipt = async pending => {
        const key = keyOf(pending)
        lookups.push(key)
        return receipts.has(key) ? "applied" : "not_applied"
      }`,
    `assert.deepEqual(legacy, [1, 2])
     assert.deepEqual(lookups, ["counter-1:r1:1"])
     assert.deepEqual([...receipts.values()], [1, 2])
     assert.deepEqual(result, { status: "finished", committed: { stream: "counter-1", afterSequence: 2, epoch: "r1" }, end: "completed" })
     const retryReceipts = new Map()
     let threwOnce = false
     const retryOpen = start => readResumableFrames(connect, { cursor: start, parse, shouldReconnect: error => error instanceof StreamInterruptedError })
     const retryOptions = {
       eventId: frame => frame.data.id,
       async apply(frame, pending) {
         if (!threwOnce) { threwOnce = true; throw new Error("timeout before send") }
         retryReceipts.set(keyOf(pending), frame.data.delta)
         return "accepted"
       },
     }
     let retryResult = await consumeTwoPhase(retryOpen(cursor), retryOptions)
     assert.equal(retryResult.status, "unknown")
     const retryOutcome = retryReceipts.has(keyOf(retryResult.pending)) ? "applied" : "not_applied"
     assert.equal(retryOutcome, "not_applied")
     retryResult = await consumeTwoPhase(retryOpen(settlePending(retryResult.pending, retryOutcome)), retryOptions)
     assert.equal(retryResult.status, "finished")
     assert.equal([...retryReceipts.values()].reduce((a, b) => a + b, 0), 3)
     const unresolved = await consumeTwoPhase(retryOpen(cursor), { apply: async () => "unknown" })
     assert.equal(unresolved.status, "unknown")
     assert.equal(unresolved.pending.sequence, 1)`],
  ],
  "site/setup.md": [
    [`const log = logOf("s", "r", 1, 2); serveLog(() => log)`,
      `assert.deepEqual((await follow("s", { load: async () => undefined, save: async () => {} })).state, [1, 2])`],
    [`import { createServer } from "node:http"`,
      `const server = createServer(serve)
       await new Promise(ready => server.listen(0, "127.0.0.1", ready))
       const get = query => fetch("http://127.0.0.1:" + server.address().port + "/stream?" + query)
       startTask("s").end("only")
       assert.match(await (await get("stream=s&after=0")).text(), /"end":"completed","data":"only"/)
       assert.match(await (await get("stream=other&after=0")).text(), /"notice":"refused"/)
       assert.equal((await get("stream=s&after=x")).status, 400)
       server.close()`],
  ],
}

test("docs: the quick start of the README prints what the README says", { timeout: 60_000 }, async () => {
  assert.equal(await run(blocks("README.md", "js")[0]), blocks("README.md", "text")[0])
})

test("docs: every JavaScript sample runs", { timeout: 300_000 }, async () => {
  for (const file of pages) assert.equal(blocks(file, "js").length, SAMPLES[file]?.length ?? 0, `${file}: a sample has no entry here`)
  const work = Object.entries(SAMPLES).flatMap(([file, around]) => blocks(file, "js").map((code, i) => ({ name: `${file}, sample ${i + 1}`, code, around: around[i] })))
  const failed = []
  await Promise.all(Array.from({ length: 4 }, async () => {
    for (let job; (job = work.shift());) {
      if (job.around === null) continue
      const [before, after] = job.around
      await run(`${SETUP}\n${before}\n${job.code}\n${after}`).catch(error => failed.push(`${job.name}: ${error.message}`))
    }
  }))
  assert.deepEqual(failed, [])
})

test("docs: every public name and every error code is described", () => {
  const api = read("docs/API.md"), limits = read("docs/LIMITS.md")
  const declared = new Set(Object.keys(lib))
  const publicTypes = { wire: ["Cursor", "Frame", "StreamEnd"], protocol: ["Priority", "Retry", "StreamNotice", "StreamRequest"] }
  for (const file of readdirSync(join(root, "src"))) {
    const name = file.slice(0, -3)
    if (["scanner", "lane", "parts", "http-error", "index"].includes(name)) continue
    if (publicTypes[name]) for (const type of publicTypes[name]) declared.add(type)
    else for (const [, type] of read(`src/${file}`).matchAll(/^export type (\w+)/gm)) declared.add(type)
  }
  assert.ok(declared.size > 80, `${declared.size} names`)
  assert.deepEqual([...declared].filter(name => !new RegExp(`\\b${name}\\b`).test(api)), [])
  const codes = [read("src/decoder.ts").match(/ChatErrorCode =([\s\S]*?)\n\n/)[1], read("src/sequence.ts").match(/StreamInterruptedCode =(.*)/)[1]]
    .flatMap(text => [...text.matchAll(/"([A-Z0-9_]+)"/g)].map(match => match[1]))
  assert.ok(codes.length > 30, `${codes.length} codes`)
  assert.deepEqual(codes.filter(code => !limits.includes(`\`${code}\``)), [])
})

test("docs: the message of INVALID_OPTIONS names the option, as LIMITS.md says", async () => {
  const cursor = { stream: "s", afterSequence: 0 }, parse = v => v, connect = async () => assert.fail("connected"), hook = () => {}
  const retry = { next: hook, progress: hook }, store = { load: async () => undefined, save: async () => {} }, onStreamError = hook
  /** Each entry: good options, a call that uses them, and one wrong value for each option. */
  const calls = {
    readFrames: [{ cursor, parse }, o => lib.readFrames((async function* () { yield new Uint8Array(1) })(), o).next(), {
      parse: undefined, maxBytes: 0, maxPendingBytes: 0, maxQueuedFrames: 0, maxQueuedBytes: 1.5, highWaterMarkFrames: 0, highWaterMarkBytes: -1,
      backpressure: "drop", completion: "done", idleTimeoutMs: 0, closeTimeoutMs: -1, replay: { check: hook }, onReplayMismatch: null,
    }],
    readResumableFrames: [{ cursor, parse }, o => lib.readResumableFrames(connect, o).next(), {
      parse: 1, maxReconnects: -1, backoffMs: NaN, retry: {}, connectTimeoutMs: "1", onResync: 1,
    }],
    createRetry: [{}, lib.createRetry, { firstDelayMs: -1, baseDelayMs: NaN, maxDelayMs: Infinity, giveUpAfterMs: "1", now: 1, random: 1, wait: 1 }],
    consumeDurable: [{ stream: "s", connect, parse, store, initial: hook, apply: hook }, lib.consumeDurable, {
      store: {}, initial: 0, apply: undefined, saveEveryFrames: 0, saveEveryMs: -1,
    }],
    consumeTwoPhase: [{ source: (async function* () {})(), cursor, apply: hook }, ({ source, ...o }) => lib.consumeTwoPhase(source, o), {
      source: {}, cursor: undefined, apply: undefined, validate: null, eventId: null, onCommit: null,
    }],
    settlePending: [{}, o => lib.settlePending({ cursor, committed: cursor }, o.outcome), { outcome: "maybe" }],
    consumeDisplayed: [{ source: [], cursor, display: hook, save: hook }, ({ source, ...o }) => lib.consumeDisplayed(source, o), {
      source: {}, cursor: undefined, display: null, save: undefined, retry, signal: {},
    }],
    createReplayCheck: [{ eventId: hook }, lib.createReplayCheck, { eventId: null, maxEntries: 0 }],
    createStreamSession: [{ connect, parse, retry }, lib.createStreamSession, {
      connect: undefined, retry: {}, parse: undefined, idleTimeoutMs: 0, connectTimeoutMs: NaN, closeTimeoutMs: "1", maxStreams: 0,
      maxQueuedFramesPerStream: 0, maxQueuedBytes: 0, maxBytes: 0,
    }],
    createStreamMultiplexer: [{ parse, isolate: true, onStreamError }, lib.createStreamMultiplexer, {
      parse: undefined, onStreamError: undefined, onRequest: 1, maxStreams: 0, maxCancelledStreams: 0, maxQueuedFramesPerStream: 0,
      maxQueuedBytesPerStream: 0, maxQueuedBytes: 0, maxBytes: 0, maxPendingBytes: 0,
    }],
    createReplayBuffer: [{ stream: "s" }, lib.createReplayBuffer, {
      stream: "", epoch: "a b", after: -1, maxFrames: 0, maxBytes: 0, maxFrameBytes: 100, maxValueBytes: 0,
    }],
    openDurableLog: [{ stream: "s", store: { ...store, readLines: async () => new Uint8Array(0), appendLines: hook, forgetLines: hook }, initial: hook, apply: hook }, lib.openDurableLog, {
      stream: "", store, initial: 0, apply: undefined, epoch: "a b", maxFrames: 0, snapshotEveryFrames: 0, snapshotEveryBytes: 0.5, maxPendingBytes: 0,
    }],
    createFairSender: [{ resolve: hook }, lib.createFairSender, { resolve: undefined, onCancel: 1, maxStreams: 0, pageBytes: 0, heartbeatMs: -1, closeWhenDone: 1 }],
    fetchFrames: [{ request: hook }, lib.fetchFrames, { request: undefined, fetch: 1, maxBytes: 0, errorDetails: 1 }],
    fromMessages: [{}, o => lib.fromMessages(new EventTarget(), o), { maxBufferedBytes: 0 }],
    fromSse: [{}, o => lib.fromSse([], o), { maxBytes: 0 }],
  }
  const wrong = []
  for (const [name, [good, call, bad]] of Object.entries(calls)) for (const [option, value] of Object.entries(bad)) {
    const error = await (async () => call({ ...good, [option]: value }))().then(() => undefined, reason => reason)
    if (error?.code !== "INVALID_OPTIONS" || !error.message.includes(option)) wrong.push(`${name}, ${option}: ${error?.code} ${error?.message}`)
  }
  assert.deepEqual(wrong, [])
})

test("docs: links, headings, commands and files exist", () => {
  const anchors = file => new Set([...read(file).replace(/^```[\s\S]*?^```$/gm, "").matchAll(/^#+ (.+)$/gm)]
    .map(([, title]) => title.toLowerCase().replace(/[^\w\- ]/g, "").replaceAll(" ", "-")))
  const { scripts } = JSON.parse(read("package.json"))
  const wrong = []
  for (const file of pages) {
    const text = read(file)
    for (const [, link] of text.matchAll(/\]\(([^)\s]+)\)/g)) {
      if (/^https?:/.test(link)) continue
      const [path, anchor] = link.split("#")
      const target = path ? normalize(join(dirname(file), path)) : file
      if (!existsSync(join(root, target)) || (anchor && !anchors(target).has(anchor))) wrong.push(`${file}: ${link}`)
    }
    for (const [, name] of text.matchAll(/npm run ([\w:-]+)/g)) if (!scripts[name]) wrong.push(`${file}: npm run ${name}`)
    for (const [, path] of text.matchAll(/node (?:--[\w-]+ )*([\w/.-]+\.mjs)/g)) if (path !== "quickstart.mjs" && !existsSync(join(root, path))) wrong.push(`${file}: node ${path}`)
  }
  assert.deepEqual(wrong, [])
})

test("docs: the counts in site/entity.json are those of the package", () => {
  // The number of tests is what `npm test` prints; it is written by hand.
  const { counts, softwareVersion, installCommand } = JSON.parse(read("site/entity.json")), manifest = JSON.parse(read("package.json"))
  assert.ok(read("README.md").includes(`\n${installCommand}\n`), "README.md and site/entity.json install the same commit")
  const [pack] = JSON.parse(execFileSync("npm", ["pack", "--dry-run", "--ignore-scripts", "--json"], { cwd: root, encoding: "utf8" }))
  assert.deepEqual(
    { version: softwareVersion, entryPoints: counts.entryPoints, runtimeExports: counts.runtimeExports, packedFiles: counts.packedFiles },
    { version: manifest.version, entryPoints: Object.keys(manifest.exports).length, runtimeExports: Object.keys(lib).length, packedFiles: pack.entryCount },
  )
  assert.ok(Math.abs(pack.size / 1000 - counts.packedSizeKb) < counts.packedSizeKb * 0.03, `the archive has ${pack.size} bytes`)
})

test("each entry exports the types that its own signatures use", () => {
  // Classes are not in the list: they come from the entry that has them.
  for (const [entry, { types }] of Object.entries(JSON.parse(read("package.json")).exports).filter(([, target]) => target.types)) {
    const text = read(types)
    const used = [...text.matchAll(/^import (type )?\{([^}]+)\} from/gm)].flatMap(([, all, names]) =>
      names.split(",").map(name => name.trim()).filter(name => all || name.startsWith("type ")).map(name => name.replace(/^type /, "")))
    const own = [...text.matchAll(/^export (?:declare )?(?:type|interface|class|function|const) (\w+)/gm)].map(match => match[1])
    const passed = [...text.matchAll(/^export (?:type )?\{([^}]+)\}/gm)].flatMap(match => match[1].split(",").map(name => name.trim().replace(/^type /, "")))
    assert.deepEqual(used.filter(name => typeof lib[name] !== "function" && ![...own, ...passed].includes(name)), [], `${entry} does not export these types`)
  }
})

test("valid payload corruption", () => {
  assert.match(read("docs/SERVER.md").split("\n").find(line => line.includes("SIGKILL")), /no checksum/i)
})

test("restoring displayed rows", () => {
  const guide = read("docs/RECOVERY.md").split("## Show, then save")[1].split("```js")[0]
  assert.match(guide, /restore.*rows.*cursor/i)
})

test("delivery guarantees in examples", () => {
  assert.doesNotMatch(read("README.md").split("## Concepts")[0].slice(0, 1500), /without a missing or repeated event/)
  assert.match(read("site/index.html"), /at least once[^<]*crash/i)
})

test("snapshot line limit exception", () => {
  for (const file of ["docs/API.md", "docs/SERVER.md", "CHANGELOG.md"]) {
    const line = read(file).split("\n").find(line => line.includes("snapshotEveryFrames"))
    assert.ok(/one event.*parts/i.test(line), file)
  }
})

test("restore cannot detect valid payload changes", () => {
  for (const data of [9, 0, -1, 2.5, null, false, true, "two", [2], { value: 2 }]) {
    const log = lib.createReplayBuffer({ stream: "s" })
    const bytes = lib.encodeBatch([1, data, 3].map((value, i) => ({ stream: "s", sequence: i + 1, data: value })))
    const { frames, droppedBytes } = log.restore(bytes)
    assert.deepEqual([frames, droppedBytes], [3, 0])
    assert.deepEqual(log.page(0).bytes, bytes)
  }
  const restore = read("docs/SERVER.md").split("\n").find(line => line.startsWith("`restore()` checks"))
  assert.match(restore, /no checksum/i)
  assert.doesNotMatch(restore, /any other damage throws/i)
})

test("HTTP precedence distinguishes labels from messages", () => {
  const table = read("docs/TRANSPORTS.md").split("#### Precedence")[1].split("\n\nIn JSON")[0]
  assert.match(table, /labels.*`code`.*`type`.*comparisons.*event prefixes/i)
  assert.doesNotMatch(table, /inside each JSON field/i)
})
