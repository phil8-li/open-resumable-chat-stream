import assert from "node:assert/strict"
import { execFile, spawn } from "node:child_process"
import { writeSync } from "node:fs"
import * as realFiles from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test from "node:test"
import { fileURLToPath } from "node:url"
import {
  ChatProtocolError, consumeDurable, createFairSender, createReplayBuffer, createRetry, fromReadableStream, openDurableLog,
} from "./dist/index.js"
import { createFileLogStore } from "./examples/file-durable-recovery.mjs"

const code = expected => error => error instanceof ChatProtocolError && error.code === expected
const turns = async (n = 20) => { for (let i = 0; i < n; i++) await new Promise(resolve => setImmediate(resolve)) }
const never = new Promise(() => {})
/** A seeded generator, so a failure can be repeated. */
function seeded(seed) {
  return () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed / 2 ** 32
  }
}
const folder = async t => {
  const dir = await realFiles.mkdtemp(join(tmpdir(), "orcs-recovery-"))
  t.after(() => realFiles.rm(dir, { recursive: true, force: true }))
  return dir
}

// --- The accumulator of these tests: a count, and a hash that depends on the order ---

const valueOf = n => Math.imul(n, 2654435761) >>> 0
const start = { count: 0, hash: 7 }
const next = ({ count, hash }, value) => ({ count: count + 1, hash: (Math.imul(hash, 31) + value) | 0 })
const counting = { stream: "s", initial: () => start, apply: (state, { data }) => next(state, data) }

/** Values for the crash tests. Each seventh one is large, so that the log cuts it into parts. */
const mixedValue = n => ({ id: n, text: n % 7 === 0 ? `\u{1f30d}${"wind ".repeat(500)}` : `reading ${n}` })
const mixed = {
  stream: "s", maxFrames: 16, maxFrameBytes: 1024, snapshotEveryFrames: 8, initial: () => ({ ids: [], bytes: 0 }),
  apply: ({ ids, bytes }, { data }) => ({ ids: [...ids, data.id], bytes: bytes + data.text.length }),
}
const mixedAfter = count => {
  let state = mixed.initial()
  for (let n = 1; n <= count; n++) state = mixed.apply(state, { data: mixedValue(n) })
  return state
}

// --- A process that kills itself ---

/** Continues the run in `dir`, says what it found and what was confirmed, and dies at `step`. */
async function crashChild({ dir, step, occurrence, total }) {
  const say = message => {
    let bytes = Buffer.from(`${JSON.stringify(message)}\n`)
    while (bytes.length) {
      try {
        bytes = bytes.subarray(writeSync(1, bytes))
      } catch (error) {
        // The pipe is full until the parent reads.
        if (error.code !== "EAGAIN") throw error
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5)
      }
    }
  }
  let seen = 0
  const at = name => {
    if (name !== step || ++seen < occurrence) return
    process.kill(process.pid, "SIGKILL")
    return never
  }
  /** Writes one half, then dies: a cut line, or a cut state. */
  const fs = {
    ...realFiles,
    async open(path, flags) {
      const file = await realFiles.open(path, flags)
      const half = (name, write) => async content => {
        const bytes = Buffer.from(content)
        if (bytes.length > 1 && name === step && seen + 1 >= occurrence) await write(bytes.subarray(0, bytes.length >> 1))
        if (bytes.length > 1) await at(name)
        await write(bytes)
      }
      return {
        appendFile: half("lines-cut", bytes => file.appendFile(bytes)), writeFile: half("snapshot-cut", bytes => file.writeFile(bytes)),
        sync: () => file.sync(), truncate: size => file.truncate(size), close: () => file.close(),
      }
    },
  }
  const task = await openDurableLog({ ...mixed, store: createFileLogStore(dir, { onStep: at, fs }) })
  const { state, cursor } = task.checkpoint()
  let n = state.ids.length
  assert.deepEqual(state, mixedAfter(n))
  say({ opened: n, sequence: cursor.afterSequence, epoch: cursor.epoch, size: task.log.size, ...task.stats() })
  let random = seeded(n + 1)
  while (n < total) {
    // One event, or some together. The next group does not wait for the save that runs beside it.
    const group = Array.from({ length: Math.min(total - n, 1 + Math.floor(random() * 4)) }, () => {
      const id = ++n
      return task.append(mixedValue(id)).then(() => say({ confirmed: id }))
    })
    await Promise.all(group)
  }
  await task.close()
  say({ closed: n, size: task.log.size })
  process.exit(0)
}

// The crash tests start this file again as a process that kills itself.
if (process.env.AUTO_RECOVERY_CRASH) await crashChild(JSON.parse(process.env.AUTO_RECOVERY_CRASH))

// --- A process and a disk that die in memory ---

/**
 * The functions of node:fs/promises, for a process that can die at each call. A dead process gets no answer, and
 * nothing that it does has an effect. `kill(n)` lets n more calls through.
 */
function mortal(fs) {
  let left = Infinity, running = 0, report
  const open = new Set(), died = new Promise(resolve => { report = resolve })
  const guard = action => async (...args) => {
    if (left <= 0) { report(); return never }
    left--
    running++
    try {
      return await action(...args)
    } finally {
      running--
      if (left <= 0) { report(); await never }
    }
  }
  const files = Object.fromEntries(["readFile", "readdir", "rename", "rm"].map(name => [name, guard(fs[name])]))
  files.open = guard(async (...args) => {
    const file = await fs.open(...args)
    open.add(file)
    const close = () => { open.delete(file); return file.close() }
    return { ...Object.fromEntries(["appendFile", "writeFile", "sync", "truncate"].map(name => [name, guard((...args) => file[name](...args))])), close: guard(close) }
  })
  return {
    files, died, kill(calls) { left = calls },
    /** Real files: a call that already runs in the thread pool ends before the next process starts. */
    async bury() {
      left = 0
      while (running > 0) await turns(1)
      for (const file of open) await file.close()
    },
  }
}

/**
 * A disk in memory. A power cut keeps what was synced, and of the rest a random beginning: bytes at the end of a
 * file, and changes of names in their order.
 */
function memoryDisk(random, { ignoreSync = false } = {}) {
  let names = new Map(), stored = new Map(), changes = []
  const change = action => { action(names); changes.push(action) }
  const missing = path => Object.assign(new Error(`no file ${path}`), { code: "ENOENT" })
  const write = (file, content) => {
    const bytes = typeof content === "string" ? Buffer.from(content) : content
    if (file.size + bytes.length > file.bytes.length) {
      const larger = Buffer.alloc(Math.max(256, 2 * (file.size + bytes.length)))
      file.bytes.copy(larger, 0, 0, file.size)
      file.bytes = larger
    }
    file.bytes.set(bytes, file.size)
    file.size += bytes.length
  }
  const cut = (file, size) => {
    file.before ??= Buffer.from(file.bytes.subarray(0, file.synced))
    file.size = size
  }
  return {
    async open(path, flags) {
      if (flags === "r") return { sync: async () => { if (!ignoreSync) { stored = new Map(names); changes = [] } }, close: async () => {} }
      let file = names.get(path)
      if (file === undefined) {
        if (flags === "r+") throw missing(path)
        file = { bytes: Buffer.alloc(0), size: 0, synced: 0 }
        change(map => map.set(path, file))
      } else if (flags === "w") cut(file, 0)
      return {
        appendFile: async content => write(file, content), writeFile: async content => write(file, content),
        truncate: async size => cut(file, size), close: async () => {},
        sync: async () => { if (!ignoreSync) { file.synced = file.size; file.before = undefined } },
      }
    },
    async readFile(path, encoding) {
      const file = names.get(path)
      if (file === undefined) throw missing(path)
      const bytes = Buffer.from(file.bytes.subarray(0, file.size))
      return encoding === undefined ? bytes : bytes.toString(encoding)
    },
    readdir: async dir => [...names.keys()].filter(path => path.startsWith(`${dir}/`)).map(path => path.slice(dir.length + 1)),
    async rename(from, to) {
      if (!names.has(from)) throw missing(from)
      change(map => { map.set(to, map.get(from)); map.delete(from) })
    },
    async rm(path) { change(map => map.delete(path)) },
    powerCut() {
      names = new Map(stored)
      for (const action of changes.slice(0, Math.floor(random() * (changes.length + 1)))) action(names)
      for (const file of new Set(names.values())) {
        if (file.before !== undefined && random() < 0.5) Object.assign(file, { bytes: file.before, size: file.before.length })
        else if (file.size > file.synced) file.size = file.synced + Math.floor(random() * (file.size - file.synced + 1))
        Object.assign(file, { synced: file.size, before: undefined })
      }
      stored = new Map(names)
      changes = []
    },
  }
}

/** Appends `events`, and dies `restarts` times on the way. Counts what must not happen. */
async function survive({ files, dir, events, restarts, random, options, groupOf = random => 1 + Math.floor(random() * 64), afterKill }) {
  const oracle = new Int32Array(events + 1)
  oracle[0] = start.hash
  for (let n = 1; n <= events; n++) oracle[n] = next({ count: 0, hash: oracle[n - 1] }, valueOf(n)).hash
  const places = Array.from({ length: restarts }, () => 1 + Math.floor(random() * (events - 1))).sort((a, b) => a - b)
  const seen = {
    events, restarts: 0, stateErrors: 0, lostConfirmedEvents: 0, maxReplayPerRestart: 0, maxLinesReadPerRestart: 0,
    maxMemoryFramesObserved: 0, snapshots: 0, replayedTotal: 0,
  }
  let confirmed = 0, epoch
  while (true) {
    const life = mortal(files)
    const store = createFileLogStore(dir, { fs: life.files })
    const task = await openDurableLog({ ...counting, ...options, store })
    const { state, cursor } = task.checkpoint(), { replayedFrames, restoredFrames } = task.stats()
    if (state.count === 0) epoch = cursor.epoch
    if (state.hash !== oracle[state.count] || cursor.afterSequence !== state.count || epoch !== cursor.epoch) seen.stateErrors++
    seen.lostConfirmedEvents += Math.max(0, confirmed - state.count)
    seen.maxReplayPerRestart = Math.max(seen.maxReplayPerRestart, replayedFrames)
    seen.maxLinesReadPerRestart = Math.max(seen.maxLinesReadPerRestart, restoredFrames)
    seen.replayedTotal += replayedFrames
    const watch = () => { seen.maxMemoryFramesObserved = Math.max(seen.maxMemoryFramesObserved, task.log.size, task.log.stats().peakFrames) }
    watch()
    let n = state.count, dead = false, armed = false
    void life.died.then(() => { dead = true })
    while (!dead && n < events) {
      if (!armed && places.length > 0 && n >= places[0]) {
        // Any call can be the last one: in the middle of an append, of a save, or of the deletion of old lines.
        armed = true
        places.shift()
        life.kill(Math.floor(random() * 14))
      }
      let last
      for (let left = Math.min(events - n, groupOf(random)); left > 0; left--) {
        last = task.append(valueOf(++n))
        last.then(({ afterSequence }) => { confirmed = Math.max(confirmed, afterSequence) }, () => { seen.stateErrors++ })
      }
      await Promise.race([last, life.died])
      watch()
    }
    if (!armed && places.length > 0) {
      // The events were faster than the plan. The rest of the kills comes while the log closes, or right after.
      armed = true
      places.shift()
      life.kill(Math.floor(random() * 14))
      await Promise.race([task.close(), life.died])
    }
    if (armed) {
      await Promise.race([life.died, ...(dead ? [] : [turns(2)])])
      await life.bury()
      await afterKill?.()
      seen.restarts++
      seen.snapshots += task.stats().snapshots
      continue
    }
    await task.close()
    seen.snapshots += task.stats().snapshots
    seen.finalCount = task.checkpoint().state.count
    if (task.checkpoint().state.hash !== oracle[events]) seen.stateErrors++
    const again = await openDurableLog({ ...counting, ...options, store: createFileLogStore(dir, { fs: files }) })
    if (again.checkpoint().state.hash !== oracle[events]) seen.stateErrors++
    assert.equal(again.stats().replayedFrames, 0, "close() saved the state")
    await again.close()
    return seen
  }
}

/** A store in memory that checks how it is called, and can be slow or fail. */
function lineStore(first) {
  const store = {
    saved: first, lines: [], forgotten: [], beforeSave: async () => {}, beforeAppend: async () => {},
    load: async () => store.saved,
    readLines: async () => Buffer.concat(store.lines.map(({ lines }) => lines)),
    async save(_, checkpoint) {
      const copy = structuredClone(checkpoint)
      await alone("save", store.beforeSave)
      store.saved = copy
    },
    async appendLines(_, lines, through) {
      const copy = lines.slice()
      await alone("lines", store.beforeAppend)
      store.lines.push({ lines: copy, through })
    },
    async forgetLines(_, through) {
      await alone("lines", async () => {})
      store.forgotten.push(through)
      store.lines = store.lines.filter(line => line.through > through)
    },
  }
  const busy = new Set()
  async function alone(name, wait) {
    assert.ok(!busy.has(name), `two calls at once: ${name}`)
    busy.add(name)
    await wait().finally(() => busy.delete(name))
  }
  return store
}

// --- The simple use ---

test("openDurableLog: a state function and a folder are enough to continue after each restart", async t => {
  const dir = await folder(t)
  const open = () => openDurableLog({
    stream: "import-1", store: createFileLogStore(dir), snapshotEveryFrames: 20, maxFrames: 10,
    initial: () => ({ rows: 0 }), apply: (state, { data }) => ({ rows: state.rows + data.rows }),
  })
  let epoch, rows = 0
  for (let life = 0; life < 5; life++) {
    const task = await open() // nothing else happens here: no snapshot, no replay, no refill of the log
    const { state, cursor } = task.checkpoint(), stats = task.stats()
    assert.deepEqual(state, { rows })
    assert.equal(cursor.afterSequence, life * 65)
    assert.equal(cursor.epoch, epoch ??= cursor.epoch)
    assert.ok(stats.replayedFrames <= 20, `${stats.replayedFrames} lines applied`)
    if (life > 0) assert.equal(task.log.size, 10, "the clients that are a little behind find their events")
    for (let i = 1; i <= 65; i++) {
      rows += i
      await task.append({ rows: i })
    }
    assert.ok(task.stats().snapshots >= 3)
    assert.ok(task.log.size <= 10)
    // The process ends here without close().
    while (task.stats().pendingBytes > 0) await turns(1)
    await turns()
  }
  const last = await open()
  assert.deepEqual(last.checkpoint().state, { rows: 5 * 65 * 66 / 2 })
  await last.close()
  const again = await open()
  assert.equal(again.stats().replayedFrames, 0)
  await again.close()
  assert.ok((await realFiles.readdir(dir)).length <= 5, "old lines and temporary files are gone")
})

// --- Scale ---

test("openDurableLog: 1,000,000 events and 1,000 restarts keep the state, with 1,024 lines in memory", { timeout: 600_000 }, async t => {
  const random = seeded(41), disk = memoryDisk(random), began = performance.now()
  let powerCuts = 0
  const seen = await survive({
    files: disk, dir: "/log", events: 1_000_000, restarts: 1000, random,
    afterKill() { if (random() < 0.5) { disk.powerCut(); powerCuts++ } },
  })
  t.diagnostic(JSON.stringify({ suite: "scale", ...seen, powerCuts, ms: Math.round(performance.now() - began) }))
  assert.deepEqual([seen.restarts, seen.finalCount, seen.stateErrors, seen.lostConfirmedEvents], [1000, 1_000_000, 0, 0])
  assert.ok(seen.maxMemoryFramesObserved <= 1024, `${seen.maxMemoryFramesObserved} lines in memory`)
  assert.ok(seen.maxReplayPerRestart <= 4096, `${seen.maxReplayPerRestart} lines applied by one start`)
  assert.ok(seen.maxReplayPerRestart > 1000, "the test must reach a long tail")
  assert.ok(seen.maxLinesReadPerRestart <= 10_000, `${seen.maxLinesReadPerRestart} lines read by one start`)
  assert.ok(powerCuts > 300)
})

test("openDurableLog: the same with real files", { timeout: 900_000 }, async t => {
  const events = Number(process.env.DURABLE_EVENTS ?? 100_000), restarts = Number(process.env.DURABLE_RESTARTS ?? 100)
  const began = performance.now()
  const seen = await survive({ files: realFiles, dir: await folder(t), events, restarts, random: seeded(43), groupOf: random => 1 + Math.floor(random() * 256) })
  t.diagnostic(JSON.stringify({ suite: "scale-files", ...seen, ms: Math.round(performance.now() - began) }))
  assert.deepEqual([seen.restarts, seen.finalCount, seen.stateErrors, seen.lostConfirmedEvents], [restarts, events, 0, 0])
  assert.ok(seen.maxMemoryFramesObserved <= 1024 && seen.maxReplayPerRestart <= 4096 && seen.maxLinesReadPerRestart <= 10_000, JSON.stringify(seen))
})

// --- Crashes ---

const STEPS = [
  "lines-written", "lines-closed", "lines-synced", "snapshot-written", "snapshot-synced", "snapshot-renamed", "snapshot-saved",
  "segment-removing", "segment-removed", "segments-forgotten",
]

test("openDurableLog: SIGKILL at each step of the files, 12 times each, and at any time", { timeout: 600_000 }, async t => {
  const root = await folder(t), random = seeded(47), env = { ...process.env }, total = 4000
  delete env.NODE_TEST_CONTEXT
  const run = (job, killAfter) => new Promise((resolve, reject) => {
    let output = "", errors = "", opened = false
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url)], { env: { ...env, AUTO_RECOVERY_CRASH: JSON.stringify(job) }, stdio: ["ignore", "pipe", "pipe"] })
    child.stdout.on("data", chunk => {
      output += chunk
      // From outside, so that the signal can also hit the middle of a system call.
      if (killAfter !== undefined && !opened) setTimeout(() => child.kill("SIGKILL"), killAfter)
      opened = true
    })
    child.stderr.on("data", chunk => { errors += chunk })
    child.on("error", reject).on("close", (status, signal) => resolve({ status, signal, errors, said: output.trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) }))
  })
  const kills = {}, seen = { sigkills: 0, stateErrors: 0, lostConfirmedEvents: 0, maxReplayPerRestart: 0, maxLinesInMemory: 0 }
  const steps = ["lines-cut", "snapshot-cut", ...STEPS]
  await Promise.all(Array.from({ length: 4 }, async (_, worker) => {
    for (let round = 0; round < 3; round++) {
      const dir = await realFiles.mkdtemp(join(root, "run-"))
      const jobs = [...steps.map(step => ({ step, occurrence: 1 + Math.floor(random() * 3) })), ...Array.from({ length: 4 }, () => ({ step: "any time" }))]
      jobs.sort(() => random() - 0.5)
      let confirmed = 0, epoch
      const check = ({ said, errors }, name) => {
        const [first] = said
        assert.ok(first?.opened >= 0, `${name}: the restart failed: ${errors}`)
        seen.lostConfirmedEvents += Math.max(0, confirmed - first.opened)
        assert.ok(first.opened >= confirmed, `${name}: ${confirmed} was confirmed, ${first.opened} is there`)
        // A run that stored nothing was never seen by anybody. The next one takes a new name.
        if (first.opened === 0) epoch = first.epoch
        assert.equal(first.epoch, epoch)
        assert.ok(first.replayedFrames <= mixed.snapshotEveryFrames, `${name}: ${first.replayedFrames} lines applied`)
        seen.maxReplayPerRestart = Math.max(seen.maxReplayPerRestart, first.replayedFrames)
        for (const { size = 0 } of said) seen.maxLinesInMemory = Math.max(seen.maxLinesInMemory, size)
        for (const { confirmed: id } of said) if (id !== undefined) confirmed = Math.max(confirmed, id)
      }
      for (const { step, occurrence } of jobs) {
        const ended = await run({ dir, step, occurrence, total }, step === "any time" ? random() * 25 : undefined)
        assert.equal(ended.signal, "SIGKILL", `${step}, worker ${worker}: ${ended.errors}`)
        check(ended, step)
        kills[step] = (kills[step] ?? 0) + 1
        seen.sigkills++
      }
      const found = await run({ dir, total: confirmed + 50 })
      assert.equal(found.status, 0, found.errors)
      check(found, "last start")
      const task = await openDurableLog({ ...mixed, store: createFileLogStore(dir) })
      if (JSON.stringify(task.checkpoint().state) !== JSON.stringify(mixedAfter(confirmed))) seen.stateErrors++
      assert.equal(task.stats().replayedFrames, 0)
      await task.close()
      assert.equal((await realFiles.readdir(dir)).filter(name => name.endsWith(".tmp")).length, 0, "a start removes what a crash left")
    }
  }))
  t.diagnostic(JSON.stringify({ suite: "sigkill", ...seen, snapshotEveryFrames: mixed.snapshotEveryFrames, kills }))
  assert.deepEqual([seen.sigkills, seen.stateErrors, seen.lostConfirmedEvents], [12 * 16, 0, 0])
  for (const step of steps) assert.equal(kills[step], 12, step)
  assert.ok(seen.maxLinesInMemory <= mixed.maxFrames)
})

/** One run after the other on one disk. Each ends at a step or a call, half of them with a power cut. */
async function cutAt(random, { ignoreSync, lives }) {
  const disk = memoryDisk(random, { ignoreSync }), total = 100_000
  let confirmed = 0, most = 0
  for (let life = 0; life < lives; life++) {
    const step = STEPS[life % (STEPS.length + 5)], process = mortal(disk)
    let left = 1 + Math.floor(random() * 3)
    const onStep = name => { if (name === step && --left === 0) { process.kill(0); return never } }
    if (step === undefined) process.kill(Math.floor(random() * 120))
    // `died` needs a last call. A step stops the process between two calls.
    let stop
    const stopped = new Promise(resolve => { stop = resolve })
    const store = createFileLogStore("/log", { fs: process.files, onStep: name => { const wait = onStep(name); if (wait) stop(); return wait } })
    const task = await Promise.race([openDurableLog({ ...mixed, store }), process.died, stopped])
    if (task !== undefined) {
      const { state } = task.checkpoint()
      let n = state.ids.length, dead = false
      void Promise.race([process.died, stopped]).then(() => { dead = true })
      assert.deepEqual(state, mixedAfter(n))
      assert.ok(n >= confirmed, `${confirmed} was confirmed, ${n} is there`)
      most = Math.max(most, task.stats().replayedFrames)
      while (!dead && n < total) {
        const group = Array.from({ length: 1 + Math.floor(random() * 4) }, () => {
          const id = ++n
          return task.append(mixedValue(id)).then(() => { confirmed = Math.max(confirmed, id) })
        })
        await Promise.race([Promise.all(group), process.died, stopped])
      }
    }
    process.kill(0)
    if (random() < 0.5) disk.powerCut()
  }
  return { confirmed, most }
}

test("openDurableLog: a power cut in a model of a disk loses nothing, and the model finds a missing fsync", { timeout: 300_000 }, async t => {
  let confirmed = 0, most = 0
  for (let seed = 1; seed <= 20; seed++) {
    const seen = await cutAt(seeded(seed), { lives: 60 }).catch(error => { throw new Error(`seed ${seed}: ${error.message}`, { cause: error }) })
    confirmed += seen.confirmed
    most = Math.max(most, seen.most)
  }
  t.diagnostic(JSON.stringify({ suite: "power-cut-model", crashes: 1200, confirmed, maxReplayPerRestart: most }))
  assert.ok(most <= mixed.snapshotEveryFrames, `${most} lines applied`)
  let found = 0
  for (let seed = 1; seed <= 10; seed++) await cutAt(seeded(seed), { ignoreSync: true, lives: 60 }).catch(() => { found++ })
  assert.equal(found, 10)
})

test("file store: the newest lines cut at every byte, and a damaged byte in the middle", async t => {
  const options = { ...counting, maxFrameBytes: 1024, snapshotEveryFrames: 1000, initial: () => [], apply: (state, { data }) => [...state, data] }
  const values = ["a", { text: "\u{1f30d}".repeat(400) }, 3, null, "end"], sizes = [0], path = "/log/s.0000000000000001.lines"
  const open = disk => openDurableLog({ ...options, store: createFileLogStore("/log", { fs: disk }) })
  const diskWith = async files => {
    const disk = memoryDisk(seeded(1))
    for (const [path, content] of Object.entries(files)) await (await disk.open(path, "w")).writeFile(content)
    return disk
  }
  const disk = await diskWith({}), first = await open(disk)
  for (const value of values) {
    await first.append(value)
    sizes.push((await disk.readFile(path)).length)
  }
  const whole = await disk.readFile(path)
  assert.ok(whole.length > 1500)
  for (let size = 0; size <= whole.length; size++) {
    const kept = sizes.filter(end => end <= size).length - 1
    const cut = await diskWith({ [path]: whole.subarray(0, size) }), task = await open(cut)
    assert.deepEqual(task.checkpoint().state, values.slice(0, kept), `cut at ${size}`)
    await task.append("next")
    assert.deepEqual((await open(cut)).checkpoint().state, [...values.slice(0, kept), "next"], `cut at ${size}, then an event`)
  }
  const damaged = Buffer.from(whole).fill("#", 3, 4)
  await assert.rejects(diskWith({ [path]: damaged }).then(open), ChatProtocolError)
  await assert.rejects(diskWith({ [path]: whole.subarray(sizes[1]) }).then(open), code("SEQUENCE_GAP"), "the first event is gone")
  await assert.rejects(diskWith({ [path]: whole.subarray(0, 9), "/log/s.0000000000000009.lines": whole }).then(open), /damaged/)
  await assert.rejects(diskWith({ [path]: whole, "/log/s.checkpoint.json": "{" }).then(open), SyntaxError)
  // Real files: a folder that is not there is no empty log.
  await assert.rejects(openDurableLog({ ...options, store: createFileLogStore(join(await folder(t), "missing")) }), { code: "ENOENT" })
})

// --- With clients ---

test("openDurableLog and consumeDurable: a client behind the log gets the saved state, a near one only its events", async t => {
  const dir = await folder(t), options = { ...counting, snapshotEveryFrames: 500 }
  const open = () => openDurableLog({ ...options, store: createFileLogStore(dir) })
  let task = await open()
  const fill = async count => {
    const { state } = task.checkpoint()
    await Promise.all(Array.from({ length: count }, (_, i) => task.append(valueOf(state.count + i + 1))))
  }
  await fill(3000)
  const clients = { near: 2900, far: 40 }, results = {}
  const checkpoints = Object.fromEntries(Object.entries(clients).map(([name, count]) => {
    let state = start
    for (let n = 1; n <= count; n++) state = next(state, valueOf(n))
    return [name, { state, cursor: { stream: "s", afterSequence: count, epoch: task.log.epoch } }]
  }))
  // The server dies and starts again. No client can see it.
  task = await open()
  assert.equal(task.log.size, 1024)
  await fill(500)
  for (const [name, saved] of Object.entries(checkpoints)) {
    const snapshots = [], sequences = []
    let stored = saved
    results[name] = consumeDurable({
      stream: "s", parse: value => value, initial: counting.initial, completion: "end", retry: createRetry({ firstDelayMs: 0, baseDelayMs: 1 }),
      apply: (state, frame) => { sequences.push(frame.sequence); return next(state, frame.data) },
      store: { load: async () => stored, save: async (_, checkpoint) => { stored = structuredClone(checkpoint) } },
      connect: async (cursor, signal) => {
        const sender = createFairSender({ resolve: () => task.log, signal, closeWhenDone: true })
        sender.request({ type: "open", ...cursor })
        return sender
      },
      async snapshot(error) {
        snapshots.push(error.reason)
        const { state, cursor } = task.checkpoint()
        return JSON.parse(JSON.stringify({ state, cursor }))
      },
    }).then(result => ({ result, snapshots, sequences }))
  }
  await turns(50)
  await fill(100)
  await task.end(valueOf(3601))
  const { state, cursor, end } = task.checkpoint()
  assert.deepEqual([state.count, end], [3601, "completed"])
  for (const [name, { result, snapshots, sequences }] of Object.entries({ near: await results.near, far: await results.far })) {
    assert.deepEqual(result, { state, cursor, end }, name)
    assert.deepEqual(snapshots, name === "near" ? [] : ["evicted"])
    assert.deepEqual(sequences, Array.from({ length: 3601 - sequences[0] + 1 }, (_, i) => sequences[0] + i), "in order, nothing missing")
    assert.equal(sequences[0], name === "near" ? 2901 : 3501)
  }
  await task.close()
  // An ended log stays ended, and tells it to a client that starts at its end.
  task = await open()
  assert.deepEqual(task.checkpoint(), { state, cursor, end })
  await assert.rejects(task.append(1), code("STREAM_ENDED"))
  const last = await consumeDurable({
    stream: "s", parse: value => value, initial: counting.initial, apply: () => assert.fail("no new event"), completion: "end",
    store: { load: async () => ({ state, cursor }), save: async () => {} },
    connect: async position => fromReadableStream(new Response(task.log.page(position).bytes).body),
  })
  assert.equal(last.end, "completed")
})

// --- Rules ---

test("openDurableLog: the store has an event before a sender or checkpoint() shows it", async () => {
  const store = lineStore()
  let release
  store.beforeAppend = () => new Promise(resolve => { release = resolve })
  const task = await openDurableLog({ ...counting, store })
  await turns()
  let settled = false
  const first = task.append(valueOf(1)).then(cursor => { settled = true; return cursor })
  const rest = [2, 3].map(n => task.append(valueOf(n)))
  await turns()
  assert.deepEqual([settled, task.log.size, task.checkpoint().state.count, store.lines.length], [false, 0, 0, 0])
  assert.ok(task.stats().pendingBytes > 0)
  release()
  const { epoch } = task.log
  assert.deepEqual(await first, { stream: "s", afterSequence: 1, epoch })
  assert.deepEqual([task.log.size, task.checkpoint().state.count], [1, 1])
  await turns()
  release()
  assert.deepEqual((await Promise.all(rest)).map(({ afterSequence }) => afterSequence), [2, 3])
  assert.equal(store.lines.length, 2, "calls during a write go into the next one")
  assert.deepEqual(Buffer.from(task.log.page(0).bytes), Buffer.concat(store.lines.map(({ lines }) => lines)))
  assert.equal(task.stats().pendingBytes, 0)
})

test("openDurableLog: apply gets what a restart reads, also for values in parts, and cannot change what is sent", async () => {
  const store = lineStore(), options = {
    stream: "s", maxFrameBytes: 1024, store, initial: () => [],
    apply(state, frame) {
      const copy = structuredClone(frame)
      frame.data?.list?.push("changed by apply")
      return [...state, copy]
    },
  }
  const task = await openDurableLog(options)
  const event = { at: new Date(0), gone: undefined, list: ["\u{1f30d}".repeat(900)] }
  const stored = task.append(event, 10)
  event.list.push("changed by the caller")
  assert.ok((await stored).afterSequence > 2)
  await task.append(NaN)
  await task.end("last", "failed", 90)
  const { state } = task.checkpoint()
  assert.deepEqual(state.map(({ data }) => data), [{ at: "1970-01-01T00:00:00.000Z", list: event.list.slice(0, 1) }, null, "last"])
  assert.deepEqual(Buffer.from(task.log.page(0).bytes), await store.readLines())
  // Not closed, so the next start applies all lines. Another line size does not change what is stored.
  const again = await openDurableLog({ ...options, maxFrameBytes: 2048 })
  assert.deepEqual(again.checkpoint(), task.checkpoint())
  assert.equal(again.checkpoint().end, "failed")
  assert.equal(again.checkpoint().cursor.cursor, 90)
})

test("openDurableLog: a slow save holds the appends back before the tail passes snapshotEveryFrames", async () => {
  const store = lineStore()
  let release
  store.beforeSave = () => new Promise(resolve => { release = resolve })
  const task = await openDurableLog({ ...counting, store, snapshotEveryFrames: 10, maxFrames: 4 })
  const all = Promise.all(Array.from({ length: 35 }, (_, i) => task.append(valueOf(i + 1))))
  let most = 0
  for (let i = 0; i < 40; i++) {
    await turns(3)
    const saved = store.saved?.cursor.afterSequence ?? 0
    most = Math.max(most, task.checkpoint().cursor.afterSequence - saved)
    if (i === 5) assert.deepEqual([task.checkpoint().state.count, task.stats().unsavedFrames], [10, 10])
    if (i > 5) release?.()
  }
  await all
  assert.equal(most, 10)
  assert.equal(task.log.size, 4)
  assert.ok(store.forgotten.length > 0 && Math.max(...store.forgotten) <= 31, "lines that the log has stay in the store")
  store.beforeSave = async () => {}
  release()
  await task.close()
  assert.equal(store.saved.state.count, 35)
  // By bytes too, and one value larger than the limit still passes.
  const bytes = lineStore()
  const wide = await openDurableLog({ ...counting, apply: count => count, store: bytes, snapshotEveryBytes: 500 })
  for (const size of [100, 100, 900, 100, 100, 100]) await wide.append("x".repeat(size))
  assert.ok(wide.stats().snapshots >= 2, `${wide.stats().snapshots} saves`)
  assert.ok(wide.stats().unsavedBytes <= 500)
  const parts = await openDurableLog({ ...counting, apply: count => count, store: lineStore(), snapshotEveryFrames: 1, maxFrameBytes: 1024 })
  for (let i = 0; i < 3; i++) await parts.append("x".repeat(5000))
  await parts.close()
  assert.equal(parts.stats().unsavedFrames, 0)
})

test("openDurableLog: an event that apply refuses is not stored, and the log goes on", async () => {
  const store = lineStore()
  const apply = (state, { data }) => {
    if (data === "bad") throw new RangeError("refused")
    if (data === "promise") return Promise.reject(new Error("nobody waits for this"))
    return data === "nested" ? task.append(1) : [...state, data]
  }
  const task = await openDurableLog({ stream: "s", store, initial: () => [], apply, maxPendingBytes: 300 })
  await task.append("a", 5)
  await assert.rejects(task.append("bad"), RangeError)
  await assert.rejects(task.append("promise"), code("INVALID_CALLBACK"))
  await assert.rejects(task.append("nested"), code("INVALID_CALLBACK"))
  await assert.rejects(task.append(undefined), code("INVALID_FRAME"))
  await assert.rejects(task.append("b", 5), code("INVALID_CURSOR"))
  await assert.rejects(task.append("x".repeat(400)), code("QUEUE_BYTE_LIMIT"))
  await assert.rejects(task.end("b", "over"), code("INVALID_OPTIONS"))
  const waiting = [task.append("b"), task.append("c")]
  await assert.rejects(task.append("x".repeat(150)), code("QUEUE_BYTE_LIMIT"))
  await Promise.all(waiting)
  assert.equal((await task.end("d", undefined, 9)).afterSequence, 4)
  await assert.rejects(task.append("e"), code("STREAM_ENDED"))
  assert.deepEqual(task.checkpoint().state, ["a", "b", "c", "d"])
  await task.close()
  await assert.rejects(task.append("e"), code("READER_CLOSED"))
  await task.close()
  assert.deepEqual((await openDurableLog({ stream: "s", store, initial: () => [], apply })).checkpoint(), task.checkpoint())
})

test("openDurableLog: the first failed write or save stops the log, and a new start continues", async () => {
  const store = lineStore(), options = { ...counting, store, snapshotEveryFrames: 4 }
  let task = await openDurableLog(options)
  await task.append(valueOf(1))
  store.beforeAppend = async () => { throw new Error("disk full") }
  const failed = [2, 3].map(n => task.append(valueOf(n)))
  for (const append of failed) await assert.rejects(append, /disk full/)
  store.beforeAppend = async () => {}
  await assert.rejects(task.append(valueOf(2)), /disk full/, "no second try by itself")
  await assert.rejects(task.close(), /disk full/)
  assert.deepEqual([task.log.size, task.checkpoint().state.count], [1, 1])

  task = await openDurableLog(options)
  assert.equal(task.checkpoint().state.count, 1)
  store.beforeSave = async () => { throw new Error("no space") }
  await task.append(valueOf(2))
  await assert.rejects((async () => { for (let n = 3; n < 20; n++) { await task.append(valueOf(n)); await turns(1) } })(), /no space/)
  await assert.rejects(task.close(), /no space/)
  store.beforeSave = async () => {}
  const { count } = task.checkpoint().state
  task = await openDurableLog(options)
  assert.ok(task.checkpoint().state.count >= count && count >= 2)
  await task.append(valueOf(task.checkpoint().state.count + 1))
  await task.close()
})

test("openDurableLog: what a store must not give back", async () => {
  const log = createReplayBuffer({ stream: "s", epoch: "run-1" })
  for (let n = 1; n <= 4; n++) log.append(valueOf(n))
  const lines = after => log.page(after).bytes
  const open = (stored, bytes, extra) => {
    const store = { ...lineStore(stored), readLines: async () => bytes }
    return openDurableLog({ ...counting, store, ...extra })
  }
  const at = (afterSequence, extra) => ({ state: start, cursor: { stream: "s", afterSequence, epoch: "run-1", ...extra } })
  assert.equal((await open(undefined, lines(0))).stats().replayedFrames, 4)
  assert.equal((await open(at(4), lines(2))).stats().replayedFrames, 0)
  assert.deepEqual((await open(at(4, { cursor: 70 }), new Uint8Array(0))).checkpoint().cursor, { stream: "s", afterSequence: 4, cursor: 70, epoch: "run-1" })
  assert.equal((await open(undefined, new Uint8Array(0), { epoch: "mine" })).log.epoch, "mine")
  assert.equal((await open(undefined, lines(0), { epoch: "mine" })).log.epoch, "run-1", "a stored run keeps its name")
  await assert.rejects(open(at(1, { stream: "other" }), lines(0)), code("INVALID_CURSOR"))
  await assert.rejects(open(undefined, lines(2)), code("SEQUENCE_GAP"))
  await assert.rejects(open(at(1), lines(2)), code("SEQUENCE_GAP"))
  await assert.rejects(open(at(9), lines(0)), code("SEQUENCE_GAP"))
  await assert.rejects(open(undefined, lines(0).subarray(0, -9)), code("INVALID_FRAME"))
  await assert.rejects(open(at(1, { epoch: "run-0" }), lines(0)), code("REPLAY_WINDOW_EXPIRED"))
  await assert.rejects(open({ ...at(4), end: "completed" }, lines(0)), code("SEQUENCE_GAP"), "the last line is not there")
  await assert.rejects(open(undefined, lines(0), { initial: async () => start }), code("INVALID_CALLBACK"))
})

test("openDurableLog: blank-line-only lines with non-zero checkpoint, inherited explicit cursor, and reentrant append code", async () => {
  const cp = { state: { count: 4, hash: 0 }, cursor: { stream: "blank-s", afterSequence: 4, epoch: "e1", cursor: 100 } }
  const store = lineStore(cp)
  const task = await openDurableLog({
    stream: "blank-s",
    store: { ...store, readLines: async () => new TextEncoder().encode("\n\n") },
    initial: () => ({ count: 0, hash: 0 }),
    apply: (s, { data }) => ({ count: s.count + 1, hash: s.hash + data }),
  })
  assert.deepEqual(task.checkpoint().cursor, cp.cursor)
  await task.close()

  const s2 = lineStore()
  const first = await openDurableLog({
    stream: "cur-s", store: s2, maxFrames: 4, snapshotEveryFrames: 8, epoch: "e2",
    initial: () => 0, apply: (n, { data }) => n + data,
  })
  await first.append(1, 100)
  for (let i = 2; i <= 20; i++) await first.append(1)
  await first.close()
  const second = await openDurableLog({
    stream: "cur-s", store: s2, maxFrames: 4, snapshotEveryFrames: 8, epoch: "e2",
    initial: () => 0, apply: (n, { data }) => n + data,
  })
  assert.equal(second.checkpoint().cursor.cursor, 100)
  assert.equal(second.log.latestCursor().cursor, 100)
  await second.close()

  let reentrantError
  const s3 = lineStore()
  const t3 = await openDurableLog({
    stream: "re-s", store: s3, initial: () => 0,
    apply(n, { data }) {
      if (data === 1) {
        t3.append(2).catch(err => { reentrantError = err })
      }
      return n + data
    },
  })
  await t3.append(1)
  await new Promise(resolve => setTimeout(resolve, 10))
  assert.ok(reentrantError instanceof ChatProtocolError && reentrantError.code === "INVALID_CALLBACK")
  await t3.close()
})

test("openDurableLog: INVALID_OPTIONS names the option, before the store is used", async () => {
  const touched = () => assert.fail("the store was used")
  const store = { load: touched, save: touched, readLines: touched, appendLines: touched, forgetLines: touched }
  const wrong = {
    stream: "", initial: {}, apply: null, epoch: "a b", maxFrames: 0, maxBytes: -1, maxFrameBytes: 10, maxValueBytes: 0,
    snapshotEveryFrames: 0, snapshotEveryBytes: 0.5, maxPendingBytes: "1", store: { ...store, forgetLines: undefined },
  }
  for (const [name, value] of Object.entries(wrong)) {
    await assert.rejects(openDurableLog({ ...counting, store, [name]: value }), error => code("INVALID_OPTIONS")(error) && error.message.includes(name), name)
  }
  await assert.rejects(openDurableLog(), code("INVALID_OPTIONS"))
  await assert.rejects(openDurableLog({ ...counting, store: undefined }), code("INVALID_OPTIONS"))
})

// --- The example and the types ---

test("examples/file-durable-recovery.mjs checks itself", { timeout: 60_000 }, async () => {
  const env = { ...process.env }
  delete env.NODE_TEST_CONTEXT
  const path = fileURLToPath(new URL("./examples/file-durable-recovery.mjs", import.meta.url))
  const output = await new Promise((resolve, reject) => execFile(process.execPath, [path], { env }, (error, stdout, stderr) => error ? reject(new Error(stderr)) : resolve(stdout)))
  assert.match(output, /"stateErrors": 0/)
})

test("typed code for openDurableLog compiles with the strictest settings", { timeout: 120_000 }, async () => {
  const { default: ts } = await import("typescript")
  const file = fileURLToPath(new URL("./recovery-consumer.ts", import.meta.url))
  const program = `
    import { createFairSender } from "./dist/sender.js"
    import { openDurableLog, type Checkpoint, type Cursor, type DurableLog, type DurableLogStats, type DurableLogStore } from "./dist/durable.js"
    type State = { rows: number }
    export async function use(store: DurableLogStore<State>): Promise<[Cursor, Checkpoint<State>, DurableLogStats]> {
      const task: DurableLog<{ rows: number }, State> = await openDurableLog({
        stream: "import-1", store, initial: () => ({ rows: 0 }), apply: (state: State, { data }: { data: { rows: number } }) => ({ rows: state.rows + data.rows }),
      })
      createFairSender({ resolve: () => task.log })
      const cursor = await task.append({ rows: 1 })
      // @ts-expect-error another type of event
      void task.append({ row: 1 })
      await task.end({ rows: 2 }, "completed")
      await task.close()
      return [cursor, task.checkpoint(), task.stats()]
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

test("checkpoint missing cursor", async () => {
  const store = lineStore({ state: 10 })
  await assert.rejects(openDurableLog({ ...counting, store }), code("INVALID_CURSOR"))
})

test("temporary checkpoint ownership", async () => {
  const removed = []
  const names = ["a.checkpoint.json.123.tmp", "a.checkpoint.json.b.checkpoint.json.123.tmp", "a.checkpoint.json.receipt.tmp"]
  const fs = { readdir: () => names, rm: path => removed.push(path), readFile: () => "{}" }
  await createFileLogStore(".", { fs }).load("a")
  assert.deepEqual(removed, [names[0]])
})
