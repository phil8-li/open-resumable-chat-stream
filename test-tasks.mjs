// The whole path at once: shared logs, fair senders, transport adapters, one session or one durable consumer per
// stream, and a server that evicts, restarts and loses connections. Every state must equal the state of the server.
import test from "node:test"
import assert from "node:assert/strict"
import { setTimeout as delay } from "node:timers/promises"
import {
  consumeDurable, createFairSender, createReplayBuffer, createRetry, createStreamSession, fromMessages, fromSse,
  isResyncRequiredError, longRunning, parseEvent, parseStreamRequest, ReplayWindowExpiredError, toSse,
} from "./dist/index.js"

const SEEDS = Number(process.env.TASK_SEEDS ?? 20), FIRST = Number(process.env.TASK_FIRST ?? 1)

function random(seed) {
  const next = () => {
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
  return Object.assign(next, { int: n => Math.floor(next() * n), pick: list => list[Math.floor(next() * list.length)] })
}

/** The state that both sides compute from the same events. */
const empty = { run: 0, count: 0, sum: 0 }
const fold = (state, { value: { run, n, text } }) => {
  assert.equal(n, state.run === run ? state.count + 1 : 1, "an event is missing or repeated")
  return { run, count: n, sum: (Math.imul(state.sum, 31) + text.length * n) | 0 }
}

/** Logs that hold little history, and restarts that begin a new run. Each stream ends once it has enough events. */
function createServer(names, r) {
  const tasks = new Map()
  /** The last state of each finished run. A client can finish a task just before a restart begins it again. */
  const finals = new Map()
  let run = 0
  const append = (task, last) => {
    const size = r() < 0.05 ? 3000 + r.int(9000) : r.int(120)
    const event = { type: last ? "result.final" : "result.partial", id: "r", value: { run: task.run, n: task.state.count + 1, text: "é\n".repeat(size >> 1) } }
    task.state = fold(task.state, event)
    if (last) {
      task.log.end(event)
      finals.set(`${task.name} ${task.run}`, task.state)
    }
    else task.log.append(event)
  }
  const start = () => {
    run++
    for (const [name, task] of tasks) if (!task.cancelled) begin(name)
  }
  const begin = name => {
    const task = { name, run, state: empty, cancelled: false, left: 60 + r.int(200) }
    task.log = createReplayBuffer({ stream: name, epoch: `run-${run}`, maxFrames: r() < 0.5 ? 40 + r.int(60) : 4000, ...(r() < 0.8 && { maxFrameBytes: 1024 }) })
    tasks.set(name, task)
  }
  for (const name of names) tasks.set(name, {})
  start()
  return {
    tasks,
    restart: start,
    final: (name, state) => finals.get(`${name} ${state.run}`),
    step() {
      let open = 0
      for (const task of tasks.values()) {
        if (task.log.ended) continue
        open++
        for (let i = r.int(6); i > 0 && !task.log.ended; i--) append(task, --task.left <= 0)
      }
      return open
    },
    snapshot: name => ({ state: tasks.get(name).state, cursor: tasks.get(name).log.latestCursor() }),
    cancel(name) {
      const task = tasks.get(name)
      if (task.log.ended) return
      task.cancelled = true
      task.log.end({ type: "cancel", target: name }, "cancelled")
    },
  }
}

/** Cut the bytes anywhere, and sometimes end in the middle of a line. */
async function* network(source, r, dropped) {
  let left = r() < 0.6 ? 2000 + r.int(60_000) : Infinity
  for await (const page of source) {
    for (let at = 0; at < page.length;) {
      if (dropped()) throw new Error("connection reset")
      const size = Math.min(page.length - at, 1 + r.int(9000), left)
      yield page.slice(at, at += size)
      left -= size
      if (left === 0) {
        if (r() < 0.5) return
        throw new Error("connection reset")
      }
      if (r() < 0.2) await delay(0)
    }
  }
}

/** The same bytes as NDJSON, as server-sent events, or as messages of a port. */
function carry(source, kind) {
  if (kind === "sse") return fromSse(toSse(source))
  if (kind === "bytes") return source
  const listeners = new Map()
  const port = {
    addEventListener: (type, listener) => listeners.set(type, listener),
    removeEventListener: type => listeners.delete(type),
    close() { closed = true },
  }
  let closed = false
  void (async () => {
    // A message holds whole lines, as docs/TRANSPORTS.md says.
    let rest = Buffer.alloc(0)
    try {
      for await (const chunk of source) {
        if (closed) return
        rest = Buffer.concat([rest, chunk])
        const cut = rest.lastIndexOf(10) + 1
        if (cut > 0) listeners.get("message")?.({ data: new Uint8Array(rest.subarray(0, cut)) })
        rest = rest.subarray(cut)
        await delay(0)
      }
      listeners.get("close")?.({ code: 1000, wasClean: true })
    } catch {
      listeners.get("close")?.({ code: 1006, wasClean: false })
    }
  })()
  return fromMessages(port)
}

const quick = () => createRetry({ firstDelayMs: 1, baseDelayMs: 2, maxDelayMs: 4 })

async function runSession(seed) {
  const r = random(seed), names = Array.from({ length: 6 }, (_, i) => `task-${i}`), kind = r.pick(["bytes", "sse", "messages"])
  const server = createServer(names, r)
  let generation = 0
  const session = createStreamSession({
    connect(requests, signal) {
      const born = generation
      const sender = createFairSender({
        resolve: name => server.tasks.get(name)?.log, onCancel: server.cancel, signal, heartbeatMs: 20,
        pageBytes: r.pick([500, 4096, 32768]),
      })
      const send = request => {
        if (born !== generation) throw new Error("connection reset")
        sender.request(parseStreamRequest(JSON.parse(JSON.stringify(request))))
      }
      requests.forEach(send)
      return { source: carry(network(sender, r, () => born !== generation), kind), send: r() < 0.5 ? send : async request => { await delay(0); send(request) } }
    },
    parse: parseEvent,
    retry: quick(),
    maxQueuedFramesPerStream: 1 + r.int(20),
    // More than twice the largest value: about 31 kB on the wire when it travels in parts.
    maxQueuedBytes: 70_000 + r.int(50_000),
  })
  const cancelled = new Set(), resyncs = { count: 0 }

  async function follow(name) {
    const pace = r.pick([0, 0, 0.05, 0.3]), stopAt = r() < 0.15 ? 20 + r.int(60) : Infinity
    let { state, cursor } = { state: empty, cursor: { stream: name, afterSequence: 0, ...(r() < 0.5 && { epoch: "run-1" }) } }
    for (let taken = 0; ;) {
      const stream = session.open(cursor, { priority: r.pick(["interactive", "normal", "background"]) })
      try {
        for await (const { frame, cursor: next, ack } of stream) {
          if (frame.data.type === "cancel") { ack(); continue }
          state = fold(state, frame.data)
          cursor = next
          ack()
          if (++taken === stopAt) {
            cancelled.add(name)
            stream.cancel()
            return
          }
          if (r() < pace) await delay(r.int(3))
          // Leave without a word and come back, as a view does that is closed and opened again.
          if (r() < 0.004) break
        }
        if (stream.ended !== undefined) return state
      } catch (error) {
        if (!isResyncRequiredError(error)) throw error
        resyncs.count++
        ;({ state, cursor } = server.snapshot(name))
      }
    }
  }

  const followers = names.map(follow)
  for (const follower of followers) follower.catch(() => {}) // awaited below
  let restarts = r.int(3)
  while (server.step() > 0) {
    await delay(r.int(2))
    if (restarts > 0 && r() < 0.03) {
      restarts--
      generation++
      server.restart()
    }
  }
  const states = await Promise.all(followers)
  const stats = session.stats()
  session.close()
  for (const [i, name] of names.entries()) {
    if (cancelled.has(name)) continue
    assert.deepEqual(states[i], server.final(name, states[i]), `seed ${seed}, ${name}`)
  }
  assert.ok(stats.peakQueuedBytes <= 120_000)
  return { kind, resyncs: resyncs.count, reconnects: stats.reconnects, parked: stats.parkedFramesDropped, cancelled: cancelled.size }
}

async function within(limitMs, seed, work) {
  let timer
  const late = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(`seed ${seed} did not finish`)), limitMs) })
  try { return await Promise.race([work, late]) } finally { clearTimeout(timer) }
}

test("tasks: six streams over one unreliable connection end in the state of the server", async () => {
  const seen = { resyncs: 0, reconnects: 0, parked: 0, cancelled: 0, bytes: 0, sse: 0, messages: 0 }
  for (let seed = FIRST; seed < FIRST + SEEDS; seed++) {
    const { kind, ...counts } = await within(60_000, seed, runSession(seed)).catch(error => {
      if (process.env.TASK_SEEDS) console.log("FAILED", seed, error)
      throw error
    })
    seen[kind]++
    if (process.env.TASK_SEEDS) console.log(seed, kind, JSON.stringify(counts))
    for (const [name, value] of Object.entries(counts)) seen[name] += value
  }
  if (process.env.TASK_SEEDS) console.log(seen)
  for (const [name, value] of Object.entries(seen)) assert.ok(value > 0, `the schedules never had: ${name}`)
})

test("tasks: a durable consumer crosses cuts, evictions and restarts, and its store holds the state of the server", async () => {
  let snapshots = 0
  for (let seed = FIRST; seed < FIRST + SEEDS; seed++) {
    const r = random(seed), server = createServer(["task"], r)
    let generation = 0, saved
    const live = { attempt: 0 }
    const consume = signal => consumeDurable({
      stream: "task",
      ...longRunning(), retry: quick(),
      async connect(cursor, linkSignal) {
        const born = generation, { log } = server.tasks.get("task")
        const sender = createFairSender({ resolve: () => log, closeWhenDone: true, heartbeatMs: 20, signal: linkSignal })
        sender.request({ type: "open", ...cursor })
        return carry(network(sender, r, () => born !== generation), r.pick(["bytes", "sse", "messages"]))
      },
      parse: parseEvent,
      store: {
        load: async () => saved && structuredClone(saved),
        async save(_, checkpoint) { await delay(r.int(3)); saved = structuredClone(checkpoint) },
      },
      initial: () => empty,
      apply: (state, frame) => fold(state, frame.data),
      snapshot: async error => {
        assert.ok(error instanceof ReplayWindowExpiredError)
        snapshots++
        return server.snapshot("task")
      },
      saveEveryFrames: 1 + r.int(20), saveEveryMs: r.int(20),
      signal,
    })
    /** A process that dies several times and starts again from its store. */
    const process = async () => {
      for (; ;) {
        const crash = new AbortController(), last = ++live.attempt > 4
        if (!last) setTimeout(() => crash.abort(new Error("crash")), 5 + r.int(60))
        try { return await consume(crash.signal) } catch (error) {
          // Two restarts without an event in between refuse the snapshot too. That is an error, and the host starts again.
          if (error.message !== "crash" && !isResyncRequiredError(error)) throw error
        }
      }
    }
    const done = process()
    done.catch(() => {}) // awaited below
    let restarts = r.int(3)
    while (server.step() > 0) {
      await delay(r.int(3))
      if (restarts > 0 && r() < 0.03) {
        restarts--
        generation++
        server.restart()
      }
    }
    const result = await within(60_000, seed, done)
    assert.deepEqual(result.state, server.final("task", result.state), `seed ${seed}`)
    assert.deepEqual(saved, result, `seed ${seed}: the stored state`)
    assert.equal(result.end, "completed")
  }
  assert.ok(snapshots > 0)
})
