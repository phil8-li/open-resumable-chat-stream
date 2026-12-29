// Three agents work at the same time and share one connection: a planner that types, a researcher that
// returns one large table, and a coder that the user stops. The connection breaks once in the middle.
// Everything runs in this process: node examples/multi-agent.mjs
import assert from "node:assert/strict"
import { setTimeout as delay } from "node:timers/promises"
import { createReplayBuffer, createRetry } from "../dist/index.js"
import { createFairSender } from "../dist/sender.js"
import { createStreamSession } from "../dist/session.js"

// ---- Server: one log per agent. A connection reads from the logs and keeps no copy.

const table = Array.from({ length: 20_000 }, (_, id) => ({ id, city: `City ${id}`, value: id * 1.5 }))
const logs = new Map(["planner", "researcher", "coder"].map(stream =>
  [stream, createReplayBuffer({ stream, epoch: "run-1", maxFrameBytes: 16_384 })]))
const stopped = new Set()

async function planner(log) {
  const words = "First compare the cities , then draw the chart , then write the summary .".split(" ")
  for (const [i, word] of words.entries()) {
    await delay(4)
    if (i < words.length - 1) log.append({ word })
    else log.end({ word })
  }
}

async function researcher(log) {
  log.append({ progress: "reading 20,000 rows" })
  await delay(8)
  log.end({ table }) // 1 MB, sent in parts of 16 KiB
}

async function coder(log) {
  for (let step = 1; !stopped.has("coder"); step++) {
    log.append({ step })
    await delay(1)
  }
  log.end({ step: "stopped by the user" }, "cancelled")
}

const agents = [planner(logs.get("planner")), researcher(logs.get("researcher")), coder(logs.get("coder"))]

// ---- Link: in a real application, an HTTP response or a socket, and a POST or a socket message back.

let connections = 0

function connect(requests, signal) {
  const first = ++connections === 1
  const sender = createFairSender({
    // WARNING: returning logs.get(stream) unchecked lets any caller read any stream.
    // Check who may read `stream` here, and return undefined to refuse.
    resolve: stream => logs.get(stream),
    onCancel: stream => stopped.add(stream),
    signal,
  })
  for (const request of requests) sender.request(request)
  async function* source() {
    let bytes = 0
    for await (const page of sender) {
      if (first && (bytes += page.length) > 300_000) {
        yield page.subarray(0, 100)
        throw new Error("the network went away")
      }
      yield page
      await delay(0)
    }
  }
  return { source: source(), send: request => sender.request(request) }
}

// ---- Client: every part of the interface reads its own stream and knows nothing about the others.

const session = createStreamSession({
  connect,
  parse: value => value, // validate here
  retry: createRetry(),
  onDiagnostic: event => { if (event.type === "reconnect_scheduled") console.log(`connection lost, attempt ${event.attempt}`) },
})
const start = stream => ({ stream, afterSequence: 0, epoch: "run-1" })

async function showPlan() {
  const words = []
  for await (const { frame, ack } of session.open(start("planner"), { priority: "interactive" })) {
    words.push(frame.data.word)
    ack() // only frees the in-memory queue slot; save state and cursor before calling ack()
  }
  console.log(`planner: ${words.join(" ")}`)
  return words
}

async function showTable() {
  let rows = 0
  for await (const { frame, ack } of session.open(start("researcher"), { priority: "background" })) {
    if (frame.data.table) rows = frame.data.table.length
    ack() // only frees the in-memory queue slot; save state and cursor before calling ack()
  }
  console.log(`researcher: a table with ${rows} rows`)
  return rows
}

async function showCode() {
  const stream = session.open(start("coder"))
  let last = 0
  for await (const { frame, ack } of stream) {
    assert.equal(frame.data.step, last + 1)
    last = frame.data.step
    ack() // only frees the in-memory queue slot; save state and cursor before calling ack()
    if (last === 5) stream.cancel() // the user clicks Stop
  }
  console.log(`coder: stopped after step ${last}`)
  return last
}

const [words, rows, steps] = await Promise.all([showPlan(), showTable(), showCode()])
await Promise.all(agents)

assert.equal(words.length, 15)
assert.equal(rows, table.length)
assert.equal(steps, 5)
assert.equal(connections, 2)
assert.deepEqual([...stopped], ["coder"])
assert.equal(logs.get("coder").ended, "cancelled")
const { framesDelivered, duplicatesSuppressed, reconnects } = session.stats()
console.log(`one session, ${connections} connections: ${framesDelivered} events, ${duplicatesSuppressed} repeats dropped, ${reconnects} reconnect`)
session.close()
