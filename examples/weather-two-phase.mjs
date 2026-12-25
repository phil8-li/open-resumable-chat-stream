// A weather station sends A, B and "done". This program follows it without a database and with a durable store,
// through a broken connection, a lost receipt and a refused reading. It prints what each side knows, and checks itself.
//   node examples/weather-two-phase.mjs
import assert from "node:assert/strict"
import {
  consumeDurable, consumeTwoPhase, createReplayBuffer, createReplayCheck, readResumableFrames, settlePending,
} from "../dist/index.js"

const start = { stream: "station", afterSequence: 0, epoch: "run-1" }

// The producer keeps its events in a log. `cursor` is the place in that log.
const station = createReplayBuffer({ stream: "station", epoch: "run-1" })
station.append({ id: "A", celsius: 21.5 }, 10)
station.append({ id: "B", celsius: 19 }, 40)
station.end({ id: "done", celsius: null }, "completed", 99)
const events = station.replayAfter(0).frames

const step = (state, { id, celsius }) => ({ ids: [...state.ids, id], warmest: Math.max(state.warmest, celsius ?? -Infinity) })
const initial = () => ({ ids: [], warmest: -Infinity })
/** The result without any stream. Every way below must end here. */
const fromScratch = events.reduce((state, { data }) => step(state, data), initial())
assert.deepEqual(fromScratch, { ids: ["A", "B", "done"], warmest: 21.5 })

/** One row for each step. The last column repeats until the position moves. */
function createTable(title) {
  const rows = [["Producer Sent", "Consumer Seen", "Committed / Durable"]]
  let position = "0", moved = false
  const add = text => {
    rows.push([text, "", position])
    moved = false
  }
  return {
    sent: add,
    seen(text) {
      if (rows.at(-1)[1] !== "" || moved) add("")
      rows.at(-1)[1] = text
    },
    committed({ cursor = 0 }) {
      if (moved) add("")
      position = String(cursor)
      rows.at(-1)[2] = position
      moved = true
    },
    positions: () => rows.slice(1).map(row => row[2]),
    print() {
      const widths = [0, 1, 2].map(i => Math.max(...rows.map(row => row[i].length)))
      const lines = rows.map(row => `| ${row.map((text, i) => text.padEnd(widths[i])).join(" | ")} |`)
      lines.splice(1, 0, `| ${widths.map(width => "-".repeat(width)).join(" | ")} |`)
      console.log(`\n${title}\n\n${lines.join("\n")}`)
    },
  }
}

/** Sends one event for each chunk. With `cutIn`, the first connection breaks in the middle of that event. */
function connectTo(table, cutIn) {
  const connect = async function* (cursor) {
    connect.starts.push(cursor.cursor ?? 0)
    for (const { sequence, cursor: place, data } of station.replayOrThrow(cursor).frames) {
      const line = station.page(sequence - 1, { maxFrames: 1 }).bytes
      if (data.id === cutIn && connect.starts.length === 1) {
        table.sent(`${data.id}, cut in the middle`)
        yield line.subarray(0, line.length / 2)
        return
      }
      table.sent(`${data.id} (cursor ${place})`)
      yield line
    }
  }
  connect.starts = []
  return connect
}

const eventId = frame => frame.data.id
/** `completion: "end"`: only the event with `end` completes the stream, so a cut connection is repaired. */
const follow = (connect, cursor, replay) => readResumableFrames(connect, { cursor, parse: value => value, completion: "end", replay })

async function brokenConnection() {
  const table = createTable("1. Two phases without a database: the connection breaks inside B")
  const connect = connectTo(table, "B")
  let state = initial()
  const result = await consumeTwoPhase(follow(connect, start, createReplayCheck({ eventId })), {
    apply({ data }) {
      state = step(state, data)
      table.seen(data.id)
      return "accepted"
    },
    onCommit: table.committed,
  })
  table.print()
  assert.deepEqual(result, { status: "finished", committed: { ...start, afterSequence: 3, cursor: 99 }, end: "completed" })
  assert.deepEqual(connect.starts, [0, 10])
  assert.deepEqual(state, fromScratch)
}

async function lostReceipt() {
  const table = createTable("2. Two phases without a database: B is written, but its receipt is lost")
  const connect = connectTo(table), replay = createReplayCheck({ eventId })
  // Another system, for example a display board. It can tell which events it has.
  const board = { state: initial(), has: id => board.state.ids.includes(id) }
  let receipts = 0
  const hooks = {
    eventId,
    apply({ data }) {
      board.state = step(board.state, data)
      if (++receipts === 2) {
        table.seen(`${data.id}: unknown`)
        return "unknown"
      }
      table.seen(data.id)
      return "accepted"
    },
    onCommit: table.committed,
  }
  const stopped = await consumeTwoPhase(follow(connect, start, replay), hooks)
  assert.equal(stopped.status, "unknown")
  assert.equal(stopped.pending.committed.cursor, 10)
  assert.deepEqual(table.positions(), ["10", "10"])
  assert.deepEqual(connect.starts, [0], "nobody tried again")

  // The record survives a restart as JSON. The board decides, not a guess.
  const pending = JSON.parse(JSON.stringify(stopped.pending))
  const outcome = board.has(pending.eventId) ? "applied" : "not_applied"
  assert.equal(outcome, "applied")
  const cursor = settlePending(pending, outcome)
  table.seen(`${pending.eventId}: the board has it`)
  table.committed(cursor)
  const result = await consumeTwoPhase(follow(connect, cursor, replay), hooks)
  table.print()
  assert.equal(result.status, "finished")
  assert.equal(result.committed.cursor, 99)
  assert.deepEqual(connect.starts, [0, 40])
  assert.deepEqual(board.state, fromScratch)
}

async function refusedReading() {
  const table = createTable("3. Two phases without a database: a rule of the host refuses B")
  const connect = connectTo(table)
  let state = initial()
  const result = await consumeTwoPhase(follow(connect, start), {
    validate({ data }) {
      const valid = data.celsius === null || data.celsius > 20
      if (!valid) table.seen(`${data.id}: rejected`)
      return valid
    },
    apply({ data }) {
      state = step(state, data)
      table.seen(data.id)
      return "accepted"
    },
    onCommit: table.committed,
  })
  table.print()
  assert.equal(result.status, "rejected")
  assert.equal(result.pending.committed.cursor, 10)
  assert.deepEqual(connect.starts, [0], "a refused event is no broken connection")
  assert.deepEqual(state.ids, ["A"])
}

async function durable() {
  const table = createTable("4. The same events with consumeDurable, one save for two events, and the same break inside B")
  const connect = connectTo(table, "B")
  // In memory here. A real store writes a new file and renames it, or uses one database transaction.
  const saved = new Map()
  const store = {
    load: async stream => structuredClone(saved.get(stream)),
    save: async (stream, checkpoint) => { saved.set(stream, structuredClone(checkpoint)) },
  }
  const progress = []
  const options = {
    stream: "station", connect, store, parse: value => value, completion: "end", saveEveryFrames: 2,
    initial, apply: (state, { data }) => step(state, data),
    onState({ state, cursor }, stage) {
      progress.push(`${stage} ${cursor.cursor}`)
      if (stage === "applied") table.seen(state.ids.at(-1))
      else {
        assert.deepEqual(saved.get("station").cursor, cursor, "reported only after the save")
        table.committed(cursor)
      }
    },
  }
  const checkpoint = await consumeDurable(options)
  table.print()
  assert.deepEqual(checkpoint, { state: fromScratch, cursor: { ...start, afterSequence: 3, cursor: 99 }, end: "completed" })
  assert.deepEqual(saved.get("station"), checkpoint)
  assert.equal(progress[0], "applied 10")
  assert.ok(!progress.includes("committed 10"), "A was applied, and only the save of B covers it")
  assert.ok(progress.indexOf("applied 99") < progress.indexOf("committed 99"))
  // A finished checkpoint needs no connection, also after a restart.
  const connections = connect.starts.length
  assert.deepEqual(await consumeDurable(options), checkpoint)
  assert.equal(connect.starts.length, connections)
}

await brokenConnection()
await lostReceipt()
await refusedReading()
await durable()
console.log("\nEvery check passed: each finished run has the state of a run from scratch.")
