import assert from "node:assert/strict"
import { readdirSync, readFileSync } from "node:fs"
import { readReply } from "./reader.mjs"

const read = name => readFileSync(new URL(name, import.meta.url), "utf8")
const lines = name => read(name + ".ndjson").trimEnd().split("\n").map(line => JSON.parse(line))
const cases = JSON.parse(read("cases.json"))
const files = readdirSync(new URL(".", import.meta.url))
for (const suffix of [".ndjson", ".expected.json"]) {
  assert.deepEqual(files.filter(file => file.endsWith(suffix)).sort(),
    Object.keys(cases).map(name => name + suffix).sort())
}

for (const [name, options] of Object.entries(cases)) {
  const events = lines(name)
  const turn = readReply(events, options)
  const { state, text, lastSequence, lastCursor, skipped } = turn
  assert.deepEqual({ state, text, lastSequence, lastCursor, skipped },
    JSON.parse(read(name + ".expected.json")), name)
  if (state === "withdrawn") {
    assert.equal(turn.message, "This answer was removed.")
    assert.equal(turn.action, "Ask again")
    for (const key of ["status", "attempt", "surface"]) assert.ok(!(key in turn))
  }
}

// Check the draft before done replaces it, including the saved prefix on resume.
assert.equal(readReply(lines("resume").slice(0, 1), cases.resume).text, "The tide is low.")
assert.equal(readReply(lines("repeated").slice(0, -1)).text, "Tap twice.")
const draft = readReply(lines("withdrawal").slice(0, -1), { stopped: true })
assert.ok(draft.text && draft.status && draft.attempt && draft.surface)
assert.equal(draft.state, "unfinished")
assert.deepEqual(lines("resume-withdrawn"), lines("withdrawal").slice(-1))
assert.deepEqual(readReply(lines("resume-withdrawn"), { resume: draft }), readReply(lines("withdrawal")))
assert.equal(readReply(lines("bad-optional")).attempt, 1)
assert.equal(readReply(lines("surface")).surface.type, "surface.completed")

const first = { type: "text", sequence: 1, cursor: 10, delta: "A" }
const next = { type: "unknown", sequence: 2, cursor: 20 }
for (const bad of [
  { type: "" }, { sequence: 0 }, { sequence: 1.5 }, { cursor: undefined },
  { cursor: 10 }, { cursor: 9 }, { cursor: "20" }, { cursor: 2 ** 53 },
  { type: "status", text: false }, { type: "text" }, { type: "done", data: { text: 1 } },
  { type: "error", error: null }, { type: "error", error: "Failed", code: 1 },
]) {
  assert.throws(() => readReply([first, { ...next, ...bad }]), TypeError)
}
const skipped = readReply([first, next])
assert.deepEqual([skipped.lastSequence, skipped.lastCursor, skipped.skipped], [2, 20, 1])
assert.equal(readReply([first, { ...next, sequence: 3 }]).state, "needs-resume")
for (const name of ["plain", "error", "withdrawal"]) {
  const events = lines(name)
  const ended = readReply(events)
  assert.deepEqual(readReply([...events, null]), ended)
  assert.deepEqual(readReply(events.slice(-1), { resume: ended }), ended)
}
console.log(`Checked ${Object.keys(cases).length} chat replies.`)
