import assert from "node:assert/strict"
import { readdirSync, readFileSync } from "node:fs"
import { readReply, readReplyBytes } from "./reader.mjs"

const readText = name => readFileSync(new URL(name, import.meta.url), "utf8")
const readBytes = name => new Uint8Array(readFileSync(new URL(name, import.meta.url)))
const parseCompleteLines = name =>
  readText(name + ".ndjson")
    .split(/\r?\n/)
    .map(line => (line.startsWith("\uFEFF") ? line.slice(1) : line))
    .filter(line => !/^[ \t\r]*$/.test(line))
    .map(line => JSON.parse(line))

const BYTE_ONLY_CASES = new Set(["partial-tail", "post-terminal-trailing"])
const cases = JSON.parse(readText("cases.json"))
const files = readdirSync(new URL(".", import.meta.url))
for (const suffix of [".ndjson", ".expected.json"]) {
  assert.deepEqual(
    files.filter(file => file.endsWith(suffix)).sort(),
    Object.keys(cases).map(name => name + suffix).sort(),
  )
}

const summary = turn => ({
  state: turn.state,
  text: turn.text,
  lastSequence: turn.lastSequence,
  lastCursor: turn.lastCursor,
  skipped: turn.skipped,
})

function checkWithdrawn(turn) {
  assert.equal(turn.message, "This answer was removed.")
  assert.equal(turn.action, "Ask again")
  for (const key of ["status", "attempt", "surface"]) assert.ok(!(key in turn))
}

let singleByteSplits = 0
let truncateResumeCuts = 0

for (const [name, options] of Object.entries(cases)) {
  const expected = JSON.parse(readText(name + ".expected.json"))
  const bytes = readBytes(name + ".ndjson")

  // 1. Complete-line cases checked with readReply.
  if (!BYTE_ONLY_CASES.has(name)) {
    const events = parseCompleteLines(name)
    const turn = readReply(events, options)
    assert.deepEqual(summary(turn), expected, `readReply: ${name}`)
    if (turn.state === "withdrawn") checkWithdrawn(turn)
  }

  // 2. Whole-buffer check with readReplyBytes.
  const whole = await readReplyBytes([bytes], options)
  assert.deepEqual(summary(whole), expected, `readReplyBytes whole: ${name}`)
  if (whole.state === "withdrawn") checkWithdrawn(whole)

  // 3. Cut anywhere (a): split into 2 chunks at every single byte boundary 0..bytes.length.
  for (let cut = 0; cut <= bytes.byteLength; cut++) {
    const splitTurn = await readReplyBytes([bytes.subarray(0, cut), bytes.subarray(cut)], options)
    assert.deepEqual(summary(splitTurn), expected, `split ${name}@${cut}`)
    if (splitTurn.state === "withdrawn") checkWithdrawn(splitTurn)
    singleByteSplits++
  }

  // 4. Cut anywhere (b): truncate at every single byte boundary, then resume with overlapping full bytes.
  for (let cut = 0; cut <= bytes.byteLength; cut++) {
    const partial = await readReplyBytes([bytes.subarray(0, cut)], { resume: options.resume })
    const resumed = await readReplyBytes([bytes], { resume: partial, stopped: options.stopped })
    assert.equal(resumed.state, expected.state, `truncate-resume state ${name}@${cut}`)
    assert.equal(resumed.text, expected.text, `truncate-resume text ${name}@${cut}`)
    assert.equal(resumed.lastSequence, expected.lastSequence, `truncate-resume seq ${name}@${cut}`)
    assert.equal(resumed.lastCursor, expected.lastCursor, `truncate-resume cursor ${name}@${cut}`)
    assert.ok(resumed.skipped >= expected.skipped, `truncate-resume skipped ${name}@${cut}`)
    if (resumed.state === "withdrawn") checkWithdrawn(resumed)
    truncateResumeCuts++
  }
}

// 5. Seeded random multi-chunk splits across all recorded cases.
let seed = 0x517cc1b7
const nextRand = () => {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
  return seed
}
const caseEntries = Object.entries(cases).map(([name, options]) => ({
  name,
  options,
  bytes: readBytes(name + ".ndjson"),
  expected: JSON.parse(readText(name + ".expected.json")),
}))
const RANDOM_MULTI_CUTS = 2000
for (let i = 0; i < RANDOM_MULTI_CUTS; i++) {
  const entry = caseEntries[nextRand() % caseEntries.length]
  const n = entry.bytes.byteLength
  const cuts = 1 + (nextRand() % 8)
  const points = [0, n]
  for (let c = 0; c < cuts; c++) points.push(nextRand() % (n + 1))
  points.sort((a, b) => a - b)
  const chunks = []
  for (let k = 0; k + 1 < points.length; k++) {
    chunks.push(entry.bytes.subarray(points[k], points[k + 1]))
  }
  const turn = await readReplyBytes(chunks, entry.options)
  assert.deepEqual(summary(turn), entry.expected, `random-cut #${i} ${entry.name}`)
}

// Check the draft before done replaces it, including the saved prefix on resume.
assert.equal(readReply(parseCompleteLines("resume").slice(0, 1), cases.resume).text, "The tide is low.")
assert.equal(readReply(parseCompleteLines("repeated").slice(0, -1)).text, "Tap twice.")
const draft = readReply(parseCompleteLines("withdrawal").slice(0, -1), { stopped: true })
assert.ok(draft.text && draft.status && draft.attempt && draft.surface)
assert.equal(draft.state, "unfinished")
assert.deepEqual(parseCompleteLines("resume-withdrawn"), parseCompleteLines("withdrawal").slice(-1))
assert.deepEqual(readReply(parseCompleteLines("resume-withdrawn"), { resume: draft }), readReply(parseCompleteLines("withdrawal")))
assert.equal(readReply(parseCompleteLines("bad-optional")).attempt, 1)
assert.equal(readReply(parseCompleteLines("surface")).surface.type, "surface.completed")

// Check invalid fields on parsed lines and byte streams.
const enc = new TextEncoder()
const first = { type: "text", sequence: 1, cursor: 10, delta: "A" }
const next = { type: "unknown", sequence: 2, cursor: 20 }
for (const bad of [
  { type: "" }, { sequence: 0 }, { sequence: 1.5 }, { sequence: true }, { sequence: false },
  { cursor: undefined }, { cursor: 10 }, { cursor: 9 }, { cursor: "20" }, { cursor: true },
  { cursor: 2 ** 53 }, { sequence: 2 ** 53 },
  { type: "status", text: false }, { type: "text" }, { type: "done", data: { text: 1 } },
  { type: "done", data: [] },
  { type: "error", error: null }, { type: "error", error: "Failed", code: 1 },
  { type: "error", error: "Failed", code: null },
  // Both cursor regression and sequence gap: cursor check comes first and throws.
  { sequence: 4, cursor: 10 },
]) {
  assert.throws(() => readReply([first, { ...next, ...bad }]), TypeError)
  const payload = enc.encode(JSON.stringify(first) + "\n" + JSON.stringify({ ...next, ...bad }) + "\n")
  await assert.rejects(() => readReplyBytes([payload]), TypeError)
}

// Repeat with old cursor and broken payload is still a repeat (skipped).
const repeatBroken = readReply([
  first,
  { type: "text", sequence: 1, cursor: 1, delta: 12345 },
])
assert.deepEqual([repeatBroken.lastSequence, repeatBroken.lastCursor, repeatBroken.skipped, repeatBroken.text], [1, 10, 1, "A"])

// Unknown event advances position and increments skipped; gap leaves both unchanged.
const skipped = readReply([first, next])
assert.deepEqual([skipped.lastSequence, skipped.lastCursor, skipped.skipped], [2, 20, 1])
const gapped = readReply([first, { ...next, sequence: 3 }])
assert.deepEqual([gapped.state, gapped.lastSequence, gapped.lastCursor, gapped.skipped], ["needs-resume", 1, 10, 0])

// Withdrawal arriving over a gap is still a gap, not withdrawn.
const withdrawnOverGap = readReply([
  first,
  { type: "error", sequence: 3, cursor: 30, error: "Removed", code: "reply-withdrawn" },
])
assert.deepEqual([withdrawnOverGap.state, withdrawnOverGap.text, withdrawnOverGap.lastSequence, withdrawnOverGap.skipped], ["needs-resume", "A", 1, 0])

// Post-terminal trailing lines (even invalid UTF-8 / invalid JSON / oversized) are never decoded.
for (const name of ["plain", "error", "withdrawal"]) {
  const events = parseCompleteLines(name)
  const ended = readReply(events)
  assert.deepEqual(readReply([...events, null]), ended)
  assert.deepEqual(readReply(events.slice(-1), { resume: ended }), ended)
  const raw = readBytes(name + ".ndjson")
  const withBadTail = new Uint8Array(raw.byteLength + 4)
  withBadTail.set(raw)
  withBadTail.set([0xff, 0xfe, 0x80, 0x0a], raw.byteLength)
  assert.deepEqual(summary(await readReplyBytes([withBadTail])), summary(ended))
  // Saved terminal turn returns immediately without reading chunks.
  let touched = false
  const untouched = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          touched = true
          throw new Error("should not read")
        },
      }
    },
  }
  assert.equal(await readReplyBytes(untouched, { resume: ended }), ended)
  assert.equal(touched, false)
}

// Strict UTF-8 validation, BOM, blank lines, and maxLineBytes boundaries.
await assert.rejects(() => readReplyBytes([new Uint8Array([0xff, 0xfe, 0x0a])]), TypeError)
// Mid-emoji partial tail without LF at EOF is discarded cleanly as needs-resume.
const halfEmojiTail = new Uint8Array([
  ...enc.encode('{"type":"text","sequence":1,"cursor":10,"delta":"Hi"}\n{"type":"text","sequence":2,"cursor":20,"delta":"'),
  0xf0, 0x9f,
])
assert.deepEqual(summary(await readReplyBytes([halfEmojiTail])), {
  state: "needs-resume", text: "Hi", lastSequence: 1, lastCursor: 10, skipped: 0,
})
// Single BOM per line is stripped; double BOM fails JSON parse.
const oneBom = new Uint8Array([
  0xef, 0xbb, 0xbf, ...enc.encode('{"type":"done","sequence":1,"cursor":10,"data":{"text":"BOM ok"}}\n'),
])
assert.equal((await readReplyBytes([oneBom])).text, "BOM ok")
const twoBom = new Uint8Array([
  0xef, 0xbb, 0xbf, 0xef, 0xbb, 0xbf, ...enc.encode('{"type":"done","sequence":1,"cursor":10,"data":{"text":"nope"}}\n'),
])
await assert.rejects(() => readReplyBytes([twoBom]), SyntaxError)
// NBSP is not blank.
await assert.rejects(() => readReplyBytes([enc.encode("\u00A0\n")]), SyntaxError)
// Exact maxLineBytes passes; maxLineBytes + 1 fails (with LF and without LF).
const exactLine = enc.encode('{"type":"done","sequence":1,"cursor":10,"data":{"text":"ok"}}\n')
const lineBodyLen = exactLine.byteLength - 1
assert.equal((await readReplyBytes([exactLine], { maxLineBytes: lineBodyLen })).state, "complete")
await assert.rejects(() => readReplyBytes([exactLine], { maxLineBytes: lineBodyLen - 1 }), RangeError)
await assert.rejects(
  () => readReplyBytes([new Uint8Array(lineBodyLen + 1).fill(0x20)], { maxLineBytes: lineBodyLen }),
  RangeError,
)

// Exact float/exponent integers (1.0, 1e1) and huge ignored field (1e400).
const expLine = enc.encode('{"type":"done","sequence":1.0,"cursor":1e1,"extra":1e400,"data":{"text":"ok"}}\n')
assert.deepEqual(summary(await readReplyBytes([expLine])), {
  state: "complete", text: "ok", lastSequence: 1, lastCursor: 10, skipped: 0,
})

// Known JS behavior: lone UTF-16 surrogate escapes join across deltas into one emoji (Swift rejects lone surrogates).
const splitSurrogate = enc.encode(
  '{"type":"text","sequence":1,"cursor":10,"delta":"\\ud83c"}\n' +
  '{"type":"text","sequence":2,"cursor":20,"delta":"\\udf0a"}\n',
)
assert.equal((await readReplyBytes([splitSurrogate])).text, "🌊")

// Dropped source throwing a transport error (even TypeError, as fetch() does) returns needs-resume.
const updates = []
async function* droppingStream() {
  yield enc.encode('{"type":"text","sequence":1,"cursor":10,"delta":"Part 1"}\n{"type":"text","sequence":2')
  throw new TypeError("terminated")
}
const dropped = await readReplyBytes(droppingStream(), { onUpdate: t => updates.push([t.lastSequence, t.text]) })
assert.deepEqual(summary(dropped), { state: "needs-resume", text: "Part 1", lastSequence: 1, lastCursor: 10, skipped: 0 })
assert.deepEqual(updates, [[1, "Part 1"]])

// Withdrawal passes scrubbed turn to onUpdate.
const withdrawUpdates = []
const withdrawnTurn = await readReplyBytes([readBytes("withdrawal.ndjson")], {
  onUpdate: t => withdrawUpdates.push(t),
})
assert.equal(withdrawnTurn.state, "withdrawn")
const lastUpdate = withdrawUpdates.at(-1)
assert.equal(lastUpdate.state, "withdrawn")
assert.equal(lastUpdate.text, "")
checkWithdrawn(lastUpdate)

// onUpdate receives independent snapshots (retaining or mutating them cannot alias or corrupt the reader).
const retained = []
const snapshotLines = enc.encode(
  '{"type":"surface.started","sequence":1,"cursor":10,"data":{"title":"Sky"}}\n' +
  '{"type":"text","sequence":2,"cursor":20,"delta":"A"}\n' +
  '{"type":"text","sequence":3,"cursor":30,"delta":"B"}\n' +
  '{"type":"done","sequence":4,"cursor":40,"data":{"text":"AB!"}}\n',
)
const snapTurn = await readReplyBytes([snapshotLines], {
  onUpdate(t) {
    retained.push({ seq: t.lastSequence, text: t.text, state: t.state, title: t.surface?.data?.title })
    t.lastSequence = 99
    t.text = "corrupted"
    if (t.surface) t.surface.data.title = "mutated"
  },
})
assert.deepEqual(retained, [
  { seq: 1, text: "", state: "needs-resume", title: "Sky" },
  { seq: 2, text: "A", state: "needs-resume", title: "Sky" },
  { seq: 3, text: "AB", state: "needs-resume", title: "Sky" },
  { seq: 4, text: "AB!", state: "complete", title: "Sky" },
])
assert.deepEqual(summary(snapTurn), { state: "complete", text: "AB!", lastSequence: 4, lastCursor: 40, skipped: 0 })
assert.equal(snapTurn.surface.data.title, "Sky")

// Known JS behavior: JSON object keys are UTF-16 code-unit sequences (composed vs decomposed stay 2 keys; Swift normalizes to 1).
const canonKeys = JSON.parse('{"\\u00e9":1,"e\\u0301":2}')
assert.equal(Object.keys(canonKeys).length, 2)

console.log(
  `Checked ${Object.keys(cases).length} chat replies (${singleByteSplits} byte splits, ` +
  `${truncateResumeCuts} truncate-resume cuts, ${RANDOM_MULTI_CUTS} random multi-cuts).`,
)
