import test from "node:test"
import assert from "node:assert/strict"
import { ChatProtocolError } from "./dist/decoder.js"
import { ReplayWindowExpiredError } from "./dist/sequence.js"
import { decodeWireLine, encode } from "./dist/wire.js"
import { splitValue } from "./dist/parts.js"
import { createReplayBuffer } from "./dist/replay.js"
import { createFairSender, parseStreamRequest } from "./dist/sender.js"
import { longRunning, readFrames, readResumableFrames } from "./dist/index.js"

const DEC = new TextDecoder("utf-8", { fatal: true })

function mulberry32(seed) {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

function concatUint8(chunks) {
  let total = 0
  for (const c of chunks) total += c.byteLength
  const out = new Uint8Array(total)
  let off = 0
  for (const c of chunks) {
    out.set(c, off)
    off += c.byteLength
  }
  return out
}

function parseLines(bytes) {
  if (bytes.byteLength === 0) return []
  const text = DEC.decode(bytes)
  assert.equal(text[text.length - 1], "\n")
  return text.slice(0, -1).split("\n").map(line => decodeWireLine(line))
}

test("golden: no new options matches 0.1.0 bytes, frames, cursors, stats, and lazy ReplayEntry semantics", () => {
  const buf = createReplayBuffer({ stream: "chat", maxFrames: 4 })
  assert.equal(buf.size, 0)
  assert.equal(buf.epoch, undefined)
  assert.equal(buf.ended, undefined)
  assert.equal(buf.evictedBefore(), 0)
  assert.deepEqual(buf.latestCursor(), { stream: "chat", afterSequence: 0 })
  assert.deepEqual(buf.replayAfter(0), {
    frames: [],
    encoded: [],
    gap: false,
    earliestSequence: 0,
    latestSequence: 0,
  })

  const payload = { text: "hello 🌍", nested: [1, 2] }
  const e1 = buf.append("one", 10)
  const e2 = buf.append(payload, 20)
  // Mutate caller input BEFORE reading lazy entry.frame / entry.encoded.
  payload.text = "mutated-before-read"
  payload.nested.push(99)

  // Plain object with own, enumerable, remembered properties (lazy getters for objects).
  assert.equal(Object.getPrototypeOf(e1), Object.prototype)
  assert.equal(Object.getPrototypeOf(e2), Object.prototype)
  assert.deepEqual(Object.keys(e1).sort(), ["bytes", "encoded", "frame"])
  assert.deepEqual(Object.keys(e2).sort(), ["bytes", "encoded", "frame"])
  assert.equal(Object.getOwnPropertyDescriptor(e2, "frame").enumerable, true)
  assert.equal(Object.getOwnPropertyDescriptor(e2, "encoded").enumerable, true)

  const expected1 = '{"stream":"chat","sequence":1,"cursor":10,"data":"one"}\n'
  const expected2 = '{"stream":"chat","sequence":2,"cursor":20,"data":{"text":"hello 🌍","nested":[1,2]}}\n'
  assert.equal(DEC.decode(e1.encoded), expected1)
  assert.equal(DEC.decode(e2.encoded), expected2)
  assert.equal(e1.bytes, new TextEncoder().encode(expected1).byteLength)
  assert.equal(e2.bytes, new TextEncoder().encode(expected2).byteLength)
  assert.deepEqual(e1.frame, { stream: "chat", sequence: 1, cursor: 10, data: "one" })
  assert.deepEqual(e2.frame, { stream: "chat", sequence: 2, cursor: 20, data: { text: "hello 🌍", nested: [1, 2] } })
  // Remembered identity on repeated access.
  assert.equal(e2.frame, e2.frame)
  assert.equal(e2.encoded, e2.encoded)

  // Mutating returned entry does not touch the log.
  e2.frame.data.text = "mutated-returned"
  e2.encoded[0] = 0
  assert.equal(DEC.decode(buf.page(0).bytes), expected1 + expected2)
  assert.deepEqual(buf.replayAfter(0).frames[1].data, { text: "hello 🌍", nested: [1, 2] })
  assert.deepEqual(buf.latestCursor(), { stream: "chat", afterSequence: 2, cursor: 20 })
  assert.deepEqual(buf.stats(), {
    stream: "chat",
    size: 2,
    maxFrames: 4,
    bytes: e1.bytes + e2.bytes,
    maxBytes: undefined,
    totalAppended: 2,
    totalEvicted: 0,
    evictedBefore: 0,
    latestSequence: 2,
    peakFrames: 2,
    peakBytes: e1.bytes + e2.bytes,
  })
})

test("R01 a restart with a new epoch refuses old cursors across page, replayAfter, replayOrThrow, and sender", () => {
  const run1 = createReplayBuffer({ stream: "task-1", epoch: "run-1" })
  run1.append("old-1")
  run1.append("old-2")
  run1.append("old-3")
  const savedCursor = run1.latestCursor()
  assert.deepEqual(savedCursor, { stream: "task-1", afterSequence: 3, epoch: "run-1" })
  assert.equal(
    DEC.decode(run1.page(0).bytes),
    '{"stream":"task-1","sequence":1,"epoch":"run-1","data":"old-1"}\n' +
      '{"stream":"task-1","sequence":2,"epoch":"run-1","data":"old-2"}\n' +
      '{"stream":"task-1","sequence":3,"epoch":"run-1","data":"old-3"}\n',
  )

  // Server restarts with a new run identity.
  const run2 = createReplayBuffer({ stream: "task-1", epoch: "run-2" })
  run2.append("new-1")
  run2.append("new-2")
  run2.append("new-3")
  run2.append("new-4")

  const p = run2.page(savedCursor)
  assert.equal(p.gap, true)
  assert.equal(p.reason, "epoch")
  assert.equal(p.bytes.byteLength, 0)
  assert.equal(p.earliestSequence, 1)
  assert.equal(p.latestSequence, 4)

  const r = run2.replayAfter(savedCursor)
  assert.equal(r.gap, true)
  assert.equal(r.reason, "epoch")

  assert.throws(
    () => run2.replayOrThrow(savedCursor),
    err => {
      assert.ok(err instanceof ReplayWindowExpiredError)
      assert.equal(err.reason, "epoch")
      assert.equal(err.epoch, "run-2")
      assert.equal(err.requestedAfterSequence, 3)
      return true
    },
  )

  // Upgrade path: a cursor without an epoch is accepted by a log with an epoch.
  assert.equal(run2.page({ stream: "task-1", afterSequence: 2 }).gap, false)
  assert.equal(run2.page({ stream: "task-1", afterSequence: 2 }).frames, 2)

  // Rollback path: a cursor with an epoch is refused by a log without an epoch.
  const noEpoch = createReplayBuffer({ stream: "task-1" })
  noEpoch.append("a")
  noEpoch.append("b")
  noEpoch.append("c")
  assert.equal(noEpoch.page(savedCursor).gap, true)
  assert.equal(noEpoch.page(savedCursor).reason, "epoch")

  // FairSender refuses old epoch with an expired notice carrying reason:"epoch" and new epoch.
  const sender = createFairSender({ resolve: s => (s === "task-1" ? run2 : undefined) })
  sender.request({ type: "open", stream: "task-1", afterSequence: 3, epoch: "run-1" })
  const noticeBytes = sender.take()
  assert.ok(noticeBytes)
  const [noticeLine] = parseLines(noticeBytes)
  assert.equal(noticeLine.stream, "task-1")
  assert.deepEqual(noticeLine.notice, {
    kind: "expired",
    reason: "epoch",
    requested: 3,
    earliest: 1,
    latest: 4,
    epoch: "run-2",
  })
  assert.equal(sender.stats().streams, 0)
  assert.equal(sender.stats().notices, 1)
  sender.close()
})

test("R14 page() copies raw wire bytes without calling JSON.parse or TextDecoder", () => {
  const buf = createReplayBuffer({ stream: "s", maxFrames: 200, epoch: "e1" })
  for (let i = 0; i < 100; i++) {
    buf.append({ type: "tool.progress", step: i, note: "reading file" })
  }

  const origParse = JSON.parse
  const origDecode = TextDecoder.prototype.decode
  let parseCalls = 0
  let decodeCalls = 0
  JSON.parse = (...args) => {
    parseCalls++
    return origParse.apply(JSON, args)
  }
  TextDecoder.prototype.decode = function (...args) {
    decodeCalls++
    return origDecode.apply(this, args)
  }
  try {
    const p1 = buf.page(0, { maxBytes: 4096 })
    const p2 = buf.page(p1.after, { maxFrames: 25 })
    const p3 = buf.page(p2.after, { through: 90 })
    const p4 = buf.page(p3.after)
    assert.equal(parseCalls, 0)
    assert.equal(decodeCalls, 0)
    assert.equal(p1.frames + p2.frames + p3.frames + p4.frames, 100)
    assert.equal(p1.more, true)
    assert.equal(p3.more, false)
    assert.equal(p4.more, false)
    assert.equal(p4.after, 100)
  } finally {
    JSON.parse = origParse
    TextDecoder.prototype.decode = origDecode
  }
})

test("options: epoch, after (number and Cursor), end(), subscribe(), and truncate()", () => {
  assert.throws(() => createReplayBuffer({ stream: "s", epoch: "bad epoch!" }), { code: "INVALID_OPTIONS" })
  assert.throws(() => createReplayBuffer({ stream: "s", maxFrameBytes: 1023 }), { code: "INVALID_OPTIONS" })
  assert.throws(() => createReplayBuffer({ stream: "s", after: -1 }), { code: "INVALID_OPTIONS" })
  assert.throws(
    () => createReplayBuffer({ stream: "s", epoch: "r2", after: { stream: "s", afterSequence: 5, epoch: "r1" } }),
    { code: "INVALID_OPTIONS" },
  )
  assert.throws(
    () => createReplayBuffer({ stream: "s", after: { stream: "other", afterSequence: 5 } }),
    { code: "INVALID_OPTIONS" },
  )

  const buf = createReplayBuffer({
    stream: "s",
    epoch: "r1",
    after: { stream: "s", afterSequence: 10, cursor: 100, epoch: "r1" },
  })
  assert.equal(buf.size, 0)
  assert.equal(buf.evictedBefore(), 11)
  assert.deepEqual(buf.latestCursor(), { stream: "s", afterSequence: 10, cursor: 100, epoch: "r1" })
  // History at or before after (10) counts as evicted.
  assert.equal(buf.page(9).gap, true)
  assert.equal(buf.page(9).reason, "evicted")
  assert.equal(buf.page(10).gap, false)
  assert.equal(buf.page(10).frames, 0)
  assert.equal(buf.page(11).gap, true)
  assert.equal(buf.page(11).reason, "ahead")

  // Regressing cursor below restored log cursor throws.
  assert.throws(() => buf.append("bad", 99), { code: "INVALID_CURSOR" })

  // Subscribers: throwing listener never breaks append or siblings.
  let callsA = 0
  let callsB = 0
  const unsubA = buf.subscribe(() => {
    callsA++
    throw new Error("boom")
  })
  const unsubB = buf.subscribe(() => {
    callsB++
  })

  const e11 = buf.append("a", 110)
  assert.equal(e11.frame.sequence, 11)
  assert.equal(e11.frame.cursor, 110)
  assert.equal(e11.frame.epoch, "r1")
  assert.equal(callsA, 1)
  assert.equal(callsB, 1)
  unsubA()

  buf.append("b", 120)
  const eEnd = buf.end("done", "completed", 130)
  assert.equal(callsA, 1)
  assert.equal(callsB, 3)
  assert.equal(buf.ended, "completed")
  assert.equal(eEnd.frame.end, "completed")
  assert.equal(eEnd.frame.sequence, 13)
  unsubB()

  // Nothing after end.
  assert.throws(() => buf.append("late"), { code: "STREAM_ENDED" })
  assert.throws(() => buf.end("late", "failed"), { code: "STREAM_ENDED" })

  // Ended log repeats the last line on page(latest), while replayAfter returns empty.
  assert.equal(buf.replayAfter(13).frames.length, 0)
  const repeated = buf.page(13)
  assert.equal(repeated.gap, false)
  assert.equal(repeated.frames, 1)
  assert.equal(repeated.after, 13)
  assert.equal(repeated.more, false)
  assert.equal(DEC.decode(repeated.bytes), DEC.decode(eEnd.encoded))

  // Truncate evicts up to through, clamped at latestSequence, and ended line still repeats at latest.
  assert.equal(buf.truncate(11), 1)
  assert.equal(buf.evictedBefore(), 12)
  assert.equal(buf.page(10).gap, true)
  assert.equal(buf.page(10).reason, "evicted")
  assert.equal(buf.page(11).frames, 2)
  assert.equal(buf.truncate(999), 2)
  assert.equal(buf.size, 0)
  assert.equal(buf.evictedBefore(), 14)
  assert.equal(buf.page(13).frames, 1)
  assert.equal(DEC.decode(buf.page(13).bytes), DEC.decode(eEnd.encoded))
})

test("parts: random JSON with emoji, lone surrogates, quotes, controls, and boundary sizes 1023..1026", () => {
  const rand = mulberry32(42)
  const alphabet = [
    "a",
    "Z",
    '"',
    "\\",
    "\n",
    "\r",
    "\t",
    "\b",
    "\f",
    "\u0000",
    "\u001f",
    "雨",
    "🌍",
    "🚀",
    "👨‍👩‍👧‍👦",
    "\uD800",
    "\uDFFF",
    "é",
  ]

  // 1. Direct splitValue property checks across 100 random strings and limits.
  for (let t = 0; t < 100; t++) {
    const len = 300 + Math.floor(rand() * 2500)
    let raw = ""
    for (let i = 0; i < len; i++) {
      raw += alphabet[Math.floor(rand() * alphabet.length)]
    }
    const limit = 1024 + Math.floor(rand() * 256)
    const lines = splitValue(raw, limit, (part, parts, text) =>
      new TextEncoder().encode(
        `{"stream":"s","sequence":${part},"epoch":"r1","part":${part},"parts":${parts},"text":${JSON.stringify(text)}}\n`,
      ),
    )
    assert.ok(lines.length >= 2)
    let joined = ""
    for (let i = 0; i < lines.length; i++) {
      assert.ok(lines[i].byteLength <= limit, `part ${i + 1} byteLength ${lines[i].byteLength} > ${limit}`)
      const decoded = decodeWireLine(DEC.decode(lines[i].subarray(0, -1)))
      assert.equal(decoded.part, i + 1)
      assert.equal(decoded.parts, lines.length)
      // Verify no part split a surrogate pair by checking UTF-16 boundary directly.
      const piece = decoded.data
      if (i > 0) {
        const prevChar = joined.charCodeAt(joined.length - 1)
        const nextChar = piece.charCodeAt(0)
        assert.ok(
          !(prevChar >= 0xd800 && prevChar <= 0xdbff && nextChar >= 0xdc00 && nextChar <= 0xdfff),
          "cut split a surrogate pair",
        )
      }
      joined += piece
    }
    assert.equal(joined, raw)
  }

  // 2. Boundary sizes around maxFrameBytes = 1024 (line lengths 1023, 1024, 1025, 1026).
  for (const targetLineBytes of [1023, 1024, 1025, 1026]) {
    const buf = createReplayBuffer({ stream: "b", epoch: "e1", maxFrameBytes: 1024 })
    const emptyLen = new TextEncoder().encode('{"stream":"b","sequence":1,"epoch":"e1","data":""}\n').byteLength
    const payload = "x".repeat(targetLineBytes - emptyLen)
    const entry = buf.append(payload)
    const page = buf.page(0)
    const decoded = parseLines(page.bytes)
    if (targetLineBytes <= 1024) {
      assert.equal(decoded.length, 1)
      assert.equal(decoded[0].part, undefined)
      assert.equal(page.bytes.byteLength, targetLineBytes)
    } else {
      assert.ok(decoded.length >= 2)
      for (const rawLine of DEC.decode(page.bytes).slice(0, -1).split("\n")) {
        assert.ok(new TextEncoder().encode(rawLine + "\n").byteLength <= 1024)
      }
      assert.equal(JSON.parse(decoded.map(d => d.data).join("")), payload)
    }
    assert.equal(entry.frame.data, payload)
    assert.equal(entry.frame.sequence, decoded[decoded.length - 1].sequence)
    assert.deepEqual(entry.encoded, page.bytes)
    assert.equal(entry.bytes, page.bytes.byteLength)
  }

  // 3. Parts with cursor, end, truncate boundary, eviction of whole split value, and oversize rejection.
  const buf = createReplayBuffer({ stream: "p", epoch: "r1", maxFrames: 10, maxFrameBytes: 1024 })
  buf.append("small-1", 10)
  const bigObj = { rows: Array.from({ length: 60 }, (_, i) => ({ i, text: `row-${i}-🌍-"q"-\t` })) }
  const bigEntry = buf.append(bigObj, 50)
  const partCount = buf.size - 1
  assert.ok(partCount >= 3 && partCount <= 8)
  assert.deepEqual(bigEntry.frame.data, bigObj)
  assert.equal(bigEntry.frame.cursor, 50)
  assert.equal(bigEntry.frame.sequence, 1 + partCount)

  // Only the last part carries cursor.
  const lines = parseLines(buf.page(1).bytes)
  assert.equal(lines.length, partCount)
  for (let i = 0; i < lines.length; i++) {
    assert.equal(lines[i].part, i + 1)
    assert.equal(lines[i].parts, partCount)
    if (i < lines.length - 1) assert.equal(lines[i].cursor, undefined)
    else assert.equal(lines[i].cursor, 50)
  }

  // Truncating inside the multi-part value stops before it (only evicts seq 1).
  assert.equal(buf.truncate(2), 1)
  assert.equal(buf.evictedBefore(), 2)
  assert.equal(buf.truncate(1 + partCount - 1), 0)
  assert.equal(buf.evictedBefore(), 2)

  // Appending a value whose parts exceed maxFrames fails atomically with FRAME_BYTE_LIMIT.
  const beforeStats = buf.stats()
  assert.throws(() => buf.append("z".repeat(20_000)), { code: "FRAME_BYTE_LIMIT" })
  assert.deepEqual(buf.stats(), beforeStats)

  // End with a multi-part value: page(latest) repeats only its last part.
  const endObj = { final: "e".repeat(2500) }
  const endEntry = buf.end(endObj, "completed", 200)
  assert.equal(buf.ended, "completed")
  assert.deepEqual(endEntry.frame.data, endObj)
  assert.equal(endEntry.frame.end, "completed")
  const endRepeat = buf.page(buf.stats().latestSequence)
  assert.equal(endRepeat.frames, 1)
  const [lastPart] = parseLines(endRepeat.bytes)
  assert.equal(lastPart.part, lastPart.parts)
  assert.equal(lastPart.end, "completed")
  assert.equal(lastPart.cursor, 200)
})

test("restore: cut stored bytes at every offset of a 40-line log (single lines, emoji, and parts)", () => {
  const src = createReplayBuffer({ stream: "rec", epoch: "e1", maxFrames: 200, maxFrameBytes: 1024 })
  for (let i = 0; i < 30; i++) {
    if (i === 10 || i === 22) {
      // Multi-part value (~3 parts each).
      src.append({ id: i, text: `part-payload-${i}-🌍-`.repeat(120) }, (i + 1) * 100)
    } else {
      src.append({ id: i, note: `line-${i}-雨-🌍` }, (i + 1) * 100)
    }
  }
  while (src.size < 39) src.append({ pad: src.size }, (src.size + 1) * 100)
  src.end({ done: true }, "completed", 99_999)
  const totalLines = src.size
  assert.ok(totalLines >= 40)

  const stored = src.page(0).bytes
  const fullLines = parseLines(stored)
  assert.equal(fullLines.length, totalLines)

  // Compute every exact valid prefix boundary (end of a complete value, i.e., after single frame or final part).
  const validBoundaries = new Map() // byteOffset -> lineCount
  let off = 0
  let lineIdx = 0
  validBoundaries.set(0, 0)
  while (off < stored.byteLength) {
    const lf = stored.indexOf(10, off)
    const f = fullLines[lineIdx]
    off = lf + 1
    lineIdx++
    if (f.part === undefined || f.part === f.parts) {
      validBoundaries.set(off, lineIdx)
    }
  }

  let lastValidByte = 0
  let lastValidCount = 0
  for (let cut = 0; cut <= stored.byteLength; cut++) {
    if (validBoundaries.has(cut)) {
      lastValidByte = cut
      lastValidCount = validBoundaries.get(cut)
    }
    const dst = createReplayBuffer({ stream: "rec", epoch: "e1", maxFrames: 200, maxFrameBytes: 1024 })
    const res = dst.restore(stored.subarray(0, cut))
    assert.equal(res.frames, lastValidCount, `cut=${cut}: expected ${lastValidCount} frames, got ${res.frames}`)
    assert.equal(res.droppedBytes, cut - lastValidByte, `cut=${cut}: droppedBytes mismatch`)
    assert.equal(dst.size, lastValidCount)
    assert.deepEqual(dst.page(0).bytes, stored.subarray(0, lastValidByte))
    assert.equal(dst.ended, cut === stored.byteLength ? "completed" : undefined)
  }

  // Error cases: all or nothing (buffer remains empty).
  const badCases = [
    ["wrong stream", new TextEncoder().encode('{"stream":"other","sequence":1,"epoch":"e1","data":"x"}\n'), "WRONG_STREAM"],
    ["wrong epoch", new TextEncoder().encode('{"stream":"rec","sequence":1,"epoch":"e2","data":"x"}\n'), "INVALID_FRAME"],
    ["missing epoch", new TextEncoder().encode('{"stream":"rec","sequence":1,"data":"x"}\n'), "INVALID_FRAME"],
    [
      "sequence gap",
      new TextEncoder().encode(
        '{"stream":"rec","sequence":1,"epoch":"e1","data":"a"}\n{"stream":"rec","sequence":3,"epoch":"e1","data":"b"}\n',
      ),
      "SEQUENCE_GAP",
    ],
    [
      "duplicate sequence",
      new TextEncoder().encode(
        '{"stream":"rec","sequence":1,"epoch":"e1","data":"a"}\n{"stream":"rec","sequence":1,"epoch":"e1","data":"b"}\n',
      ),
      "SEQUENCE_GAP",
    ],
    [
      "frame after end",
      new TextEncoder().encode(
        '{"stream":"rec","sequence":1,"epoch":"e1","end":"completed","data":"a"}\n{"stream":"rec","sequence":2,"epoch":"e1","data":"b"}\n',
      ),
      "STREAM_ENDED",
    ],
    [
      "notice line",
      new TextEncoder().encode('{"stream":"rec","notice":"expired","requested":0,"earliest":1,"latest":2}\n'),
      "INVALID_FRAME",
    ],
    ["bad utf8", new Uint8Array([0xff, 0xfe, 10]), "INVALID_UTF8"],
    ["bad json", new TextEncoder().encode("{broken\n"), "INVALID_JSON"],
    [
      "orphan part 2",
      new TextEncoder().encode('{"stream":"rec","sequence":1,"epoch":"e1","part":2,"parts":2,"text":"\\"x\\""}\n'),
      "INVALID_FRAME",
    ],
  ]
  for (const [label, badBytes, code] of badCases) {
    const empty = createReplayBuffer({ stream: "rec", epoch: "e1", maxFrames: 200 })
    assert.throws(() => empty.restore(badBytes), { code }, label)
    assert.equal(empty.size, 0, `${label}: mutated on error`)
    assert.equal(empty.stats().totalAppended, 0, `${label}: totalAppended mutated`)
    assert.equal(empty.ended, undefined, `${label}: ended mutated`)
  }

  // Restoring into a non-empty buffer throws INVALID_OPTIONS.
  const nonEmpty = createReplayBuffer({ stream: "rec", epoch: "e1" })
  nonEmpty.append("a")
  assert.throws(() => nonEmpty.restore(stored), { code: "INVALID_OPTIONS" })

  // Restoring with limits evicts oldest lines while preserving tail.
  const small = createReplayBuffer({ stream: "rec", epoch: "e1", maxFrames: 15 })
  const smallRes = small.restore(stored)
  assert.equal(smallRes.frames, totalLines)
  assert.equal(smallRes.droppedBytes, 0)
  assert.ok(small.size <= 15 && small.size >= 1)
  assert.equal(small.stats().latestSequence, totalLines)
  assert.equal(small.ended, "completed")
})

test("model: 50,000 seeded operations against a plain array oracle", () => {
  const rand = mulberry32(20261223)

  function makeScenario() {
    const maxFrames = 8 + Math.floor(rand() * 40)
    const useMaxBytes = rand() < 0.6
    const maxBytes = useMaxBytes ? 600 + Math.floor(rand() * 2000) : undefined
    const useEpoch = rand() < 0.5
    const epoch = useEpoch ? `ep-${Math.floor(rand() * 100)}` : undefined
    const useAfter = rand() < 0.3
    const after = useAfter ? Math.floor(rand() * 50) : 0
    const buf = createReplayBuffer({
      stream: "m",
      maxFrames,
      ...(maxBytes !== undefined && { maxBytes }),
      ...(epoch !== undefined && { epoch }),
      ...(useAfter && { after }),
    })
    return {
      buf,
      maxFrames,
      maxBytes,
      epoch,
      after,
      // Plain array model: retained entries `{ seq, bytes }`.
      entries: [],
      latestSeq: after,
      evictedThrough: after,
      ended: undefined,
      endedLine: undefined,
      totalBytes: 0,
    }
  }

  let s = makeScenario()

  function modelEvictOne() {
    const removed = s.entries.shift()
    s.totalBytes -= removed.bytes.byteLength
    s.evictedThrough++
  }

  for (let op = 0; op < 50_000; op++) {
    const r = rand()

    if (r < 0.48 && s.ended === undefined) {
      // append (or end with small probability)
      const doEnd = rand() < 0.04
      const payload =
        rand() < 0.5
          ? `msg-${op}-${"x".repeat(Math.floor(rand() * 60))}`
          : { i: op, v: Math.floor(rand() * 1000) }
      const endKind = doEnd ? ["completed", "failed", "cancelled"][Math.floor(rand() * 3)] : undefined

      // Compute expected bytes to check maxBytes limit.
      const nextSeq = s.latestSeq + 1
      let lineStr = `{"stream":"m","sequence":${nextSeq}`
      if (s.epoch !== undefined) lineStr += `,"epoch":"${s.epoch}"`
      if (endKind !== undefined) lineStr += `,"end":"${endKind}"`
      lineStr += `,"data":${JSON.stringify(payload)}}\n`
      const expectedBytes = new TextEncoder().encode(lineStr)

      if (s.maxBytes !== undefined && expectedBytes.byteLength > s.maxBytes) {
        assert.throws(() => (doEnd ? s.buf.end(payload, endKind) : s.buf.append(payload)), {
          code: "FRAME_BYTE_LIMIT",
        })
      } else {
        const entry = doEnd ? s.buf.end(payload, endKind) : s.buf.append(payload)
        assert.equal(entry.bytes, expectedBytes.byteLength)
        if (s.entries.length === s.maxFrames) modelEvictOne()
        while (s.maxBytes !== undefined && s.entries.length > 0 && s.totalBytes + expectedBytes.byteLength > s.maxBytes) {
          modelEvictOne()
        }
        s.entries.push({ seq: nextSeq, bytes: expectedBytes })
        s.totalBytes += expectedBytes.byteLength
        s.latestSeq = nextSeq
        if (endKind !== undefined) {
          s.ended = endKind
          s.endedLine = expectedBytes
        }
      }
    } else if (r < 0.80) {
      // page with random limits
      const pos =
        rand() < 0.15
          ? s.latestSeq + 1 + Math.floor(rand() * 5)
          : rand() < 0.2
            ? Math.max(0, s.evictedThrough - 1 - Math.floor(rand() * 5))
            : s.evictedThrough + Math.floor(rand() * (s.entries.length + 1))

      const limits = {}
      if (rand() < 0.5) limits.maxBytes = 1 + Math.floor(rand() * 500)
      if (rand() < 0.5) limits.maxFrames = 1 + Math.floor(rand() * 12)
      if (rand() < 0.5) limits.through = Math.max(0, pos + Math.floor(rand() * 15) - 2)
      const useLimits = Object.keys(limits).length > 0

      const p = s.buf.page(pos, useLimits ? limits : undefined)
      const expectedEarliest = s.entries.length === 0 ? 0 : s.evictedThrough + 1

      if (s.latestSeq === 0 && pos > 0) {
        assert.equal(p.gap, true)
        assert.equal(p.reason, "ahead")
      } else if (pos > s.latestSeq) {
        assert.equal(p.gap, true)
        assert.equal(p.reason, "ahead")
      } else if (s.evictedThrough > 0 && pos < s.evictedThrough) {
        assert.equal(p.gap, true)
        assert.equal(p.reason, "evicted")
      } else if (pos === s.latestSeq) {
        assert.equal(p.gap, false)
        if (s.endedLine !== undefined && (limits.through === undefined || limits.through >= s.latestSeq)) {
          assert.equal(p.frames, 1)
          assert.equal(p.after, s.latestSeq)
          assert.deepEqual(p.bytes, s.endedLine)
        } else {
          assert.equal(p.frames, 0)
          assert.equal(p.bytes.byteLength, 0)
        }
      } else {
        assert.equal(p.gap, false)
        const limitSeq = limits.through !== undefined ? Math.min(s.latestSeq, limits.through) : s.latestSeq
        if (limitSeq <= pos) {
          assert.equal(p.frames, 0)
          assert.equal(p.bytes.byteLength, 0)
          assert.equal(p.more, false)
        } else {
          const startOff = pos - s.evictedThrough
          const avail = limitSeq - pos
          const maxCount = limits.maxFrames !== undefined ? Math.min(avail, limits.maxFrames) : avail
          const chosen = [s.entries[startOff].bytes]
          let total = chosen[0].byteLength
          for (let i = 1; i < maxCount; i++) {
            const b = s.entries[startOff + i].bytes
            if (limits.maxBytes !== undefined && total + b.byteLength > limits.maxBytes) break
            chosen.push(b)
            total += b.byteLength
          }
          assert.equal(p.frames, chosen.length)
          assert.equal(p.after, pos + chosen.length)
          assert.equal(p.more, pos + chosen.length < limitSeq)
          assert.deepEqual(p.bytes, concatUint8(chosen))
        }
      }
      assert.equal(p.earliestSequence, expectedEarliest)
      assert.equal(p.latestSequence, s.latestSeq)

      // Periodically verify full page equals replayAfter().encoded joined.
      if (op % 50 === 0) {
        const rep = s.buf.replayAfter(s.evictedThrough)
        assert.equal(rep.gap, false)
        const fullPage = s.buf.page(s.evictedThrough)
        if (s.entries.length > 0) {
          assert.deepEqual(fullPage.bytes, concatUint8(rep.encoded))
        }
      }
    } else if (r < 0.92) {
      // truncate
      const target = Math.max(0, s.evictedThrough + Math.floor(rand() * (s.entries.length + 5)) - 2)
      const expectedLim = Math.min(target, s.latestSeq)
      const expectedCount = expectedLim > s.evictedThrough ? expectedLim - s.evictedThrough : 0
      const got = s.buf.truncate(target)
      assert.equal(got, expectedCount)
      for (let i = 0; i < expectedCount; i++) modelEvictOne()
    } else if (r < 0.97 && s.entries.length > 0) {
      // restore into a fresh buffer and continue from it
      const snapshot = concatUint8(s.entries.map(e => e.bytes))
      const fresh = createReplayBuffer({
        stream: "m",
        maxFrames: s.maxFrames,
        ...(s.maxBytes !== undefined && { maxBytes: s.maxBytes }),
        ...(s.epoch !== undefined && { epoch: s.epoch }),
      })
      const rr = fresh.restore(snapshot)
      assert.equal(rr.frames, s.entries.length)
      assert.equal(rr.droppedBytes, 0)
      assert.equal(fresh.size, s.entries.length)
      assert.equal(fresh.ended, s.ended)
      assert.deepEqual(fresh.page(s.evictedThrough).bytes, snapshot)
      s.buf = fresh
    } else {
      // start a fresh scenario (tests many parameter combinations across 50k ops)
      s = makeScenario()
    }

    // Core invariants after every single operation.
    assert.equal(s.buf.size, s.entries.length)
    assert.equal(s.buf.stats().bytes, s.totalBytes)
    assert.equal(s.buf.stats().latestSequence, s.latestSeq)
    assert.equal(s.buf.evictedBefore(), s.evictedThrough === 0 ? 0 : s.evictedThrough + 1)
    assert.equal(s.buf.ended, s.ended)
  }
})

test("parseStreamRequest validates untrusted JSON without echoing input in error messages", () => {
  assert.deepEqual(
    parseStreamRequest({
      type: "open",
      stream: "task-1",
      afterSequence: 5,
      cursor: 50,
      epoch: "run_1:2",
      through: 69,
      priority: "interactive",
      extra: "dropped",
    }),
    {
      type: "open",
      stream: "task-1",
      afterSequence: 5,
      cursor: 50,
      epoch: "run_1:2",
      through: 69,
      priority: "interactive",
    },
  )
  assert.deepEqual(parseStreamRequest({ type: "window", stream: "a".repeat(1024), through: 0 }), {
    type: "window",
    stream: "a".repeat(1024),
    through: 0,
  })
  assert.deepEqual(parseStreamRequest({ type: "detach", stream: "s" }), { type: "detach", stream: "s" })
  assert.deepEqual(parseStreamRequest({ type: "cancel", stream: "s" }), { type: "cancel", stream: "s" })

  const secret = "TOP_SECRET_VALUE_98765"
  const badInputs = [
    null,
    [],
    "open",
    { type: "open", stream: "", afterSequence: 0 },
    { type: "open", stream: "a".repeat(1025), afterSequence: 0 },
    { type: "open", stream: secret, afterSequence: -1 },
    { type: "open", stream: secret, afterSequence: 1.5 },
    { type: "open", stream: secret, afterSequence: 0, cursor: 1 },
    { type: "open", stream: secret, afterSequence: 1, cursor: 0 },
    { type: "open", stream: secret, afterSequence: 1, epoch: `${secret} bad!` },
    { type: "open", stream: secret, afterSequence: 1, through: -5 },
    { type: "open", stream: secret, afterSequence: 1, priority: secret },
    { type: "window", stream: secret, through: "10" },
    { type: secret, stream: secret },
  ]
  for (const bad of badInputs) {
    assert.throws(
      () => parseStreamRequest(bad),
      err => {
        assert.ok(err instanceof ChatProtocolError)
        assert.equal(err.code, "INVALID_FRAME")
        assert.ok(!err.message.includes(secret), `error message leaked input: ${err.message}`)
        return true
      },
    )
  }
})

test("FairSender: 97 live, 1 stopped, 1 with 5.8 MB value, 1 interactive — zero blocking and <= 65,536 B wait", () => {
  const logs = new Map()
  for (let i = 0; i < 97; i++) logs.set(`live-${i}`, createReplayBuffer({ stream: `live-${i}`, maxFrames: 200 }))
  const stopped = createReplayBuffer({ stream: "stopped", maxFrames: 2000 })
  const huge = createReplayBuffer({ stream: "huge", maxFrames: 2000, maxFrameBytes: 16_384 })
  const chat = createReplayBuffer({ stream: "chat", maxFrames: 200 })
  logs.set("stopped", stopped)
  logs.set("huge", huge)
  logs.set("chat", chat)

  const sender = createFairSender({ resolve: s => logs.get(s), pageBytes: 32_768 })
  for (let i = 0; i < 97; i++) {
    sender.request({ type: "open", stream: `live-${i}`, afterSequence: 0, priority: "normal" })
  }
  // Stopped stream opens with a small window (5 frames) and never opens more until later.
  sender.request({ type: "open", stream: "stopped", afterSequence: 0, through: 5, priority: "normal" })
  sender.request({ type: "open", stream: "huge", afterSequence: 0, priority: "background" })
  sender.request({ type: "open", stream: "chat", afterSequence: 0, priority: "interactive" })

  // Append a ~5.8 MB table to `huge`.
  const rows = Array.from({ length: 60_000 }, (_, i) => ({
    id: i,
    name: `row ${i}`,
    value: i * 1.5,
    note: "a cell of a table that the tool returned",
  }))
  const hugeEntry = huge.append(rows)
  assert.ok(hugeEntry.bytes > 5_800_000)

  // Append 20 events to every live stream and 50 events to stopped.
  for (let k = 0; k < 20; k++) {
    for (let i = 0; i < 97; i++) logs.get(`live-${i}`).append(`live-${i}-${k}`)
  }
  for (let k = 0; k < 50; k++) stopped.append(`stopped-${k}`)

  // Take 5 pages so huge is mid-transfer, then append an interactive chat event and measure bytes before chat arrives.
  const delivered = new Map()
  const record = chunk => {
    for (const f of parseLines(chunk)) {
      const list = delivered.get(f.stream) ?? []
      list.push(f)
      delivered.set(f.stream, list)
    }
  }

  for (let i = 0; i < 5; i++) record(sender.take())

  chat.append("instant-reply")
  let bytesBeforeChat = 0
  let sawChat = false
  for (let guard = 0; guard < 100 && !sawChat; guard++) {
    const chunk = sender.take()
    assert.ok(chunk)
    const frames = parseLines(chunk)
    if (frames.some(f => f.stream === "chat")) {
      sawChat = true
    } else {
      bytesBeforeChat += chunk.byteLength
    }
    record(chunk)
  }
  assert.equal(sawChat, true)
  assert.ok(bytesBeforeChat <= 65_536, `chat waited ${bytesBeforeChat} bytes (> 65536)`)

  // Drain all remaining ready work while `stopped` stays at through=5.
  let chunk
  while ((chunk = sender.take()) !== undefined) record(chunk)

  // Every live stream received 100% of its 20 events.
  for (let i = 0; i < 97; i++) {
    assert.equal(delivered.get(`live-${i}`)?.length, 20)
  }
  // Stopped stream sent only 5 and is now counted as blocked.
  assert.equal(delivered.get("stopped")?.length, 5)
  assert.equal(sender.stats().blocked, 1)
  assert.equal(sender.stats().heldBytes, 0)

  // Open window for stopped stream -> receives remaining 45 events with 0 lost.
  sender.request({ type: "window", stream: "stopped", through: 50 })
  while ((chunk = sender.take()) !== undefined) record(chunk)
  assert.equal(delivered.get("stopped")?.length, 50)
  assert.equal(sender.stats().blocked, 0)

  // Verify huge stream parts reassemble to exact 60,000 rows.
  const hugeParts = delivered.get("huge")
  assert.ok(hugeParts.length > 300)
  const rebuilt = JSON.parse(hugeParts.map(p => p.data).join(""))
  assert.equal(rebuilt.length, 60_000)
  assert.deepEqual(rebuilt[59_999], rows[59_999])

  sender.close()
})

test("FairSender: anti-starvation with 8 busy interactive streams, window idempotence, open backwards, cancel, expired, refused", () => {
  const logs = new Map()
  for (let i = 0; i < 8; i++) {
    const l = createReplayBuffer({ stream: `int-${i}`, maxFrames: 200 })
    for (let k = 0; k < 50; k++) l.append("x".repeat(1000))
    logs.set(`int-${i}`, l)
  }
  const normal = createReplayBuffer({ stream: "norm", maxFrames: 200 })
  const bg = createReplayBuffer({ stream: "bg", maxFrames: 200 })
  for (let k = 0; k < 20; k++) {
    normal.append(`n-${k}`)
    bg.append(`b-${k}`)
  }
  logs.set("norm", normal)
  logs.set("bg", bg)

  const cancelled = []
  const sender = createFairSender({
    resolve: s => logs.get(s),
    onCancel: s => cancelled.push(s),
    maxStreams: 10,
    pageBytes: 4096,
  })
  for (let i = 0; i < 8; i++) {
    sender.request({ type: "open", stream: `int-${i}`, afterSequence: 0, priority: "interactive" })
  }
  sender.request({ type: "open", stream: "norm", afterSequence: 0, priority: "normal" })
  sender.request({ type: "open", stream: "bg", afterSequence: 0, priority: "background" })

  // 11th stream hits maxStreams -> refused notice.
  const extra = createReplayBuffer({ stream: "extra" })
  logs.set("extra", extra)
  sender.request({ type: "open", stream: "extra", afterSequence: 0 })
  const [refusedMax] = parseLines(sender.take())
  assert.equal(refusedMax.notice.kind, "refused")
  assert.equal(refusedMax.stream, "extra")

  // Unknown stream -> refused notice.
  sender.request({ type: "open", stream: "missing", afterSequence: 0 })
  const [refusedUnknown] = parseLines(sender.take())
  assert.equal(refusedUnknown.notice.kind, "refused")
  assert.equal(refusedUnknown.stream, "missing")

  // Take 12 turns while all 8 interactive streams remain busy: both normal and background must get a turn!
  const servedStreams = []
  for (let t = 0; t < 12; t++) {
    const frames = parseLines(sender.take())
    servedStreams.push(frames[0].stream)
  }
  assert.ok(servedStreams.includes("norm"), `normal starved: ${servedStreams.join(",")}`)
  assert.ok(servedStreams.includes("bg"), `background starved: ${servedStreams.join(",")}`)

  // Repeated, lost, and late window requests (absolute max semantics).
  const winLog = createReplayBuffer({ stream: "win", maxFrames: 20 })
  for (let i = 1; i <= 10; i++) winLog.append(`w-${i}`)
  logs.set("win", winLog)
  sender.request({ type: "detach", stream: "int-0" })
  sender.request({ type: "open", stream: "win", afterSequence: 0, through: 2, priority: "interactive" })
  // Late smaller window ignored; repeated higher window idempotent.
  sender.request({ type: "window", stream: "win", through: 5 })
  sender.request({ type: "window", stream: "win", through: 3 })
  sender.request({ type: "window", stream: "win", through: 5 })
  // Drain win frames.
  let winFrames = []
  for (let i = 0; i < 40; i++) {
    const c = sender.take()
    if (!c) break
    const parsed = parseLines(c)
    if (parsed[0].stream === "win") winFrames.push(...parsed)
  }
  assert.deepEqual(
    winFrames.map(f => f.sequence),
    [1, 2, 3, 4, 5],
  )

  // Open backwards moves send position backwards.
  sender.request({ type: "open", stream: "win", afterSequence: 2, through: 4, priority: "interactive" })
  const back = []
  for (let i = 0; i < 40; i++) {
    const c = sender.take()
    if (!c) break
    const parsed = parseLines(c)
    if (parsed[0].stream === "win") back.push(...parsed)
  }
  assert.deepEqual(
    back.map(f => f.sequence),
    [3, 4],
  )

  // Cancel forgets stream and calls onCancel only once even if repeated.
  sender.request({ type: "cancel", stream: "win" })
  sender.request({ type: "cancel", stream: "win" })
  assert.deepEqual(cancelled, ["win"])

  // Eviction while slow stream is blocked sends expired notice for that stream only.
  const tiny = createReplayBuffer({ stream: "tiny", maxFrames: 3, epoch: "e9" })
  tiny.append("a")
  tiny.append("b")
  tiny.append("c")
  logs.set("tiny", tiny)
  sender.request({ type: "open", stream: "tiny", afterSequence: 0, through: 0 })
  assert.equal(sender.stats().blocked, 1)
  tiny.append("d") // evicts seq 1 -> pos 0 is now expired!
  const expChunk = sender.take()
  const [expLine] = parseLines(expChunk)
  assert.equal(expLine.stream, "tiny")
  assert.deepEqual(expLine.notice, {
    kind: "expired",
    reason: "evicted",
    requested: 0,
    earliest: 2,
    latest: 4,
    epoch: "e9",
  })

  sender.close()
})

test("FairSender: async iteration, heartbeat, closeWhenDone, double-iterator error, 1,000 consumers, and 0 listeners after close", async () => {
  // 1. Track real listener count via a thin wrapper around subscribe().
  let activeListeners = 0
  const rawLog = createReplayBuffer({ stream: "shared", maxFrames: 100, epoch: "r1" })
  const trackedLog = {
    ...rawLog,
    get size() {
      return rawLog.size
    },
    get epoch() {
      return rawLog.epoch
    },
    get ended() {
      return rawLog.ended
    },
    subscribe(fn) {
      activeListeners++
      const unsub = rawLog.subscribe(fn)
      let done = false
      return () => {
        if (!done) {
          done = true
          activeListeners--
          unsub()
        }
      }
    },
  }

  // 1,000 consumers over one log.
  const senders = Array.from({ length: 1000 }, () => {
    const s = createFairSender({ resolve: name => (name === "shared" ? trackedLog : undefined) })
    s.request({ type: "open", stream: "shared", afterSequence: 0 })
    return s
  })
  assert.equal(activeListeners, 1000)

  rawLog.append("hello-all")
  rawLog.append("world-all")
  for (const s of senders) {
    const p = s.take()
    assert.ok(p)
    assert.equal(parseLines(p).length, 2)
  }
  for (const s of senders) s.close()
  assert.equal(activeListeners, 0)

  // 2. Heartbeat, double-iterator refusal, return() cleanup, and AbortSignal cleanup.
  const ac = new AbortController()
  const hbSender = createFairSender({
    resolve: name => (name === "shared" ? trackedLog : undefined),
    heartbeatMs: 25,
    signal: ac.signal,
  })
  hbSender.request({ type: "open", stream: "shared", afterSequence: 2 })
  assert.equal(activeListeners, 1)

  const it = hbSender[Symbol.asyncIterator]()
  // Second concurrent iterator throws INVALID_OPTIONS.
  assert.throws(() => hbSender[Symbol.asyncIterator](), { code: "INVALID_OPTIONS" })

  const hb = await it.next()
  assert.equal(hb.done, false)
  assert.deepEqual(hb.value, new Uint8Array([10]))

  ac.abort()
  const afterAbort = await it.next()
  assert.equal(afterAbort.done, true)
  assert.equal(activeListeners, 0)

  // 3. closeWhenDone finishes once every opened stream ends and is sent (including ended opened at latest).
  const doneLog = createReplayBuffer({ stream: "done-s", epoch: "r2" })
  doneLog.append("one")
  doneLog.end("two", "completed")

  const s1 = createFairSender({
    resolve: n => (n === "done-s" ? doneLog : undefined),
    closeWhenDone: true,
    heartbeatMs: 0,
  })
  s1.request({ type: "open", stream: "done-s", afterSequence: 0 })
  const received1 = []
  for await (const chunk of s1) received1.push(...parseLines(chunk))
  assert.deepEqual(
    received1.map(f => [f.sequence, f.end]),
    [
      [1, undefined],
      [2, "completed"],
    ],
  )

  // Opening an already-ended log exactly at latestSequence repeats the last frame once, then closes.
  const s2 = createFairSender({
    resolve: n => (n === "done-s" ? doneLog : undefined),
    closeWhenDone: true,
    heartbeatMs: 0,
  })
  s2.request({ type: "open", stream: "done-s", afterSequence: 2 })
  const received2 = []
  for await (const chunk of s2) received2.push(...parseLines(chunk))
  assert.equal(received2.length, 1)
  assert.equal(received2[0].sequence, 2)
  assert.equal(received2[0].end, "completed")

  // Verify stats() has only numbers and heldBytes === 0.
  const st = s2.stats()
  assert.equal(st.heldBytes, 0)
  for (const v of Object.values(st)) assert.equal(typeof v, "number")
})

test("restore() from a Node Buffer copies detached Uint8Arrays immune to caller writes and buffer transfer", () => {
  const src = createReplayBuffer({ stream: "s", epoch: "r1", maxFrames: 200 })
  for (let i = 1; i <= 100; i++) src.append(`event ${i}`)
  const rawBuf = Buffer.from(src.page(0).bytes)

  const dst = createReplayBuffer({ stream: "s", epoch: "r1", maxFrames: 200 })
  const res = dst.restore(rawBuf)
  assert.deepEqual(res, { frames: 100, droppedBytes: 0 })

  // Mutating the caller's read Buffer must not touch restored history.
  rawBuf.fill(0)
  assert.equal(dst.replayAfter(99).frames[0].data, "event 100")

  // A 1-line page must hold only its own backing buffer, not the whole file buffer.
  const p1 = dst.page(0, { maxFrames: 1 })
  assert.equal(p1.bytes.buffer.byteLength, p1.bytes.byteLength)
  assert.equal(Buffer.isBuffer(p1.bytes), false)

  // Mutating or transferring a returned page must not corrupt or detach log history.
  p1.bytes.fill(120)
  assert.equal(dst.replayAfter(0).frames[0].data, "event 1")

  const p2 = dst.page(5, { maxFrames: 1 })
  structuredClone(p2.bytes, { transfer: [p2.bytes.buffer] })
  const full = dst.page(0)
  assert.equal(full.frames, 100)
  assert.equal(parseLines(full.bytes).length, 100)
})

test("append() returns a plain object compatible with spread, assign, JSON, structuredClone, and assignment", () => {
  const plainBuf = createReplayBuffer({ stream: "s" })
  const partsBuf = createReplayBuffer({ stream: "s", maxFrameBytes: 1024 })
  const entries = [
    ["primitive", () => plainBuf.append("hi")],
    ["object", () => plainBuf.append({ text: "hi" })],
    ["parts", () => partsBuf.append({ text: "x".repeat(2500) })],
  ]

  for (const [label, make] of entries) {
    const e1 = make()
    assert.equal(Object.getPrototypeOf(e1), Object.prototype, label)
    assert.deepEqual(Object.keys(e1).sort(), ["bytes", "encoded", "frame"], label)

    const spread = { ...make() }
    assert.ok(spread.frame && spread.encoded instanceof Uint8Array && spread.encoded.byteLength > 0, `${label} spread`)

    const assigned = Object.assign({}, make())
    assert.ok(assigned.frame && assigned.encoded instanceof Uint8Array, `${label} assign`)

    const { bytes, ...rest } = make()
    assert.ok(bytes > 0 && rest.frame !== undefined && rest.encoded !== undefined, `${label} rest`)

    const json = JSON.parse(JSON.stringify(make()))
    assert.ok(json.frame && typeof json.frame.sequence === "number", `${label} JSON`)

    const cloned = structuredClone(make())
    assert.ok(cloned.frame && cloned.encoded instanceof Uint8Array, `${label} structuredClone`)

    const mutable = make()
    mutable.frame = { ...mutable.frame, sequence: 999 }
    assert.equal(mutable.frame.sequence, 999, `${label} frame assign`)
    const replacement = new Uint8Array([1, 2, 3])
    mutable.encoded = replacement
    assert.equal(mutable.encoded, replacement, `${label} encoded assign`)
  }
})

test("FairSender frees slots when an ended stream finishes and still repeats the final line on reopen", () => {
  const logs = new Map()
  const sender = createFairSender({ resolve: s => logs.get(s), maxStreams: 16 })
  for (let i = 1; i <= 100; i++) {
    const name = `task-${i}`
    const log = createReplayBuffer({ stream: name, epoch: "r1" })
    logs.set(name, log)
    sender.request({ type: "open", stream: name, afterSequence: 0 })
    log.append(`work-${i}`)
    log.end(`done-${i}`, "completed")
    let out = ""
    let chunk
    while ((chunk = sender.take())) out += DEC.decode(chunk)
    assert.ok(!out.includes('"notice":"refused"'), `refused at task ${i}`)
    assert.ok(out.includes('"end":"completed"'), `missing end at task ${i}`)
    assert.equal(sender.stats().streams, 0)
    logs.delete(name)
  }

  // Reopening an ended log at its final sequence still repeats the last line and frees the slot again.
  const ended = createReplayBuffer({ stream: "done", epoch: "r1" })
  ended.end("final", "completed")
  logs.set("done", ended)
  sender.request({ type: "open", stream: "done", afterSequence: 1, epoch: "r1" })
  const repeat = parseLines(sender.take())
  assert.equal(repeat.length, 1)
  assert.equal(repeat[0].sequence, 1)
  assert.equal(repeat[0].end, "completed")
  assert.equal(sender.stats().streams, 0)
  sender.close()
})

test("FairSender allows cancelling a stream name again after a new open succeeds", () => {
  let current
  const cancelledEpochs = []
  const sender = createFairSender({
    resolve: () => current,
    onCancel: () => {
      cancelledEpochs.push(current.epoch)
      current.end("stopped", "cancelled")
    },
  })

  for (const epoch of ["run-1", "run-2"]) {
    current = createReplayBuffer({ stream: "chat", epoch })
    current.append("working")
    sender.request({ type: "open", stream: "chat", afterSequence: 0, epoch })
    while (sender.take()) {
      // drain
    }
    sender.request({ type: "cancel", stream: "chat" })
    // Duplicate cancel without a new open must still be ignored.
    sender.request({ type: "cancel", stream: "chat" })
    assert.equal(current.ended, "cancelled")
  }
  assert.deepEqual(cancelledEpochs, ["run-1", "run-2"])
  sender.close()
})

test("FairSender never drops an expired notice behind refused notices and merges repeated refusals", () => {
  for (const maxStreams of [1, 16]) {
    const log = createReplayBuffer({ stream: "chat", maxFrames: 2 })
    log.append("a")
    const sender = createFairSender({ maxStreams, resolve: s => (s === "chat" ? log : undefined) })
    sender.request({ type: "open", stream: "chat", afterSequence: 0, through: 0 })
    for (let i = 0; i < maxStreams * 4; i++) {
      sender.request({ type: "open", stream: `gone-${i}`, afterSequence: 0 })
      sender.request({ type: "open", stream: `gone-${i}`, afterSequence: 0 })
    }
    log.append("b")
    log.append("c") // evicts seq 1

    const notices = []
    let chunk
    while ((chunk = sender.take())) notices.push(...parseLines(chunk))
    const expired = notices.filter(n => n.notice?.kind === "expired" && n.stream === "chat")
    assert.equal(expired.length, 1)
    assert.equal(expired[0].notice.reason, "evicted")
    // Repeated refusals for the same stream name merged into one notice per distinct name.
    const refused = notices.filter(n => n.notice?.kind === "refused")
    assert.equal(refused.length, maxStreams * 4)
    assert.equal(sender.stats().streams, 0)
    sender.close()
  }
})

test("FairSender serializes concurrent next() calls and settles pending waiters on return()", async () => {
  const log = createReplayBuffer({ stream: "s" })
  const sender = createFairSender({ resolve: () => log, heartbeatMs: 500 })
  sender.request({ type: "open", stream: "s", afterSequence: 0 })

  const it = sender[Symbol.asyncIterator]()
  const p1 = it.next()
  const p2 = it.next()
  log.append("one")
  await new Promise(r => setTimeout(r, 5))
  log.append("two")
  const [r1, r2] = await Promise.all([p1, p2])
  assert.equal(r1.done, false)
  assert.equal(r2.done, false)
  assert.equal(parseLines(r1.value)[0].data, "one")
  assert.equal(parseLines(r2.value)[0].data, "two")

  // Pending concurrent next() calls settle cleanly when return() is called.
  const w1 = it.next()
  const w2 = it.next()
  const ret = await it.return()
  const [wr1, wr2] = await Promise.all([w1, w2])
  assert.equal(ret.done, true)
  assert.equal(wr1.done, true)
  assert.equal(wr2.done, true)
})

test("FairSender ends a closeWhenDone iterator also when onCancel throws", { timeout: 20_000 }, async () => {
  const log = createReplayBuffer({ stream: "s" })
  const sender = createFairSender({ resolve: () => log, heartbeatMs: 0, closeWhenDone: true, onCancel() { throw new Error("mine") } })
  sender.request({ type: "open", stream: "s", afterSequence: 0 })
  const next = sender[Symbol.asyncIterator]().next()
  await new Promise(resolve => setImmediate(resolve))
  assert.throws(() => sender.request({ type: "cancel", stream: "s" }), /mine/)
  const alive = setInterval(() => {}, 1000)
  assert.equal((await next).done, true)
  clearInterval(alive)
})

test("a log with an epoch refuses a value that a reader with default options cannot take, exactly at the limit", async () => {
  const limit = 8 * 1024 * 1024, options = { stream: "s", epoch: "r" }
  const read = async (log, maxBytes) => {
    const seen = [], wire = async function* () { yield log.page(0).bytes }
    for await (const { frame, ack } of readFrames(wire(), { cursor: { stream: "s", afterSequence: 0 }, parse: v => v, maxBytes })) { seen.push(frame.data.length); ack() }
    return seen
  }
  const length = limit - (createReplayBuffer(options).append("").bytes - 1)
  const log = createReplayBuffer(options)
  log.append("before")
  const position = log.latestCursor()
  assert.throws(() => log.append("x".repeat(length + 1)), { code: "FRAME_BYTE_LIMIT", message: /maxValueBytes/ })
  assert.throws(() => log.end("x".repeat(length + 1)), { code: "FRAME_BYTE_LIMIT" })
  assert.deepEqual([log.latestCursor(), log.ended, log.size], [position, undefined, 1]) // nothing changed, and the log goes on
  log.append("x".repeat(length))
  log.end("after")
  assert.deepEqual(await read(log), [6, length, 5])

  // In parts, log and reader also count the same bytes: every part line without its LF.
  const parts = maxValueBytes => {
    const cut = createReplayBuffer({ ...options, maxFrameBytes: 1024, maxValueBytes })
    const { bytes, encoded } = cut.append("雨\"".repeat(5000))
    return { cut, bytes: bytes - encoded.filter(byte => byte === 10).length }
  }
  const { cut, bytes } = parts()
  assert.ok(cut.size > 20)
  assert.equal(parts(bytes).bytes, bytes)
  assert.throws(() => parts(bytes - 1), { code: "FRAME_BYTE_LIMIT" })
  assert.deepEqual(await read(cut, bytes), [10_000])
  await assert.rejects(read(cut, bytes - 1), { code: "FRAME_BYTE_LIMIT" })

  // 0.1.0 had no such limit, so a log without an epoch has none. The option works for both.
  assert.ok(createReplayBuffer({ stream: "s" }).append("x".repeat(limit)).bytes > limit)
  assert.throws(() => createReplayBuffer({ stream: "s", maxValueBytes: 50 }).append("x".repeat(50)), { code: "FRAME_BYTE_LIMIT" })
  assert.ok(createReplayBuffer({ ...options, maxValueBytes: 2 * limit }).append("x".repeat(limit)).bytes > limit)
  for (const maxValueBytes of [0, 1.5, "1", NaN, null]) assert.throws(() => createReplayBuffer({ stream: "s", maxValueBytes }), { code: "INVALID_OPTIONS" })
})

test("a second log gives the lines to store before any client can see them, so a crash at any point loses nothing", { timeout: 60_000 }, async () => {
  const options = { stream: "s", epoch: "run-1", maxFrameBytes: 1024 }
  const events = ["one", { text: "é\"🌍".repeat(900) }, { 2: "b", 1: "a", z: -0, n: null }, 4, "last"]
  let lost = 0
  // "send first" is the obvious way. It is here to show that the test finds the loss.
  for (const order of ["store first", "send first"]) for (let crash = 0; crash < events.length; crash++) {
    const disk = [], senders = new Set()
    let live, generation = 0
    /** What a server does when it starts: read the lines, and only then listen. */
    function start() {
      const mine = ++generation, staged = createReplayBuffer(options)
      const next = createReplayBuffer(options), stored = concatUint8(disk)
      for (const log of [staged, next]) log.restore(stored)
      live = next
      return async (event, last) => {
        const add = log => (last ? log.end(event) : log.append(event))
        const { encoded } = add(order === "store first" ? staged : next)
        for (let turn = 0; turn < 20; turn++) await new Promise(resolve => setImmediate(resolve)) // the write is on its way
        if (mine !== generation) return new Promise(() => {}) // the process is dead
        disk.push(encoded)
        if (order === "store first") add(next)
      }
    }
    const connect = async (cursor, signal) => {
      const sender = createFairSender({ resolve: () => live, signal })
      senders.add(sender)
      sender.request({ type: "open", ...cursor })
      return sender
    }
    let add = start()
    const seen = []
    const reading = (async () => {
      for await (const { frame, ack } of readResumableFrames(connect, { ...longRunning({ firstDelayMs: 0 }), cursor: { stream: "s", afterSequence: 0 }, parse: v => v })) { seen.push(frame.data); ack() }
    })().then(() => false, () => true) // half of one value can meet half of another
    for (let i = 0; i < events.length; i++) {
      if (i === crash) {
        void add(["never stored", i], i === events.length - 1)
        for (let turn = 0; turn < 10; turn++) await new Promise(resolve => setImmediate(resolve))
        add = start()
        for (const sender of senders) sender.close()
      }
      await add(events[i], i === events.length - 1)
    }
    const failed = await reading
    const expected = JSON.parse(JSON.stringify(events))
    if (order === "send first") lost += failed || JSON.stringify(seen) !== JSON.stringify(expected)
    else {
      assert.equal(failed, false)
      assert.deepEqual(seen, expected, `crash at event ${crash + 1}`)
      assert.deepEqual(Buffer.from(live.page(0).bytes), Buffer.concat(disk))
    }
  }
  assert.ok(lost > 0, "the control lost nothing, so this test shows nothing")
})

test("FairSender rejects heartbeatMs above 2^31 - 1", () => {
  const log = createReplayBuffer({ stream: "s" })
  assert.throws(
    () => createFairSender({ resolve: () => log, heartbeatMs: 2 ** 31 }),
    { code: "INVALID_OPTIONS" },
  )
  const ok = createFairSender({ resolve: () => log, heartbeatMs: 2_147_483_647 })
  ok.close()
})

test("subscribe() keeps duplicate functions independent and never loops on re-subscription", () => {
  const log1 = createReplayBuffer({ stream: "s" })
  let calls = 0
  const fn = () => {
    calls++
  }
  const offA = log1.subscribe(fn)
  const offB = log1.subscribe(fn)
  offA()
  log1.append("x")
  assert.equal(calls, 1)
  offB()
  log1.append("y")
  assert.equal(calls, 1)

  const log2 = createReplayBuffer({ stream: "s" })
  let reSubCalls = 0
  let off
  const onceFn = () => {
    reSubCalls++
    off()
    if (reSubCalls < 100) off = log2.subscribe(onceFn)
  }
  off = log2.subscribe(onceFn)
  log2.append("x")
  assert.equal(reSubCalls, 1)
  off()
})

test("reentrant restore() and truncate() inside append() toJSON() throw without corrupting state", () => {
  const seed = createReplayBuffer({ stream: "s" })
  for (let i = 1; i <= 5; i++) seed.append(`old ${i}`)
  const stored = seed.page(0).bytes

  const log1 = createReplayBuffer({ stream: "s" })
  let restoreErr
  log1.append({
    toJSON() {
      try {
        log1.restore(stored)
      } catch (e) {
        restoreErr = e
      }
      return "new"
    },
  })
  assert.ok(restoreErr instanceof ChatProtocolError)
  assert.equal(log1.size, 1)
  assert.equal(log1.stats().latestSequence, 1)

  const log2 = createReplayBuffer({ stream: "s" })
  log2.append("first")
  let truncErr
  log2.append({
    toJSON() {
      try {
        log2.truncate(1)
      } catch (e) {
        truncErr = e
      }
      return "second"
    },
  })
  assert.ok(truncErr instanceof ChatProtocolError)
  assert.equal(log2.size, 2)
  assert.equal(log2.evictedBefore(), 0)
})

test("truncate() below a waiting FairSender stream immediately emits an expired notice", () => {
  const log = createReplayBuffer({ stream: "s" })
  for (let i = 0; i < 10; i++) log.append(i)
  log.end("done")

  const sender = createFairSender({ resolve: () => log })
  sender.request({ type: "open", stream: "s", afterSequence: 0, through: 2 })
  assert.equal(parseLines(sender.take()).length, 2)
  assert.equal(sender.stats().blocked, 1)

  assert.equal(log.truncate(8), 8)
  const notice = parseLines(sender.take())
  assert.equal(notice.length, 1)
  assert.equal(notice[0].notice.kind, "expired")
  assert.equal(notice[0].notice.reason, "evicted")
  assert.equal(notice[0].notice.requested, 2)
  assert.equal(notice[0].notice.earliest, 9)
  assert.equal(sender.stats().streams, 0)
  assert.equal(sender.stats().blocked, 0)
  sender.close()
})

test("FairSender DRR keeps full byte debt so oversized lines stay fair against small lines", () => {
  for (const largeSize of [300_000, 1_000_000]) {
    const smallLog = createReplayBuffer({ stream: "small", maxFrames: 20_000 })
    const largeLog = createReplayBuffer({ stream: "large", maxFrames: 100 })
    const smallText = "x".repeat(1000)
    const largeText = "y".repeat(largeSize)
    for (let i = 0; i < 15_000; i++) smallLog.append(smallText)
    for (let i = 0; i < Math.ceil(1.5e7 / largeSize) + 2; i++) largeLog.append(largeText)

    const sender = createFairSender({ resolve: n => (n === "small" ? smallLog : largeLog) })
    sender.request({ type: "open", stream: "small", afterSequence: 0 })
    sender.request({ type: "open", stream: "large", afterSequence: 0 })

    let smallBytes = 0
    let largeBytes = 0
    while (smallBytes + largeBytes < 1e7) {
      const c = sender.take()
      if (c[11] === 115) smallBytes += c.byteLength
      else largeBytes += c.byteLength
    }
    const ratio = largeBytes / smallBytes
    assert.ok(ratio >= 0.8 && ratio <= 1.25, `size=${largeSize} ratio=${ratio.toFixed(2)}`)
    sender.close()
  }
})

test("maxFrameBytes enforces cursor monotonicity across part sequences", () => {
  const log = createReplayBuffer({ stream: "s", maxFrameBytes: 1024 })
  log.append("one", 1)
  // Splitting 5000 B creates multiple parts starting at seq 2, so cursor 2 is <= preceding part seq.
  assert.throws(() => log.append("x".repeat(5000), 2), { code: "INVALID_CURSOR" })
  assert.equal(log.size, 1)
  // A cursor strictly greater than the part sequence span succeeds.
  const entry = log.append("x".repeat(5000), 100)
  assert.equal(entry.frame.cursor, 100)
  assert.equal(log.latestCursor().cursor, 100)
})

test("restore() evicts older values exceeding lowered limits when newer lines follow, and rejects oversized tail", () => {
  const src = createReplayBuffer({ stream: "s", maxFrameBytes: 1024 })
  src.append("x".repeat(6000))
  for (let i = 0; i < 20; i++) src.append(`tail ${i}`)
  const stored = src.page(0).bytes

  const byBytes = createReplayBuffer({ stream: "s", maxBytes: 3000 })
  const r1 = byBytes.restore(stored)
  assert.equal(r1.droppedBytes, 0)
  assert.equal(byBytes.size, 20)
  assert.equal(byBytes.replayAfter(byBytes.evictedBefore() - 1).frames.length, 20)

  const byFrames = createReplayBuffer({ stream: "s", maxFrames: 5 })
  const r2 = byFrames.restore(stored)
  assert.equal(r2.droppedBytes, 0)
  assert.equal(byFrames.size, 5)
  assert.equal(byFrames.replayAfter(byFrames.evictedBefore() - 1).frames.length, 5)

  // If the newest value itself exceeds the lowered limit, restore throws atomically.
  const tailBigSrc = createReplayBuffer({ stream: "s", maxFrameBytes: 1024 })
  tailBigSrc.append("short")
  tailBigSrc.append("x".repeat(6000))
  const tailBig = createReplayBuffer({ stream: "s", maxBytes: 3000 })
  assert.throws(() => tailBig.restore(tailBigSrc.page(0).bytes), { code: "FRAME_BYTE_LIMIT" })
  assert.equal(tailBig.size, 0)
})
