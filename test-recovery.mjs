import test from "node:test"
import assert from "node:assert/strict"
import { ChatProtocolError, ReplayWindowExpiredError } from "./dist/index.js"
import { advance, checkFrame, createLane, dropHeld, HELD, laneCheckpoint, laneCursor, payloadOf } from "./dist/lane.js"

const MB = 8 * 1024 * 1024
const at = (afterSequence, extra) => ({ stream: "s", afterSequence, ...extra })
const code = expected => error => error instanceof ChatProtocolError && error.code === expected

// --- Lane rules: one state machine for every reader ---

/** What a reader does with one frame: check, build the value, move on. */
function take(lane, frame, maxBytes = MB) {
  const next = checkFrame(lane, { stream: "s", ...frame })
  if (next === -1) return "duplicate"
  const value = payloadOf(lane, frame, frame.bytes ?? 10, maxBytes)
  advance(lane, frame, next)
  return value === HELD ? "held" : value
}

function refuses(lane, frame, expected) {
  const before = structuredClone(lane)
  assert.throws(() => take(lane, frame), expected)
  assert.deepEqual(lane, before)
}

test("lane: the first epoch is adopted, another or a lost epoch asks for a snapshot", () => {
  const lane = createLane(at(3))
  assert.equal(take(lane, { sequence: 4, epoch: "a", data: 1 }), 1)
  assert.deepEqual(laneCursor(lane), at(4, { epoch: "a" }))
  for (const epoch of ["b", undefined]) {
    // Both a new sequence and one that looks like a duplicate.
    for (const sequence of [2, 5, 9]) {
      refuses(lane, { sequence, epoch, data: 2 }, error => {
        assert.ok(error instanceof ReplayWindowExpiredError)
        assert.deepEqual(
          [error.reason, error.requestedAfterSequence, error.earliestSequence, error.latestSequence, error.epoch, error.stream],
          ["epoch", 4, sequence, sequence, epoch, "s"],
        )
        return true
      })
    }
  }
  assert.equal(take(lane, { sequence: 5, epoch: "a", data: 2 }), 2)
})

test("lane: nothing follows an end, and a repeated last frame teaches the end", () => {
  const lane = createLane(at(0))
  take(lane, { sequence: 1, data: 1 })
  take(lane, { sequence: 2, end: "failed", data: 2 })
  assert.equal(lane.end, "failed")
  refuses(lane, { sequence: 3, data: 3 }, code("STREAM_ENDED"))
  refuses(lane, { sequence: 9, data: 3 }, code("STREAM_ENDED"))
  assert.equal(take(lane, { sequence: 1, data: 1 }), "duplicate")

  const resumed = createLane(at(2))
  assert.equal(take(resumed, { sequence: 1, end: "completed", data: 1 }), "duplicate")
  assert.equal(resumed.end, undefined)
  assert.equal(take(resumed, { sequence: 2, end: "completed", data: 2 }), "duplicate")
  assert.equal(resumed.end, "completed")
  refuses(createLane(at(2)), { sequence: 1, cursor: 0, data: 1 }, code("INVALID_CURSOR"))
})

test("lane: parts keep their order, one total and one checkpoint", () => {
  const lane = createLane(at(3, { cursor: 30, epoch: "a" }))
  const part = (sequence, part, text, extra) => ({ sequence, part, parts: 3, epoch: "a", data: text, bytes: 40, ...extra })
  refuses(lane, part(4, 2, "x"), code("INVALID_FRAME"))
  assert.equal(take(lane, part(4, 1, '{"a":')), "held")
  assert.deepEqual([laneCursor(lane).afterSequence, laneCheckpoint(lane)], [4, at(3, { cursor: 30, epoch: "a" })])
  refuses(lane, part(5, 3, "x"), code("INVALID_FRAME"))
  refuses(lane, part(5, 2, "x", { parts: 4 }), code("INVALID_FRAME"))
  refuses(lane, { sequence: 5, epoch: "a", data: 1 }, code("INVALID_FRAME"))
  assert.equal(take(lane, part(4, 1, "x")), "duplicate")
  assert.equal(take(lane, part(5, 2, '"雨"')), "held")
  assert.equal(lane.heldBytes, 80)

  dropHeld(lane)
  dropHeld(lane)
  assert.deepEqual([lane.heldBytes, laneCursor(lane)], [0, at(3, { cursor: 30, epoch: "a" })])

  take(lane, part(4, 1, '{"a":'))
  take(lane, part(5, 2, '"雨"'))
  refuses(lane, part(6, 3, "]"), code("INVALID_JSON"))
  assert.deepEqual(take(lane, part(6, 3, "}", { cursor: 99, end: "completed" })), { a: "雨" })
  assert.deepEqual([lane.heldBytes, lane.held, lane.end], [0, undefined, "completed"])
  assert.deepEqual(laneCheckpoint(lane), at(6, { cursor: 99, epoch: "a" }))
})

test("lane: the parts of one value share one byte limit", () => {
  const lane = createLane(at(0))
  const part = (n, bytes) => ({ sequence: n, part: n, parts: 3, data: "1", bytes })
  take(lane, part(1, 40), 100)
  take(lane, part(2, 40), 100)
  assert.throws(() => take(lane, part(3, 21), 100), code("FRAME_BYTE_LIMIT"))
  assert.equal(take(lane, part(3, 20), 100), 111)
  const early = createLane(at(0))
  assert.throws(() => take(early, part(1, 101), 100), code("FRAME_BYTE_LIMIT"))
  assert.equal(early.held, undefined)
})
