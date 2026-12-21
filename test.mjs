import test from "node:test"
import assert from "node:assert/strict"
import { reader, encode } from "./dist/index.js"
const start = { stream: "a", afterSequence: 0 }
const open = (cursor = start, max) => reader(cursor, String, max)
const frame = (sequence, stream = "a") => encode({ sequence, stream, data: "雨" })
const noop = () => {}
test("arbitrary UTF-8 cuts and reconnect replay", () => {
  const a = open(),
    seen = []
  const take = (f) => {
    seen.push(f.data)
  }
  for (const byte of frame(1)) a.push(Uint8Array.of(byte), take)
  const b = open(a.cursor())
  b.push(frame(1), take)
  b.push(frame(2).slice(0, -1), take)
  b.finish(take)
  assert.deepEqual(seen, ["雨", "雨"])
  assert.equal(b.cursor().afterSequence, 2)
  assert.throws(() => b.push(frame(3), take))
})
test("reject gaps, wrong stream, byte limits and corrupted UTF-8", () => {
  for (const bytes of [frame(2), frame(1, "b"), Uint8Array.of(255, 10)])
    assert.throws(() => open().push(bytes, noop))
  assert.throws(() => open(start, 4).push(frame(1), noop))
})
test("a failed handler never advances the cursor", () => {
  const r = open()
  assert.throws(() =>
    r.push(frame(1), () => {
      throw Error()
    }),
  )
  assert.deepEqual(r.cursor(), start)
})
