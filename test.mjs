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

import {applySequence, IncompleteChatStreamError} from "./dist/sequence.js"
test("log positions may skip but delivery numbers may not",()=>{
  const s={lastSequence:0,sawSequencedEvent:false,sawUnsequencedEvent:false}
  assert.ok(applySequence({sequence:1,cursor:10},s))
  assert.ok(applySequence({sequence:2,cursor:14},s))
  assert.equal(applySequence({sequence:2,cursor:14},s),false)
  assert.throws(()=>applySequence({sequence:4,cursor:22},s),IncompleteChatStreamError)
  assert.throws(()=>applySequence({sequence:3,cursor:13},s))
  assert.throws(()=>applySequence({},s))
  assert.deepEqual([s.lastSequence,s.lastCursor],[2,14])
})
