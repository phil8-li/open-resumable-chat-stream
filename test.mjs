import test from "node:test"
import assert from "node:assert/strict"
import { reader, encode, readFrames, ChatNdjsonDecoder, ChatProtocolError, applySequence, createSequenceState, IncompleteChatStreamError } from "./dist/index.js"
import { once } from 'node:events'
import { replayServer } from './examples/replay-server.mjs'
import { benchmark } from './bench.mjs'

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

const wire = (sequence, cursor) => encode({ stream: 'a', sequence, cursor, data: sequence })
async function* source(...chunks) { yield* chunks }
const options = { cursor: start, parse: Number }

test('accept (1,10), (2,14), (2,14), (3,21) exactly once', () => {
  const s = createSequenceState()
  const r = open()
  const seen = []
  for (const [sequence, cursor, expected] of [[1,10,true], [2,14,true], [2,14,false], [3,21,true]]) {
    assert.equal(applySequence({ sequence, cursor }, s), expected)
    r.push(wire(sequence, cursor), f => { seen.push([f.sequence, f.cursor]) })
  }
  assert.deepEqual(seen, [[1,10], [2,14], [3,21]])
  assert.deepEqual([s.lastSequence, s.lastCursor], [3,21])
  assert.deepEqual(r.cursor(), { stream: 'a', afterSequence: 3, cursor: 21 })
})

test('failed transitions are atomic: gap, regression, mixed modes in either direction', () => {
  function fails(s, event, error) {
    const before = { ...s }
    assert.throws(() => applySequence(event, s), error)
    assert.deepEqual(s, before)
  }
  const s = createSequenceState()
  fails(s, { sequence: 2 }, IncompleteChatStreamError)
  fails(s, { sequence: 1, cursor: -1 }, ChatProtocolError)
  applySequence({ sequence: 1, cursor: 10 }, s)
  fails(s, {}, ChatProtocolError)
  fails(s, { sequence: 2, cursor: 9 }, ChatProtocolError)
  fails(s, { sequence: 3, cursor: 11 }, IncompleteChatStreamError)
  const plain = createSequenceState()
  applySequence({}, plain)
  fails(plain, { sequence: 1 }, ChatProtocolError)
})

test('omitting a cursor never permits regression, even across reconnect', () => {
  const s = createSequenceState({ lastSequence: 1, lastCursor: 10 })
  applySequence({ sequence: 2 }, s)
  assert.equal(s.lastCursor, 10)
  assert.throws(() => applySequence({ sequence: 3, cursor: 5 }, s), ChatProtocolError)
  const r = open()
  r.push(Buffer.concat([wire(1,10), wire(2)]), noop)
  assert.equal(r.cursor().cursor, 10)
  assert.throws(() => open(r.cursor()).push(wire(3,5), noop), ChatProtocolError)
})

test('validate initial states and frame cursors', () => {
  for (const initial of [{ lastSequence: -1 }, { lastSequence: 1.5 }, { lastCursor: 1 },
    { lastSequence: 1, lastCursor: NaN }, { lastSequence: 2, sawUnsequencedEvent: true },
    { sawSequencedEvent: true }, { sawUnsequencedEvent: 0 }]) {
    assert.throws(() => createSequenceState(initial), ChatProtocolError)
    assert.throws(() => applySequence({}, { ...createSequenceState(), ...initial }), ChatProtocolError)
  }
  assert.throws(() => open({ ...start, stream: 1 }), ChatProtocolError)
  assert.throws(() => open({ ...start, afterSequence: 1, cursor: -1 }), ChatProtocolError)
  assert.throws(() => wire(1, 0), ChatProtocolError)
})

test('invalid UTF-8, malformed JSON and oversized frames fail closed', () => {
  for (const chunk of [Buffer.from([255,10]), Buffer.from('{\n'), frame(1)]) {
    const r = open(start, 5)
    assert.throws(() => r.push(chunk, noop), ChatProtocolError)
    assert.throws(() => r.finish(noop), ChatProtocolError)
    assert.deepEqual(r.cursor(), start)
  }
  const d = new ChatNdjsonDecoder(2)
  assert.deepEqual([...d.push(Buffer.from('ab'))], [])
  assert.throws(() => [...d.push(Buffer.from('c\nx\n'))], ChatProtocolError)
  assert.throws(() => [...d.push(Buffer.from('x\n'))], ChatProtocolError)
  assert.throws(() => [...d.finish()], ChatProtocolError)
})

test('decoder retains unread lines and partial bytes after early return', () => {
  const d = new ChatNdjsonDecoder()
  for (const line of d.push(Buffer.from('first\nsecond\nth'))) {
    assert.equal(line, 'first')
    break
  }
  assert.deepEqual([...d.push(Buffer.from('ird\nlast'))], ['second', 'third'])
  assert.deepEqual([...d.finish()], ['last'])
  d.push(Buffer.from('ignored generator\n'))
  assert.deepEqual([...d.finish()], ['ignored generator'])
})

test('crash before ack redelivers only the uncommitted frame', async () => {
  const attempts = [], saved = []
  let cursor = start
  const log = Buffer.concat([wire(1,10), wire(2,14), wire(2,14), wire(3,21)])
  for (const crash of [true, false]) {
    for await (const { frame, ack } of readFrames(source(log), { ...options, cursor })) {
      attempts.push(frame.sequence)
      if (crash && frame.sequence === 2) break
      await Promise.resolve()
      saved.push(frame.data)
      cursor = ack()
      assert.deepEqual(ack(), cursor)
    }
    if (crash) assert.deepEqual(cursor, { stream: 'a', afterSequence: 1, cursor: 10 })
  }
  assert.deepEqual(attempts, [1,2,2,3])
  assert.deepEqual(saved, [1,2,3])
  assert.deepEqual(cursor, { stream: 'a', afterSequence: 3, cursor: 21 })
})

test('backpressure, bounded outstanding frames and ordered immutable acknowledgements', async () => {
  let pulls = 0
  async function* chunks() { for (let i = 1; i <= 3; i++) { pulls++; yield wire(i) } }
  const input = readFrames(chunks(), { ...options, maxQueuedFrames: 2 })
  const a = (await input.next()).value
  assert.equal(pulls, 1)
  const b = (await input.next()).value
  assert.throws(b.ack, ChatProtocolError)
  a.frame.sequence = 99
  a.ack().afterSequence = 99
  assert.equal(b.ack().afterSequence, 2)
  assert.equal(a.ack().afterSequence, 1)
  await input.return()
  assert.equal(pulls, 2)
  const limited = readFrames(source(Buffer.concat([wire(1), wire(2)])), options)
  const unacked = (await limited.next()).value
  await assert.rejects(limited.next(), ChatProtocolError)
  assert.throws(unacked.ack, ChatProtocolError)
  await assert.rejects(readFrames(chunks(), { ...options, maxQueuedFrames: 0 }).next(), ChatProtocolError)
})

test('abort mid-frame interrupts a stalled pull and closes the source', { timeout: 2000 }, async () => {
  const controller = new AbortController()
  const reason = Error('stopped')
  const { signal } = controller
  const r = reader(start, String, undefined, signal)
  r.push(frame(1).slice(0, 5), noop)
  let returned = false, first = true
  const stalled = {
    [Symbol.asyncIterator]() { return this },
    async next() {
      if (first) { first = false; return { value: wire(1).slice(0, 5), done: false } }
      queueMicrotask(() => controller.abort(reason))
      return new Promise(() => {})
    },
    async return() { returned = true; return { done: true } },
  }
  await assert.rejects(readFrames(stalled, { ...options, signal }).next(), e => e === reason)
  assert.ok(returned)
  assert.throws(() => r.finish(noop), e => e === reason)
  assert.deepEqual(r.cursor(), start)
  await assert.rejects(readFrames(source(), { ...options, signal }).next(), e => e === reason)
  assert.throws(() => reader(start, Number, undefined, signal), e => e === reason)
})

test('abort between delivery and ack prevents advancement', async () => {
  const controller = new AbortController()
  const input = readFrames(source(wire(1)), { ...options, signal: controller.signal })
  const { ack } = (await input.next()).value
  controller.abort()
  assert.throws(ack, e => e === controller.signal.reason)
  await assert.rejects(input.next(), e => e === controller.signal.reason)
})

test('HTTP replay after a deterministic mid-frame disconnect', async t => {
  const server = replayServer().listen(0, '127.0.0.1')
  t.after(() => { server.close(); server.closeAllConnections() })
  await once(server, 'listening')
  const url = `http://127.0.0.1:${server.address().port}/`
  const seen = []
  let cursor = { stream: 'news', afterSequence: 0 }
  async function connect(drop) {
    const response = await fetch(`${url}?after=${cursor.afterSequence}&drop=${drop}`)
    assert.equal(response.status, 200)
    for await (const { frame, ack } of readFrames(response.body, { cursor, parse: String })) {
      seen.push(frame.sequence)
      cursor = ack()
    }
  }
  await assert.rejects(connect(3), TypeError)
  assert.deepEqual(cursor, { stream: 'news', afterSequence: 3, cursor: 9 })
  await connect(0)
  assert.deepEqual(seen, [1,2,3,4,5,6,7,8,9,10])
})

test('seeded 10,000-frame random splits and reconnects', async () => {
  const result = await benchmark()
  assert.equal(result.delivered, 10_000)
  assert.ok(result.reconnects > 0)
})

test('an undrained decoder bounds input references without discarding accepted bytes', () => {
  const d = new ChatNdjsonDecoder()
  d.push(Buffer.from('1\n'))
  d.push(Buffer.from('2\n'))
  assert.throws(() => d.push(Buffer.from('3\n')), ChatProtocolError)
  assert.deepEqual([...d.finish()], ['1', '2'])
})

test('implicit cursor parity across direct, sync and async reconnects', async () => {
  for (const first of [undefined, 2, 10]) {
    const state = createSequenceState()
    let sync = start, asyncPosition = start
    for (let sequence = 1; sequence <= 3; sequence++) {
      const cursor = sequence === 1 ? first : undefined
      const bytes = wire(sequence, cursor)
      applySequence({ sequence, cursor }, state)
      assert.equal(state.lastCursor, Math.max(sequence, first ?? 0))
      const r = open(sync)
      r.push(bytes, noop)
      sync = r.cursor()
      assert.equal(sync.cursor ?? sync.afterSequence, state.lastCursor)
      if (first === undefined) assert.deepEqual(sync, { stream: 'a', afterSequence: sequence })
      for await (const { ack } of readFrames(source(bytes), { ...options, cursor: asyncPosition })) {
        asyncPosition = ack()
      }
      assert.deepEqual(asyncPosition, sync)
    }
    for (const cursor of [1, state.lastCursor]) {
      assert.throws(() => applySequence({ sequence: 4, cursor }, state), ChatProtocolError)
      assert.throws(() => open(sync).push(wire(4, cursor), noop), ChatProtocolError)
      await assert.rejects(readFrames(source(wire(4, cursor)), { ...options, cursor: asyncPosition }).next(), ChatProtocolError)
    }
  }
})

test('producer cleanup rejection never masks protocol or parser errors', async () => {
  let closed = 0
  const cleanup = Error('cleanup'), parse = Error('parse')
  async function* bad(chunk) {
    try { yield chunk } finally { closed++; throw cleanup }
  }
  await assert.rejects(readFrames(bad(Buffer.from('{\n')), options).next(), ChatProtocolError)
  await assert.rejects(readFrames(bad(wire(1)), { ...options, parse() { throw parse } }).next(), e => e === parse)
  const good = readFrames(bad(wire(1)), options)
  await good.next()
  await assert.rejects(good.return(), e => e === cleanup)
  assert.equal(closed, 3)
})
