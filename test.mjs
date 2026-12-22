import test from "node:test"
import assert from "node:assert/strict"
import {
  reader,
  encode,
  encodeBatch,
  readFrames,
  readResumableFrames,
  createReplayBuffer,
  createStreamMultiplexer,
  ChatNdjsonDecoder,
  ChatProtocolError,
  applySequence,
  checkNextSequence,
  createSequenceState,
  IncompleteChatStreamError,
} from "./dist/index.js"
import { once } from 'node:events'
import { replayServer } from './examples/replay-server.mjs'
import { benchmark } from './bench.mjs'

const start = { stream: "a", afterSequence: 0 }
const open = (cursor = start, max) => reader(cursor, String, max)
const frame = (sequence, stream = "a") => encode({ sequence, stream, data: "雨" })
const noop = () => {}

// --- Round 1 compatibility tests (preserved intact) ---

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

// --- Round 2: 10x Performance, Capability & Scalability tests ---

test('encode validates frames directly without JSON.parse round-trip and matches edge cases', () => {
  const circular = {}
  circular.self = circular
  const nonEnumerableData = { stream: 'a', sequence: 1 }
  Object.defineProperty(nonEnumerableData, 'data', { value: 'hidden', enumerable: false })
  const badToJson = { stream: 'a', sequence: 1, data: { toJSON() { return undefined } } }
  const badFrameToJson = { stream: 'a', sequence: 1, data: 'ok', toJSON() { return { stream: '' } } }
  const patchedArray = []
  patchedArray.stream = 'a'; patchedArray.sequence = 1; patchedArray.data = 'x'

  for (const bad of [
    null, undefined, 42, 'str', patchedArray,
    { stream: '', sequence: 1, data: 'x' },
    { stream: 'a', sequence: 0, data: 'x' },
    { stream: 'a', sequence: 1.5, data: 'x' },
    { stream: 'a', sequence: 1, cursor: 0, data: 'x' },
    { stream: 'a', sequence: 1 },
    { stream: 'a', sequence: 1, data: undefined },
    { stream: 'a', sequence: 1, data: () => {} },
    { stream: 'a', sequence: 1, data: Symbol('s') },
    { stream: 'a', sequence: 1, data: circular },
    { stream: 'a', sequence: 1, data: 1n },
    nonEnumerableData,
    badToJson,
    badFrameToJson,
  ]) {
    assert.throws(() => encode(bad), ChatProtocolError)
  }

  for (const data of [null, false, 0, '', NaN, { nested: [1, '雨 🌍'] }, new Date('2026-01-01T00:00:00.000Z')]) {
    const encoded = encode({ stream: 'a', sequence: 1, data })
    assert.equal(Object.getPrototypeOf(encoded), Uint8Array.prototype)
    assert.equal(encoded[encoded.byteLength - 1], 10)
    assert.deepEqual(encoded, new TextEncoder().encode(JSON.stringify({ stream: 'a', sequence: 1, data }) + '\n'))
    const parsed = JSON.parse(new TextDecoder().decode(encoded))
    assert.equal(parsed.stream, 'a')
    assert.equal(parsed.sequence, 1)
    assert.ok(Object.hasOwn(parsed, 'data'))
  }
})

test('encodeBatch matches concatenated encode() byte-for-byte including empty and generator iterables', () => {
  assert.deepEqual(encodeBatch([]), new Uint8Array(0))
  const list = Array.from({ length: 200 }, (_, i) => ({
    stream: 'batch',
    sequence: i + 1,
    cursor: i % 2 === 0 ? (i + 1) * 5 : undefined,
    data: `item-${i}-雨-🌍`,
  }))
  const expected = Buffer.concat(list.map(f => encode(f)))
  assert.deepEqual(Buffer.from(encodeBatch(list)), expected)
  function* gen() { yield* list }
  assert.deepEqual(Buffer.from(encodeBatch(gen())), expected)
  assert.throws(() => encodeBatch([{ stream: 'ok', sequence: 1, data: 'a' }, { stream: '', sequence: 2, data: 'b' }]), ChatProtocolError)
})

test('shared TextDecoder recovers cleanly after invalid UTF-8 and batch decode falls back cleanly per line', () => {
  // Multi-line chunk with valid lines BEFORE a corrupt UTF-8 line must still emit earlier valid lines.
  const d1 = new ChatNdjsonDecoder()
  const badChunk = Buffer.concat([Buffer.from('ok-1\nok-2\n'), Buffer.from([0xff, 0xfe, 10]), Buffer.from('ok-3\n')])
  const emitted = []
  assert.throws(() => d1.pushEach(badChunk, line => emitted.push(line)), ChatProtocolError)
  assert.deepEqual(emitted, ['ok-1', 'ok-2'])

  // A new decoder reusing the shared module TextDecoder must decode valid multi-byte UTF-8 cleanly.
  const d2 = new ChatNdjsonDecoder()
  const out = []
  d2.pushEach(Buffer.from('雨\n\n🌍\ntrail'), line => out.push(line))
  d2.finishEach(line => out.push(line))
  assert.deepEqual(out, ['雨', '', '🌍', 'trail'])
  assert.equal(d2.bufferedBytes, 0)
  assert.equal(d2.decodedBytes, Buffer.byteLength('雨\n\n🌍\ntrail'))
})

test('decoder enforces explicit and default pending byte budgets without losing accepted bytes', () => {
  assert.throws(() => new ChatNdjsonDecoder(1024, 0), ChatProtocolError)
  const d = new ChatNdjsonDecoder(1024, 10)
  d.push(Buffer.from('1234\n')) // 5 bytes
  assert.equal(d.bufferedBytes, 5)
  assert.throws(() => d.push(Buffer.from('123456\n')), ChatProtocolError) // 5 + 7 > 10
  assert.equal(d.bufferedBytes, 5)
  d.push(Buffer.from('5678\n')) // 5 + 5 <= 10
  assert.deepEqual([...d.finish()], ['1234', '5678'])
  assert.equal(d.bufferedBytes, 0)

  // Default without maxPendingBytes preserves legacy 2-chunk count bound on early break
  const dLegacy = new ChatNdjsonDecoder(2)
  assert.equal(dLegacy.push(Buffer.from('a\nb\nc\n')).next().value, 'a')
  assert.deepEqual([...dLegacy.push(Buffer.from('d\n'))], ['b', 'c', 'd'])

  // Direct enqueue() after failure throws ChatProtocolError immediately
  const dFail = new ChatNdjsonDecoder(2)
  assert.throws(() => [...dFail.push(Buffer.from('abc\n'))], ChatProtocolError)
  assert.throws(() => dFail.enqueue(Buffer.from('a\n')), ChatProtocolError)
  assert.throws(() => dFail.enqueue(new Uint8Array(0)), ChatProtocolError)
})

test('multi-line batch decode strips exactly one leading UTF-8 BOM per line matching split decode', () => {
  const chunk = Buffer.from('a\n\uFEFFb\nc\n')
  const dBatch = new ChatNdjsonDecoder()
  assert.deepEqual([...dBatch.push(chunk)], ['a', 'b', 'c'])

  const dSplit = new ChatNdjsonDecoder()
  const splitOut = []
  for (const b of chunk) for (const l of dSplit.push(Uint8Array.of(b))) splitOut.push(l)
  assert.deepEqual(splitOut, ['a', 'b', 'c'])

  // Double BOM strips only one per line, matching per-line TextDecoder
  const dDouble = new ChatNdjsonDecoder()
  assert.deepEqual([...dDouble.push(Buffer.from('\uFEFF\uFEFFa\n\uFEFF\uFEFFb\n\uFEFF\n'))], ['\uFEFFa', '\uFEFFb', ''])
})

test('encode handles mutating getters safely and returns exact standalone Uint8Array buffers', () => {
  let reads = 0
  const mutatingGetter = {
    stream: 's',
    get sequence() { return ++reads === 1 ? 1 : -1 },
    data: 'hi',
  }
  const encoded = encode(mutatingGetter)
  assert.equal(reads, 1)
  assert.equal(JSON.parse(new TextDecoder().decode(encoded)).sequence, 1)
  assert.equal(encoded.byteOffset, 0)
  assert.equal(encoded.buffer.byteLength, encoded.byteLength)

  let badReads = 0
  assert.throws(() => encode({
    stream: 's',
    get sequence() { return ++badReads === 1 ? 0 : 1 },
    data: 'hi',
  }), ChatProtocolError)

  const batch = encodeBatch([
    { stream: 's', sequence: 1, data: 'one' },
    { stream: 's', sequence: 2, data: 'two' },
  ])
  assert.equal(Object.getPrototypeOf(batch), Uint8Array.prototype)
  assert.equal(batch.byteOffset, 0)
  assert.equal(batch.buffer.byteLength, batch.byteLength)

  // Preserve data.toJSON('data') key context across encode, encodeBatch, and createReplayBuffer
  const keyAware = { toJSON(k) { return k === 'data' ? 'payload' : 'wrong' } }
  const omitForData = { toJSON(k) { return k === 'data' ? undefined : 'wrong' } }
  const encKey = encode({ stream: 's', sequence: 1, data: keyAware })
  assert.equal(JSON.parse(new TextDecoder().decode(encKey)).data, 'payload')
  assert.throws(() => encode({ stream: 's', sequence: 1, data: omitForData }), ChatProtocolError)

  const batchKey = encodeBatch([{ stream: 's', sequence: 1, cursor: 5, data: keyAware }])
  assert.equal(JSON.parse(new TextDecoder().decode(batchKey)).data, 'payload')
  assert.throws(() => encodeBatch([{ stream: 's', sequence: 1, data: omitForData }]), ChatProtocolError)

  const rb = createReplayBuffer({ stream: 's', maxFrames: 4 })
  const appended = rb.append(keyAware)
  assert.equal(appended.frame.data, 'payload')
  assert.equal(rb.replayAfter(0).frames[0].data, 'payload')
  assert.throws(() => rb.append(omitForData), ChatProtocolError)
  assert.equal(rb.size, 1)
})

test('replay buffer guards reentrant append and isolates retained history from external mutations', () => {
  const b = createReplayBuffer({ stream: 's', maxFrames: 4 })
  assert.throws(() => b.append({ toJSON() { b.append('inner'); return 'outer' } }), ChatProtocolError)
  assert.equal(b.size, 0)
  assert.equal(b.latestCursor().afterSequence, 0)

  const payload = { text: 'original', nested: [1, 2] }
  const entry = b.append(payload, 10)
  payload.text = 'mutated-input'
  payload.nested.push(99)
  entry.frame.data.text = 'mutated-returned'
  entry.encoded[0] = 0

  const r1 = b.replayAfter(0)
  assert.deepEqual(r1.frames[0].data, { text: 'original', nested: [1, 2] })
  assert.equal(r1.encoded[0][0], 123) // '{'
  r1.frames[0].data.text = 'mutated-replay'
  r1.encoded[0][0] = 0

  const r2 = b.replayAfter(0)
  assert.deepEqual(r2.frames[0].data, { text: 'original', nested: [1, 2] })
  assert.equal(r2.encoded[0][0], 123)
})

test('multiplexer rechecks state after parse callbacks, blocks reentry, and releases buffers on close', () => {
  // parse registering another stream must not exceed maxStreams
  let m = createStreamMultiplexer({
    maxStreams: 1,
    parse(v, s) {
      if (s === 's') m.register({ stream: 'z', afterSequence: 0 })
      return String(v)
    },
  })
  assert.throws(() => m.push(encode({ stream: 's', sequence: 1, data: 'hi' })), ChatProtocolError)
  assert.equal(m.stats().activeStreams, 1)
  assert.equal(m.cursor('s'), undefined)

  // parse calling close() must not deliver
  let delivered = 0
  let mCloseParse = createStreamMultiplexer({
    parse(v) { mCloseParse.close(); return String(v) },
  })
  assert.throws(
    () => mCloseParse.push(encode({ stream: 's', sequence: 1, data: 'hi' }), () => { delivered++ }),
    ChatProtocolError,
  )
  assert.equal(delivered, 0)
  assert.equal(mCloseParse.stats().bufferedBytes, 0)

  // onFrame calling close() stops subsequent lines in the same chunk and releases memory
  const seen = []
  const mCloseFrame = createStreamMultiplexer({ parse: String })
  mCloseFrame.push(
    encodeBatch([
      { stream: 's', sequence: 1, data: 'first' },
      { stream: 's', sequence: 2, data: 'second' },
      { stream: 's', sequence: 3, data: 'third' },
    ]),
    d => {
      seen.push(d.frame.data)
      d.ack()
      mCloseFrame.close()
    },
  )
  assert.deepEqual(seen, ['first'])
  assert.equal(mCloseFrame.stats().bufferedBytes, 0)
  assert.equal(mCloseFrame.stats().activeStreams, 0)
  assert.equal(mCloseFrame.cursor('s').afterSequence, 1)
  assert.throws(() => mCloseFrame.push(encode({ stream: 's', sequence: 2, data: 'x' })), ChatProtocolError)

  // Reentrant push inside parse is rejected
  let mReenter = createStreamMultiplexer({
    parse(v) {
      mReenter.push(encode({ stream: 'other', sequence: 1, data: 'x' }))
      return String(v)
    },
  })
  assert.throws(() => mReenter.push(encode({ stream: 's', sequence: 1, data: 'a' })), ChatProtocolError)
})

test('early return releases async reader buffers and resumable .throw() never triggers reconnect', async () => {
  const bigBatch = encodeBatch(
    Array.from({ length: 100 }, (_, i) => ({ stream: 'a', sequence: i + 1, data: 'x'.repeat(1000) })),
  )
  const rf = readFrames(source(bigBatch), { cursor: start, parse: String })
  const first = (await rf.next()).value
  assert.ok(rf.stats().bufferedBytes > 50_000)
  assert.equal(rf.stats().queuedFrames, 1)
  await rf.return()
  assert.equal(rf.stats().bufferedBytes, 0)
  assert.equal(rf.stats().queuedFrames, 0)
  assert.equal(rf.stats().queuedBytes, 0)
  assert.equal(rf.stats().framesDelivered, 1)
  assert.ok(rf.stats().bytesDecoded > 0)
  assert.throws(first.ack, ChatProtocolError)

  // readResumableFrames early return releases inner decoder & bufferedBytes
  let connects = 0
  const rr = readResumableFrames(() => { connects++; return source(bigBatch) }, {
    cursor: start, parse: String, maxReconnects: 3,
  })
  await rr.next()
  assert.ok(rr.stats().bufferedBytes > 50_000)
  await rr.return()
  assert.equal(rr.stats().bufferedBytes, 0)
  assert.equal(rr.stats().queuedFrames, 0)
  assert.equal(rr.stats().framesDelivered, 1)
  assert.equal(connects, 1)

  // readResumableFrames .throw(userError) while yielded propagates without reconnecting
  let throwConnects = 0
  const userErr = Error('consumer handler failure')
  const rrThrow = readResumableFrames(() => { throwConnects++; return source(bigBatch) }, {
    cursor: start, parse: String, maxReconnects: 3,
  })
  await rrThrow.next()
  await assert.rejects(rrThrow.throw(userErr), e => e === userErr)
  assert.equal(throwConnects, 1)
  assert.equal(rrThrow.stats().reconnects, 0)
  assert.equal(rrThrow.stats().bufferedBytes, 0)
})

test('checkNextSequence matches applySequence invariants with zero allocation', () => {
  assert.equal(checkNextSequence(1, undefined, 0, undefined), 1)
  assert.equal(checkNextSequence(1, 10, 0, undefined), 10)
  assert.equal(checkNextSequence(2, undefined, 1, 10), 10)
  assert.equal(checkNextSequence(2, 14, 1, 10), 14)
  assert.equal(checkNextSequence(2, 14, 2, 14), -1)
  assert.throws(() => checkNextSequence(3, 14, 2, 14), ChatProtocolError)
  assert.throws(() => checkNextSequence(4, 20, 2, 14), IncompleteChatStreamError)
  assert.throws(() => checkNextSequence(0, undefined, 0, undefined), ChatProtocolError)
  assert.throws(() => checkNextSequence(1, 0, 0, undefined), ChatProtocolError)
})

test('createReplayBuffer supports exact cursor recovery, byte bounds, and atomic rejection', () => {
  assert.throws(() => createReplayBuffer({ stream: '' }), ChatProtocolError)
  assert.throws(() => createReplayBuffer({ stream: 's', maxFrames: 0 }), ChatProtocolError)
  assert.throws(() => createReplayBuffer({ stream: 's', maxBytes: 0 }), ChatProtocolError)

  const buf = createReplayBuffer({ stream: 'chat', maxFrames: 4 })
  assert.equal(buf.size, 0)
  assert.equal(buf.evictedBefore(), 0)
  assert.deepEqual(buf.latestCursor(), { stream: 'chat', afterSequence: 0 })
  assert.deepEqual(buf.replayAfter(0), { frames: [], encoded: [], gap: false, earliestSequence: 0, latestSequence: 0 })
  assert.equal(buf.replayAfter(1).gap, true)

  const e1 = buf.append('one', 10)
  const e2 = buf.append('two', 20)
  assert.equal(e1.frame.sequence, 1)
  assert.equal(e2.frame.cursor, 20)
  // Regressing cursor throws atomically without advancing sequence
  assert.throws(() => buf.append('bad', 15), ChatProtocolError)
  assert.throws(() => buf.append(undefined), ChatProtocolError)
  assert.equal(buf.size, 2)
  assert.deepEqual(buf.latestCursor(), { stream: 'chat', afterSequence: 2, cursor: 20 })

  const r0 = buf.replayAfter({ stream: 'chat', afterSequence: 0 })
  assert.equal(r0.gap, false)
  assert.deepEqual(r0.frames.map(f => f.data), ['one', 'two'])
  assert.throws(() => buf.replayAfter({ stream: 'other', afterSequence: 0 }), ChatProtocolError)

  // Feed pre-encoded replay chunks straight into reader()
  const r = reader({ stream: 'chat', afterSequence: 1, cursor: 10 }, String)
  const seen = []
  for (const chunk of buf.replayAfter(1).encoded) r.push(chunk, f => { seen.push(f.data) })
  assert.deepEqual(seen, ['two'])
  assert.deepEqual(r.cursor(), buf.latestCursor())

  // Byte-bounded eviction
  const sampleSize = encode({ stream: 'b', sequence: 1, data: '0123456789' }).byteLength
  const byteBuf = createReplayBuffer({ stream: 'b', maxFrames: 100, maxBytes: sampleSize * 2 + 4 })
  byteBuf.append('0123456789')
  byteBuf.append('0123456789')
  assert.equal(byteBuf.size, 2)
  assert.equal(byteBuf.evictedBefore(), 0)
  byteBuf.append('0123456789')
  assert.equal(byteBuf.size, 2)
  assert.equal(byteBuf.evictedBefore(), 2)
  assert.equal(byteBuf.replayAfter(0).gap, true)
  assert.equal(byteBuf.replayAfter(1).gap, false)
  assert.deepEqual(byteBuf.replayAfter(1).frames.map(f => f.sequence), [2, 3])
  // Oversized single frame rejected atomically without evicting existing entries
  assert.throws(() => byteBuf.append('x'.repeat(500)), ChatProtocolError)
  assert.equal(byteBuf.size, 2)
  assert.equal(byteBuf.latestCursor().afterSequence, 3)
})

test('50,000-frame ring-buffer eviction maintains bounded memory and exact eviction boundaries', () => {
  const maxFrames = 1024
  const total = 50_000
  const buf = createReplayBuffer({ stream: 'ring', maxFrames })
  for (let i = 1; i <= total; i++) {
    buf.append(`payload-${i}`, i * 2)
  }
  assert.equal(buf.size, maxFrames)
  assert.equal(buf.evictedBefore(), total - maxFrames + 1) // 48977
  const s = buf.stats()
  assert.equal(s.totalAppended, total)
  assert.equal(s.totalEvicted, total - maxFrames)
  assert.equal(s.peakFrames, maxFrames)
  assert.equal(s.latestSequence, total)
  assert.ok(!JSON.stringify(s).includes('payload-'))

  // Exact boundary check
  const gapRes = buf.replayAfter(total - maxFrames - 1) // 48975 -> evicted!
  assert.equal(gapRes.gap, true)
  assert.equal(gapRes.frames.length, 0)
  assert.equal(gapRes.earliestSequence, 48977)

  const exactRes = buf.replayAfter(total - maxFrames) // 48976 -> exact oldest retained window!
  assert.equal(exactRes.gap, false)
  assert.equal(exactRes.frames.length, maxFrames)
  assert.equal(exactRes.frames[0].sequence, 48977)
  assert.equal(exactRes.frames[maxFrames - 1].sequence, total)

  // Replay into reader starting at 48976 verifies every single sequence & cursor
  const r = reader({ stream: 'ring', afterSequence: 48976, cursor: 48976 * 2 }, String)
  let count = 0
  for (const chunk of exactRes.encoded) {
    r.push(chunk, f => {
      count++
      assert.equal(f.sequence, 48976 + count)
    })
  }
  assert.equal(count, maxFrames)
  assert.deepEqual(r.cursor(), buf.latestCursor())
})

test('readFrames enforces maxQueuedBytes backpressure and exposes payload-free stats()', async () => {
  const secretPayload = 'TOP_SECRET_TOKEN_XYZ'
  const f1 = encode({ stream: 'a', sequence: 1, data: secretPayload })
  const f2 = encode({ stream: 'a', sequence: 2, data: secretPayload })
  const line1Bytes = f1.byteLength - 1

  await assert.rejects(
    readFrames(source(f1), { cursor: start, parse: String, maxQueuedBytes: 0 }).next(),
    ChatProtocolError,
  )

  // Allow 1 frame in bytes, reject 2nd unacked frame
  const iter = readFrames(source(Buffer.concat([f1, f2])), {
    cursor: start,
    parse: String,
    maxQueuedFrames: 4,
    maxQueuedBytes: line1Bytes + 5,
  })
  const first = (await iter.next()).value
  assert.equal(iter.stats().queuedFrames, 1)
  assert.equal(iter.stats().queuedBytes, line1Bytes)
  assert.ok(!JSON.stringify(iter.stats()).includes(secretPayload))
  await assert.rejects(iter.next(), ChatProtocolError)
  assert.throws(first.ack, ChatProtocolError)

  // Acking frees byte budget for subsequent frames
  const iter2 = readFrames(source(Buffer.concat([f1, f1, f2])), {
    cursor: start,
    parse: String,
    maxQueuedFrames: 4,
    maxQueuedBytes: line1Bytes + 5,
  })
  const seen = []
  for await (const { frame: f, ack } of iter2) {
    seen.push(f.sequence)
    ack()
  }
  assert.deepEqual(seen, [1, 2])
  const st = iter2.stats()
  assert.equal(st.framesDelivered, 2)
  assert.equal(st.duplicatesSuppressed, 1)
  assert.equal(st.queuedFrames, 0)
  assert.equal(st.queuedBytes, 0)
  assert.equal(st.peakQueuedFrames, 1)
  assert.ok(!JSON.stringify(st).includes(secretPayload))

  // reader() stats also exclude payloads
  const r = reader(start, String)
  r.push(Buffer.concat([f1, f1, f2]), noop)
  const rs = r.stats()
  assert.equal(rs.framesDelivered, 2)
  assert.equal(rs.duplicatesSuppressed, 1)
  assert.equal(rs.bytesDecoded, f1.byteLength * 2 + f2.byteLength)
  assert.ok(!JSON.stringify(rs).includes(secretPayload))
})

test('readResumableFrames resumes automatically from last acked cursor with backoff, abort & error policy', async () => {
  const transient = Error('socket reset')
  const seen = []
  const reconnectEvents = []
  let connects = 0
  let droppedOnceAt2 = false

  async function* connect(cursor) {
    connects++
    const log = [1, 2, 3, 4].map(seq => encode({ stream: 'a', sequence: seq, cursor: seq * 10, data: `m${seq}` }))
    // Replay from afterSequence (replaying last acked frame too)
    for (let seq = Math.max(1, cursor.afterSequence); seq <= 4; seq++) {
      yield log[seq - 1]
      if (seq === 2 && !droppedOnceAt2) {
        droppedOnceAt2 = true
        throw transient
      }
    }
  }

  const stream = readResumableFrames(connect, {
    cursor: start,
    parse: String,
    maxReconnects: 3,
    backoffMs: attempt => attempt,
    onReconnect: info => reconnectEvents.push(info),
  })

  let lastCursor = start
  let skippedAckOnFirstSeq2 = false
  for await (const { frame: f, ack } of stream) {
    seen.push(f.sequence)
    // Simulate dropping before acking sequence 2 on first delivery:
    if (f.sequence === 2 && !skippedAckOnFirstSeq2) {
      skippedAckOnFirstSeq2 = true
      continue
    }
    lastCursor = ack()
  }
  assert.deepEqual(seen, [1, 2, 2, 3, 4])
  assert.deepEqual(lastCursor, { stream: 'a', afterSequence: 4, cursor: 40 })
  assert.equal(connects, 2)
  assert.equal(reconnectEvents.length, 1)
  assert.equal(reconnectEvents[0].cursor.afterSequence, 1) // resumed from last ACKED cursor!
  assert.equal(stream.stats().reconnects, 1)
  assert.equal(stream.stats().framesDelivered, 5) // seq 2 delivered twice (once unacked, once acked)

  // Protocol errors and parser errors are NOT retried by default
  let protoConnects = 0
  await assert.rejects(
    readResumableFrames(() => { protoConnects++; return source(Buffer.from('{\n')) }, {
      cursor: start, parse: String, maxReconnects: 3,
    }).next(),
    ChatProtocolError,
  )
  assert.equal(protoConnects, 1)

  const parseErr = Error('bad payload')
  let parseConnects = 0
  await assert.rejects(
    readResumableFrames(() => { parseConnects++; return source(wire(1)) }, {
      cursor: start, parse() { throw parseErr }, maxReconnects: 3,
    }).next(),
    e => e === parseErr,
  )
  assert.equal(parseConnects, 1)

  // maxReconnects cap stops retrying
  let failConnects = 0
  await assert.rejects(
    readResumableFrames(() => { failConnects++; throw transient }, {
      cursor: start, parse: String, maxReconnects: 2,
    }).next(),
    e => e === transient,
  )
  assert.equal(failConnects, 3)

  // Abort during backoff interrupts immediately without waiting for timer
  const ac = new AbortController()
  const abortReason = Error('cancel backoff')
  const t0 = performance.now()
  await assert.rejects(
    readResumableFrames(() => { throw transient }, {
      cursor: start,
      parse: String,
      maxReconnects: 3,
      backoffMs: 60_000,
      onReconnect: () => queueMicrotask(() => ac.abort(abortReason)),
      signal: ac.signal,
    }).next(),
    e => e === abortReason,
  )
  assert.ok(performance.now() - t0 < 500)
})

test('readResumableFrames recovers over live HTTP replayServer', async t => {
  const server = replayServer().listen(0, '127.0.0.1')
  t.after(() => { server.close(); server.closeAllConnections() })
  await once(server, 'listening')
  const url = `http://127.0.0.1:${server.address().port}/`

  let attempt = 0
  const seen = []
  const stream = readResumableFrames(
    async (cursor, signal) => {
      const drop = attempt++ === 0 ? 3 : 0
      const res = await fetch(`${url}?after=${cursor.afterSequence}&drop=${drop}`, { signal })
      assert.equal(res.status, 200)
      return res.body
    },
    { cursor: { stream: 'news', afterSequence: 0 }, parse: String, maxReconnects: 2 },
  )
  let finalCursor
  for await (const { frame: f, ack } of stream) {
    seen.push(f.sequence)
    finalCursor = ack()
  }
  assert.deepEqual(seen, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
  assert.deepEqual(finalCursor, { stream: 'news', afterSequence: 10, cursor: 30 })
  assert.equal(stream.stats().reconnects, 1)
})

test('createStreamMultiplexer enforces isolation, bounds, drain/ack modes, and optional onStreamError', () => {
  const mux = createStreamMultiplexer({
    parse: String,
    maxStreams: 2,
    maxQueuedFramesPerStream: 2,
    allowDynamicStreams: false,
    cursors: [{ stream: 's1', afterSequence: 0 }, { stream: 's2', afterSequence: 0 }],
  })

  // Rejects unknown stream when allowDynamicStreams: false
  assert.throws(() => mux.push(encode({ stream: 's3', sequence: 1, data: 'nope' })), ChatProtocolError)

  // Buffered mode (without onFrame) + drain + independent per-stream ack
  const m2 = createStreamMultiplexer({
    parse: String,
    maxStreams: 2,
    maxQueuedFramesPerStream: 2,
  })
  m2.push(encodeBatch([
    { stream: 'alpha', sequence: 1, cursor: 10, data: 'a1' },
    { stream: 'beta', sequence: 1, cursor: 5, data: 'b1' },
    { stream: 'alpha', sequence: 1, cursor: 10, data: 'a1-dup' },
    { stream: 'alpha', sequence: 2, cursor: 20, data: 'a2' },
  ]))
  // 3rd stream exceeds maxStreams: 2
  const m3 = createStreamMultiplexer({ parse: String, maxStreams: 2 })
  m3.push(encode({ stream: 'x', sequence: 1, data: '1' }))
  m3.push(encode({ stream: 'y', sequence: 1, data: '1' }))
  assert.throws(() => m3.push(encode({ stream: 'z', sequence: 1, data: '1' })), ChatProtocolError)
  // Unregistering frees capacity on a fresh mux
  const m4 = createStreamMultiplexer({ parse: String, maxStreams: 2 })
  m4.push(encode({ stream: 'x', sequence: 1, data: '1' }), d => { d.ack() })
  m4.push(encode({ stream: 'y', sequence: 1, data: '1' }), d => { d.ack() })
  assert.equal(m4.unregister('x'), true)
  m4.push(encode({ stream: 'z', sequence: 1, data: '1' }), d => { d.ack() })
  assert.equal(m4.cursor('z').afterSequence, 1)

  const betaItems = m2.drain('beta')
  const alphaItems = m2.drain('alpha')
  assert.equal(m2.drain('alpha').length, 0) // drain does not redeliver
  assert.equal(betaItems.length, 1)
  assert.equal(alphaItems.length, 2)
  // Out-of-order ack WITHIN alpha fails, while acking beta first succeeds
  assert.throws(() => alphaItems[1].ack(), ChatProtocolError)
  assert.deepEqual(betaItems[0].ack(), { stream: 'beta', afterSequence: 1, cursor: 5 })
  assert.deepEqual(alphaItems[0].ack(), { stream: 'alpha', afterSequence: 1, cursor: 10 })
  assert.deepEqual(alphaItems[1].ack(), { stream: 'alpha', afterSequence: 2, cursor: 20 })
  assert.equal(m2.stats('alpha').duplicatesSuppressed, 1)
  assert.equal(m2.stats('alpha').queuedFrames, 0)

  // onStreamError isolates a single stream's gap without disturbing sibling streams
  const isolatedErrors = []
  const mIso = createStreamMultiplexer({
    parse: String,
    onStreamError: (s, err) => isolatedErrors.push([s, err]),
  })
  const delivered = []
  mIso.push(encodeBatch([
    { stream: 'good', sequence: 1, data: 'g1' },
    { stream: 'bad', sequence: 5, data: 'gap!' },
    { stream: 'good', sequence: 2, data: 'g2' },
  ]), d => { delivered.push([d.stream, d.frame.sequence]); d.ack() })
  assert.deepEqual(delivered, [['good', 1], ['good', 2]])
  assert.equal(isolatedErrors.length, 1)
  assert.equal(isolatedErrors[0][0], 'bad')
  assert.ok(isolatedErrors[0][1] instanceof IncompleteChatStreamError)
  assert.equal(mIso.cursor('bad'), undefined)
  assert.equal(mIso.cursor('good').afterSequence, 2)
})

test('100 concurrent multiplexed streams x 1,000 interleaved frames with partial reconnects', () => {
  const numStreams = 100
  const perStream = 1_000
  const reconnectAt = 500
  const seen = new Map()
  for (let s = 0; s < numStreams; s++) seen.set(`stream-${s}`, 0)

  const makeBatch = (startSeq, endSeq) => {
    const list = []
    for (let seq = startSeq; seq <= endSeq; seq++) {
      for (let s = 0; s < numStreams; s++) {
        list.push({
          stream: `stream-${s}`,
          sequence: seq,
          cursor: seq * 4 + s,
          data: `${s}:${seq}`,
        })
      }
    }
    return encodeBatch(list)
  }

  // Phase 1: deliver sequences 1..500 interleaved + truncated frame 501 on connection 1
  const part1 = makeBatch(1, reconnectAt)
  const truncated = encode({ stream: 'stream-0', sequence: reconnectAt + 1, cursor: (reconnectAt + 1) * 4, data: '0:501' }).subarray(0, 15)
  const wire1 = Buffer.concat([part1, truncated])

  let mux = createStreamMultiplexer({
    parse: String,
    maxStreams: numStreams,
    maxQueuedFramesPerStream: 4,
  })
  const onFrame = d => {
    const prev = seen.get(d.stream)
    assert.equal(d.frame.sequence, prev + 1)
    assert.equal(d.frame.data, `${d.stream.slice(7)}:${d.frame.sequence}`)
    seen.set(d.stream, d.frame.sequence)
    d.ack()
  }

  // Feed in arbitrary 4 KiB + uneven chunks
  for (let off = 0; off < wire1.byteLength;) {
    const step = 307 + ((off * 17) % 4096)
    mux.push(wire1.subarray(off, Math.min(wire1.byteLength, off + step)), onFrame)
    off += step
  }
  const savedCursors = mux.cursors()
  assert.equal(savedCursors.size, numStreams)
  for (let s = 0; s < numStreams; s++) {
    assert.equal(savedCursors.get(`stream-${s}`).afterSequence, reconnectAt)
  }

  // Phase 2: reconnect with overlap replay (498..500 duplicated!) + 501..1000
  const wire2 = makeBatch(reconnectAt - 2, perStream)
  mux = createStreamMultiplexer({
    parse: String,
    maxStreams: numStreams,
    maxQueuedFramesPerStream: 4,
    allowDynamicStreams: false,
    cursors: savedCursors.values(),
  })
  for (let off = 0; off < wire2.byteLength;) {
    const step = 509 + ((off * 13) % 8192)
    mux.push(wire2.subarray(off, Math.min(wire2.byteLength, off + step)), onFrame)
    off += step
  }
  mux.finish(onFrame)

  for (let s = 0; s < numStreams; s++) {
    const name = `stream-${s}`
    assert.equal(seen.get(name), perStream)
    assert.equal(mux.cursor(name).afterSequence, perStream)
    assert.equal(mux.stats(name).duplicatesSuppressed, 3)
  }
  const st = mux.stats()
  assert.equal(st.activeStreams, numStreams)
  assert.equal(st.framesDelivered, numStreams * (perStream - reconnectAt))
  assert.equal(st.duplicatesSuppressed, numStreams * 3)
  assert.equal(st.peakQueuedFrames, 1)
})

test('200,000-frame random-split stress test with forced reconnects has 0 gaps, 0 dupes, bounded heap', () => {
  const total = 200_000
  const segmentSize = 10_000
  let seed = 0x10cafe
  const rand = limit => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % limit
  }

  let cursor = { stream: 'stress', afterSequence: 0 }
  let delivered = 0
  let reconnects = 0
  const heapBefore = process.memoryUsage().heapUsed
  let heapPeak = heapBefore

  while (cursor.afterSequence < total) {
    const startSeq = Math.max(1, cursor.afterSequence - 1) // overlap replay last 2 frames
    const endSeq = Math.min(total, cursor.afterSequence + segmentSize)
    const batch = new Array(endSeq - startSeq + 1)
    for (let seq = startSeq; seq <= endSeq; seq++) {
      batch[seq - startSeq] = { stream: 'stress', sequence: seq, cursor: seq * 2, data: `s-${seq}-雨` }
    }
    let chunkWire = encodeBatch(batch)
    if (endSeq < total) {
      // Append a truncated frame to simulate mid-frame disconnect
      const partial = encode({ stream: 'stress', sequence: endSeq + 1, cursor: (endSeq + 1) * 2, data: `s-${endSeq + 1}-雨` }).subarray(0, 1 + rand(20))
      chunkWire = Buffer.concat([chunkWire, partial])
    }

    const r = reader(cursor, String)
    const accept = f => {
      assert.equal(f.sequence, ++delivered)
    }
    for (let off = 0; off < chunkWire.byteLength;) {
      const next = Math.min(chunkWire.byteLength, off + 1 + rand(1024))
      r.push(chunkWire.subarray(off, next), accept)
      off = next
    }
    if (endSeq === total) r.finish(accept)
    else reconnects++
    cursor = r.cursor()
    heapPeak = Math.max(heapPeak, process.memoryUsage().heapUsed)
  }

  assert.equal(delivered, total)
  assert.equal(cursor.afterSequence, total)
  assert.equal(cursor.cursor, total * 2)
  assert.equal(reconnects, 19)
  // Bounded heap sanity check (steady-state heap growth stays far below proportional 200k-frame retention)
  assert.ok((heapPeak - heapBefore) < 256 * 1024 * 1024)
})

// --- Round 3: Performance Fast-Path Parity & Edge-Case Tests ---

test('direct UTF-8 encoder matches TextEncoder(JSON.stringify) byte-for-byte across all 65,536 BMP code units and surrogates', () => {
  const enc = new TextEncoder()
  const dec = new TextDecoder('utf-8', { fatal: true })

  // Group all 65,536 BMP code units into 256 strings of 256 code units each
  // (covers every control char 0x00..0x1F, quote, backslash, ASCII, 2-byte, 3-byte, and lone surrogates 0xD800..0xDFFF).
  const batch = []
  for (let block = 0; block < 256; block++) {
    let s = ''
    for (let j = 0; j < 256; j++) s += String.fromCharCode(block * 256 + j)
    const f = { stream: 'bmp', sequence: block + 1, data: s }
    const got = encode(f)
    const want = enc.encode(JSON.stringify(f) + '\n')
    assert.equal(Object.getPrototypeOf(got), Uint8Array.prototype)
    assert.equal(got.byteOffset, 0)
    assert.equal(got.buffer.byteLength, got.byteLength)
    assert.deepEqual(got, want, `mismatch in BMP block ${block}`)
    assert.deepEqual(JSON.parse(dec.decode(got)), f)
    batch.push(f)
  }
  const batchGot = encodeBatch(batch)
  const batchWant = Buffer.concat(batch.map(f => enc.encode(JSON.stringify(f) + '\n')))
  assert.equal(Object.getPrototypeOf(batchGot), Uint8Array.prototype)
  assert.equal(batchGot.byteOffset, 0)
  assert.equal(batchGot.buffer.byteLength, batchGot.byteLength)
  assert.deepEqual(Buffer.from(batchGot), batchWant)

  // Surrogate edge cases: valid astral pairs, double high + low, low + high, boundary lone surrogates
  const trickyStrings = [
    '\uD800\uDC00',           // U+10000
    '\uD83C\uDF0D',           // 🌍
    '\uDBFF\uDFFF',           // U+10FFFF
    '\uD800\uD83C\uDF0D',     // lone high + valid pair
    '\uD83C\uDF0D\uDC00',     // valid pair + lone low
    '\uDC00\uD800',           // reversed surrogates (both lone)
    'prefix\uD83D',           // trailing lone high
    '\uDC00suffix',           // leading lone low
    '\u0000\b\t\n\u000b\f\r\u001f"\\/\x7f\u2028\u2029\uFEFF',
  ]
  for (let i = 0; i < trickyStrings.length; i++) {
    const f = { stream: trickyStrings[i] || 's', sequence: i + 1, cursor: i + 10, data: trickyStrings[i] }
    const got = encode(f)
    const want = enc.encode(JSON.stringify(f) + '\n')
    assert.deepEqual(got, want)
    // Round-trip through reader()
    const r = reader({ stream: f.stream, afterSequence: i }, v => v)
    let out
    r.push(got, fr => { out = fr })
    assert.deepEqual(out, f)
  }
})

test('encode and encodeBatch handle boundary integers, primitives, huge payloads, null proto, and prototype pollution', () => {
  const enc = new TextEncoder()
  const samples = [
    { stream: 'p', sequence: 1, data: '' },
    { stream: 'p', sequence: 9, cursor: 10, data: 0 },
    { stream: 'p', sequence: 10, cursor: 99, data: -0 },
    { stream: 'p', sequence: 100, cursor: 2147483647, data: -9007199254740991 },
    { stream: 'p', sequence: 2147483648, cursor: 9007199254740991, data: 9007199254740991 },
    { stream: 'p', sequence: 9007199254740991, data: 3.141592653589793 },
    { stream: 'p', sequence: 1, data: 1e-25 },
    { stream: 'p', sequence: 1, data: NaN },
    { stream: 'p', sequence: 1, data: Infinity },
    { stream: 'p', sequence: 1, data: -Infinity },
    { stream: 'p', sequence: 1, data: true },
    { stream: 'p', sequence: 1, data: false },
    { stream: 'p', sequence: 1, data: null },
    { stream: 'p', sequence: 1, cursor: undefined, data: 'no-cursor' },
    { stream: 'p', sequence: 1, data: 'x'.repeat(2500) },
    { stream: 's'.repeat(2500), sequence: 1, data: 'big-stream-雨' },
    { stream: 'p', sequence: 1, data: 'y'.repeat(20000) },
    { stream: 'p', sequence: 1, data: 'extra-key', extra: 42 },
  ]

  const nullProto = Object.assign(Object.create(null), { stream: 'np', sequence: 1, data: 'ok' })
  samples.push(nullProto)

  for (const f of samples) {
    const got = encode(f)
    const want = enc.encode(JSON.stringify(f) + '\n')
    assert.equal(Object.getPrototypeOf(got), Uint8Array.prototype)
    assert.equal(got.byteOffset, 0)
    assert.equal(got.buffer.byteLength, got.byteLength)
    assert.deepEqual(got, want)
  }

  const batchGot = encodeBatch(samples)
  const batchWant = Buffer.concat(samples.map(f => enc.encode(JSON.stringify(f) + '\n')))
  assert.equal(Object.getPrototypeOf(batchGot), Uint8Array.prototype)
  assert.equal(batchGot.byteOffset, 0)
  assert.equal(batchGot.buffer.byteLength, batchGot.byteLength)
  assert.deepEqual(Buffer.from(batchGot), batchWant)

  // Mutating getter on huge (>2048 char) payload still read exactly once in encode & encodeBatch
  for (const fn of [f => encode(f), f => encodeBatch([f])]) {
    let reads = 0
    const bigGetterFrame = {
      stream: 'g',
      sequence: 1,
      get data() { return ++reads === 1 ? 'z'.repeat(3000) : undefined },
    }
    const bytes = fn(bigGetterFrame)
    assert.equal(reads, 1)
    assert.equal(JSON.parse(new TextDecoder().decode(bytes)).data.length, 3000)
  }

  // Enumerable property on Object.prototype must not poison plain-frame fast path
  Object.defineProperty(Object.prototype, '__orcs_test_proto_prop__', {
    value: 'inherited',
    enumerable: true,
    configurable: true,
  })
  try {
    const clean = encode({ stream: 'p', sequence: 1, data: 'ok' })
    assert.equal(new TextDecoder().decode(clean), '{"stream":"p","sequence":1,"data":"ok"}\n')
    assert.throws(() => encode({ stream: 'p', sequence: 1 }), ChatProtocolError)
  } finally {
    delete Object.prototype.__orcs_test_proto_prop__
  }
})

test('canonical decoder fast path rejects all invalid JSON/frame shapes and matches fallback on non-canonical frames', () => {
  const invalidLines = [
    '{"stream":"a","sequence":1,"data":"ctrl\x01char"}\n',
    '{"stream":"a\tb","sequence":1,"data":"ok"}\n',
    '{"stream":"a","sequence":01,"data":"ok"}\n',
    '{"stream":"a","sequence":1,"cursor":05,"data":"ok"}\n',
    '{"stream":"a","sequence":0,"data":"ok"}\n',
    '{"stream":"a","sequence":1,"cursor":0,"data":"ok"}\n',
    '{"stream":"a","sequence":9007199254740992,"data":"ok"}\n',
    '{"stream":"a","sequence":1,"cursor":9007199254740992,"data":"ok"}\n',
    '{"stream":"a","sequence":1,"data":"ok","stream":""}\n',
    '{"stream":"","sequence":1,"data":"ok"}\n',
    '{"stream":"a","sequence":1,"data":"}\n',
    '{"stream":"a","sequence":1,"data":"ok"} trailing\n',
  ]
  for (const line of invalidLines) {
    assert.throws(() => reader({ stream: 'a', afterSequence: 0 }, v => v).push(Buffer.from(line), noop), ChatProtocolError, `should reject: ${JSON.stringify(line)}`)
  }

  // Valid non-canonical frames must parse identically via fallback
  const nonCanonical = [
    '{"data":"escaped\\n\\"\\\\\\u0041","sequence":1,"stream":"a"}\n',
    ' { "stream" : "a" , "sequence" : 2 , "cursor" : 10 , "data" : "spaced" } \n',
    '{"stream":"a","sequence":3,"data":"with-extra","extra":true}\n',
    '{"stream":"a","sequence":4,"data":{"nested":[1,true,null]}}\n',
  ]
  const seen = []
  const r = reader({ stream: 'a', afterSequence: 0 }, v => v)
  r.push(Buffer.from(nonCanonical.join('')), f => { seen.push([f.sequence, f.cursor, f.data]) })
  assert.deepEqual(seen, [
    [1, undefined, 'escaped\n"\\A'],
    [2, 10, 'spaced'],
    [3, undefined, 'with-extra'],
    [4, undefined, { nested: [1, true, null] }],
  ])
})

test('decoder partial-line buffer grows cleanly past 512 B and large batch BOM/UTF-8 fallback stay exact', () => {
  for (const len of [511, 512, 513, 1500, 9000]) {
    const payload = 'a'.repeat(len)
    const bytes = Buffer.from(payload + '\n')
    const d = new ChatNdjsonDecoder()
    const out = []
    // Feed in 300-byte chunks to force partial-line buffer allocation and growth
    for (let off = 0; off < bytes.length; off += 300) {
      d.pushEach(bytes.subarray(off, Math.min(bytes.length, off + 300)), l => out.push(l))
    }
    assert.deepEqual(out, [payload])
    assert.equal(d.bufferedBytes, 0)
    assert.equal(d.decodedBytes, len + 1)
  }

  // Large batch (> 1 KiB) with per-line BOMs on first, middle, and final line + double BOM
  const lines = Array.from({ length: 30 }, (_, i) => `line-${i}-雨-${'x'.repeat(40)}`)
  const bomWire = Buffer.from(
    '\uFEFF' + lines[0] + '\n' +
    '\uFEFF\uFEFF' + lines[1] + '\n' +
    lines.slice(2, 29).join('\n') + '\n' +
    '\uFEFF' + lines[29] + '\n',
  )
  const dBatch = new ChatNdjsonDecoder()
  const gotBatch = []
  dBatch.pushEach(bomWire, l => gotBatch.push(l))
  assert.equal(gotBatch[0], lines[0])
  assert.equal(gotBatch[1], '\uFEFF' + lines[1])
  assert.equal(gotBatch[29], lines[29])
  assert.equal(gotBatch.length, 30)
})

test('replayBuffer primitive fast path matches JSON semantics and chunked replayAfter handles >64 KiB and oversized frames', () => {
  const rb = createReplayBuffer({ stream: 'prim', maxFrames: 32 })
  const eNegZero = rb.append(-0)
  assert.ok(Object.is(eNegZero.frame.data, 0))
  const eNaN = rb.append(NaN)
  assert.equal(eNaN.frame.data, null)
  const eInf = rb.append(Infinity)
  assert.equal(eInf.frame.data, null)
  const eLone = rb.append('\uD800')
  assert.equal(eLone.frame.data, '\uD800')
  const eEmoji = rb.append('雨 🌍')
  assert.equal(eEmoji.frame.data, '雨 🌍')
  const eBool = rb.append(false)
  assert.equal(eBool.frame.data, false)
  const eNull = rb.append(null)
  assert.equal(eNull.frame.data, null)
  assert.throws(() => rb.append(1n), ChatProtocolError)
  assert.throws(() => rb.append(() => {}), ChatProtocolError)
  assert.throws(() => rb.append(Symbol('x')), ChatProtocolError)
  assert.equal(rb.size, 7)

  const replayed = rb.replayAfter(0)
  assert.equal(replayed.gap, false)
  assert.deepEqual(
    replayed.frames.map(f => f.data),
    [0, null, null, '\uD800', '雨 🌍', false, null],
  )
  assert.ok(Object.is(replayed.frames[0].data, 0))

  // Test replayAfter across multiple 64 KiB decode scratch chunks AND a >64 KiB single frame
  const bigRb = createReplayBuffer({ stream: 'big', maxFrames: 500 })
  const expectedData = []
  for (let i = 1; i <= 250; i++) {
    const val = i === 125 ? 'H'.repeat(70_000) : `chunk-${i}-雨-${'z'.repeat(600)}`
    expectedData.push(val)
    bigRb.append(val, i * 10)
  }
  const bigReplay = bigRb.replayAfter(0)
  assert.equal(bigReplay.gap, false)
  assert.equal(bigReplay.frames.length, 250)
  assert.equal(bigReplay.encoded.length, 250)
  for (let i = 0; i < 250; i++) {
    assert.equal(bigReplay.frames[i].sequence, i + 1)
    assert.equal(bigReplay.frames[i].cursor, (i + 1) * 10)
    assert.equal(bigReplay.frames[i].data, expectedData[i])
    assert.equal(Object.getPrototypeOf(bigReplay.encoded[i]), Uint8Array.prototype)
  }
  // Mutating returned replay copies never corrupts subsequent replayAfter
  bigReplay.encoded[0][0] = 0
  bigReplay.encoded[124][0] = 0
  const bigReplay2 = bigRb.replayAfter(0)
  assert.equal(bigReplay2.encoded[0][0], 123)
  assert.equal(bigReplay2.encoded[124][0], 123)
  assert.equal(bigReplay2.frames[124].data.length, 70_000)
})
