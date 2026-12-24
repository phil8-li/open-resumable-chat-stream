import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { getEventListeners } from 'node:events'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'
import { ChatProtocolError, createStreamMultiplexer, ReplayWindowExpiredError, StreamInterruptedError } from './dist/index.js'
import { FrameScanner } from './dist/scanner.js'
import { createStreamSession } from './dist/session.js'

const timed = { timeout: 20_000 }

const text = new TextEncoder()
const line = (stream, sequence, data = 'x', extra = {}) => text.encode(JSON.stringify({ stream, sequence, ...extra, data }) + '\n')
const join = (...parts) => new Uint8Array(Buffer.concat(parts.flat()))
const part = (stream, sequence, n, of, piece, extra = {}) =>
  text.encode(JSON.stringify({ stream, sequence, ...extra, part: n, parts: of, text: piece }) + '\n')
const notice = (stream, fields) => text.encode(JSON.stringify({ stream, notice: 'expired', requested: 0, earliest: 5, latest: 9, ...fields }) + '\n')
const EMPTY = new Uint8Array(0)
const turns = async (n = 5) => { for (let i = 0; i < n; i++) await new Promise(r => setImmediate(r)) }
const until = async condition => {
  for (const start = Date.now(); !condition();) {
    if (Date.now() - start > 30_000) throw new Error(`never true: ${condition}`)
    await new Promise(r => setTimeout(r, 1))
  }
}

/** Lines of one value cut into `count` parts, from sequence `first`. */
function cut(stream, first, value, count, extra = {}, every = {}) {
  const json = JSON.stringify(value), size = Math.ceil(json.length / count), lines = []
  const of = Math.ceil(json.length / size)
  for (let i = 0; i < of; i++) {
    lines.push(part(stream, first + i, i + 1, of, json.slice(i * size, (i + 1) * size), { ...every, ...(i === of - 1 && extra) }))
  }
  return lines
}

function isolated(options = {}) {
  const errors = [], requests = []
  const mux = createStreamMultiplexer({
    parse: v => v, isolate: true,
    onStreamError: (stream, error) => errors.push([stream, error.code ?? error.message]),
    onRequest: request => requests.push(request),
    ...options,
  })
  return { mux, errors, requests, take: () => requests.splice(0) }
}

function random(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

/** A minimal sender: a position and a limit per stream over plain arrays of lines. */
function sender(logs) {
  const lanes = new Map(), stopped = []
  return {
    lanes, stopped,
    request(r) {
      if (r.type === 'open') lanes.set(r.stream, { at: r.afterSequence, through: r.through ?? Infinity })
      else if (r.type === 'window') { const lane = lanes.get(r.stream); if (lane) lane.through = Math.max(lane.through, r.through) }
      else { lanes.delete(r.stream); if (r.type === 'cancel') stopped.push(r.stream) }
    },
    ready: () => [...lanes].filter(([s, l]) => l.at < Math.min(l.through, logs.get(s)?.length ?? 0)).map(([s]) => s),
    take(stream) { return logs.get(stream)[lanes.get(stream).at++] },
  }
}

test('R08 a full stream parks and opens again; before 0.2.0 it stops its siblings or loses its own events', () => {
  const siblings = 99, rounds = 300
  const round = s => join(line('slow', s), Array.from({ length: siblings }, (_, i) => line(`live${i}`, s)))
  for (const onStreamError of [undefined, () => {}]) {
    let live = 0, slow = 0
    const mux = createStreamMultiplexer({ parse: String, onStreamError })
    for (let s = 1; s <= rounds; s++) {
      try { mux.push(round(s), d => { if (d.stream === 'slow') slow++; else { live++; d.ack() } }) } catch {}
    }
    assert.equal(slow, 64)
    assert.equal(live, onStreamError ? siblings * rounds : siblings * 64)
  }

  const { mux, errors, take } = isolated()
  mux.register({ stream: 'slow', afterSequence: 0 })
  assert.deepEqual(take(), [{ type: 'open', stream: 'slow', afterSequence: 0, through: 64 }])
  let live = 0
  const held = [], got = []
  const accept = d => {
    if (d.stream !== 'slow') { live++; d.ack() } else { got.push(d.frame.sequence); held.push(d.ack) }
  }
  for (let s = 1; s <= rounds; s++) mux.push(round(s), accept)
  assert.equal(live, siblings * rounds)
  assert.equal(got.length, 64)
  assert.equal(mux.stats('slow').state, 'parked')
  assert.equal(mux.stats().parkedStreams, 1)
  assert.equal(mux.stats().parkedFramesDropped, rounds - 64)
  assert.deepEqual(errors, [])
  take()
  for (let i = 0; i < 31; i++) held.shift()()
  assert.deepEqual(take(), [], 'more than half of the queue is still open')
  held.shift()()
  assert.deepEqual(take(), [{ type: 'open', stream: 'slow', afterSequence: 64, through: 96 }])
  assert.equal(mux.stats('slow').state, 'rejoining')
  mux.push(line('slow', rounds + 1), accept) // was already on the wire
  assert.equal(got.length, 64)
  for (const ack of held.splice(0)) ack()
  for (let s = 65; s <= rounds; s++) mux.push(line('slow', s), d => { got.push(d.frame.sequence); d.ack() })
  assert.deepEqual(got, Array.from({ length: rounds }, (_, i) => i + 1))
  assert.equal(mux.stats('slow').state, 'live')

  // A stream that leaves while it is parked or failed is not counted any more.
  const counts = () => { const { activeStreams, parkedStreams, failedStreams } = mux.stats(); return [activeStreams, parkedStreams, failedStreams] }
  for (const leave of ['cancel', 'unregister']) {
    mux.push(join(Array.from({ length: 65 }, (_, i) => line(leave, i + 1)), line(`${leave} failed`, 2)))
    assert.deepEqual(counts(), [102, 1, 1])
    mux[leave](leave)
    mux[leave](`${leave} failed`)
    assert.deepEqual(counts(), [100, 0, 0])
  }
  mux.close()
  assert.deepEqual(counts(), [0, 0, 0])
})

test('R09 one multiplexer crosses reconnects with its queues, open acks and cancels; before 0.2.0 a half line stops it', () => {
  const old = createStreamMultiplexer({ parse: String })
  old.push(line('a', 1).subarray(0, 15))
  assert.throws(() => old.push(line('a', 1)), { code: 'INVALID_JSON' })
  assert.throws(() => old.push(line('b', 1)), { code: 'READER_CLOSED' })
  assert.deepEqual(old.reconnect(), []) // the new call revives even this one
  assert.equal(old.push(line('b', 1)), 1)

  const { mux, take } = isolated()
  for (const [stream, priority] of [['a', 'background'], ['b'], ['c'], ['d', 'interactive']]) mux.register({ stream, afterSequence: 0 }, { priority })
  const acks = []
  mux.push(join(line('a', 1), line('b', 1), line('c', 1), line('d', 1)), d => { acks.push(d.ack) })
  mux.cancel('c')
  mux.push(line('a', 2).subarray(0, 15))
  take()
  assert.deepEqual(mux.reconnect(), [
    { type: 'cancel', stream: 'c' },
    { type: 'open', stream: 'd', afterSequence: 1, through: 64, priority: 'interactive' },
    { type: 'open', stream: 'b', afterSequence: 1, through: 64 },
    { type: 'open', stream: 'a', afterSequence: 1, through: 64, priority: 'background' },
  ])
  assert.deepEqual(mux.reconnect().map(r => r.type), ['cancel', 'open', 'open', 'open'], 'the last connection never answered')
  assert.deepEqual(acks[0](), { stream: 'a', afterSequence: 1 }) // from the old connection
  const seen = []
  mux.push(join(line('c', 2), line('a', 1), line('a', 2), line('b', 2)), d => { seen.push(d.stream + d.frame.sequence) })
  assert.deepEqual(seen, ['a2', 'b2'])
  assert.ok(mux.isCancelled('c'))
  assert.equal(mux.stats().duplicatesSuppressed, 1)
  assert.equal(mux.stats().totalStreamsCreated, 4)
  assert.equal(mux.finish(), 0)
  assert.throws(() => mux.push(EMPTY), { code: 'READER_CLOSED' })
  assert.deepEqual(mux.reconnect().map(r => r.type), ['open', 'open', 'open'], 'the sender knows about the cancel')
  assert.equal(mux.push(line('a', 3)), 1)
  mux.close()
  assert.throws(() => mux.reconnect(), { code: 'READER_CLOSED' })
})

test('R10 finished streams free their place and stay finished; before 0.2.0 the 1,025th task is refused', () => {
  const old = createStreamMultiplexer({ parse: String, maxStreams: 8 })
  for (let i = 0; i < 8; i++) old.push(line(`t${i}`, 1), d => { d.ack() })
  assert.throws(() => old.push(line('t8', 1)), { code: 'STREAM_LIMIT' })

  for (const isolate of [false, true]) {
    const events = [], errors = []
    const mux = createStreamMultiplexer({
      parse: String, maxStreams: 8, isolate, onStreamError: (s, e) => errors.push([s, e.code]),
      onDiagnostic: e => events.push(e.type),
    })
    for (let i = 0; i < 3000; i++) mux.push(line(`t${i}`, 1, 'x', { epoch: 'r1', end: 'completed' }), d => { d.ack() })
    assert.equal(mux.stats().activeStreams, 0)
    assert.equal(mux.stats().endedStreams, 3000)
    assert.deepEqual(events, [], 'a host of 0.1.0 knows two event types and sees no other')
    assert.equal(mux.ended('t2999'), 'completed')
    assert.deepEqual(mux.cursor('t2999'), { stream: 't2999', afterSequence: 1, epoch: 'r1' })
    assert.deepEqual(mux.ack('t2999', 1), { stream: 't2999', afterSequence: 1, epoch: 'r1' })
    // A late duplicate does not bring the task back. A new run with the same name does.
    assert.equal(mux.push(line('t2999', 1, 'x', { epoch: 'r1', end: 'completed' }), () => assert.fail()), 0)
    assert.equal(mux.stats().duplicatesSuppressed, 1)
    mux.push(join(line('t2999', 2, 'x', { epoch: 'r1' }), line('t2999', 3, 'x', { epoch: 'r1' })), () => assert.fail())
    assert.deepEqual(errors, isolate ? [['t2999', 'STREAM_ENDED']] : [['t2999', 'STREAM_ENDED'], ['t2999', 'STREAM_ENDED']])
    assert.equal(mux.push(line('t2999', 1, 'x', { epoch: 'r2' }), d => { d.ack() }), 1)
    assert.equal(mux.ended('t2999'), undefined)
  }
})

test('R10 the memory of finished streams is bounded, and an ended stream waits for its last ack', () => {
  const { mux, take } = isolated({ maxCancelledStreams: 2 })
  mux.register({ stream: 'a', afterSequence: 0 })
  const open = []
  mux.push(join(line('a', 1), line('a', 2, 'x', { end: 'failed' })), d => { open.push(d) })
  assert.equal(mux.ended('a'), undefined)
  assert.deepEqual(mux.reconnect(), [], 'nothing is missing')
  open[0].ack()
  assert.equal(mux.stats().activeStreams, 1)
  assert.deepEqual(open[1].ack(), { stream: 'a', afterSequence: 2 })
  assert.deepEqual(open[0].ack(), { stream: 'a', afterSequence: 1 })
  assert.equal(mux.ended('a'), 'failed')
  assert.equal(mux.stats().activeStreams, 0)
  for (const stream of ['b', 'c']) mux.push(line(stream, 1, 'x', { end: 'completed' }), d => { d.ack() })
  assert.equal(mux.ended('a'), undefined)
  assert.equal(mux.ended('b'), 'completed')
  take()
  // A reader that resumes at the end gets the last event again and learns that it is over.
  mux.register({ stream: 'z', afterSequence: 7, cursor: 9 })
  assert.equal(mux.push(line('z', 7, 'x', { cursor: 9, epoch: 'r1', end: 'cancelled' }), () => assert.fail()), 0)
  assert.equal(mux.ended('z'), 'cancelled')
  assert.deepEqual(mux.cursor('z'), { stream: 'z', afterSequence: 7, cursor: 9, epoch: 'r1' })
})

test('R13 maxQueuedBytes limits the total; before 0.2.0 128 streams queue without a limit', () => {
  const data = 'x'.repeat(1000)
  const fill = mux => { for (let s = 1; s <= 32; s++) for (let i = 0; i < 128; i++) mux.push(line(`s${i}`, s, data)) }
  const old = createStreamMultiplexer({ parse: String })
  fill(old)
  assert.ok(old.stats().queuedBytes > 4_000_000)

  // Without isolate the new limit works like the limit for one stream: the line waits.
  const size = line('a', 1, data).byteLength - 1
  const strict = createStreamMultiplexer({ parse: String, maxQueuedBytes: 2 * size })
  assert.throws(() => strict.push(join(line('a', 1, data), line('b', 1, data), line('c', 1, data))), { code: 'QUEUE_BYTE_LIMIT' })
  assert.equal(strict.stats().bufferedBytes, size)
  strict.drain('a')[0].ack()
  assert.equal(strict.push(EMPTY), 1)
  assert.throws(() => strict.push(line('d', 1, 'y'.repeat(3000))), { code: 'QUEUE_BYTE_LIMIT' })
  assert.equal(strict.stats().bufferedBytes, 0)

  const { mux, errors } = isolated({ maxQueuedBytes: 100_000 })
  fill(mux)
  assert.ok(mux.stats().peakQueuedBytes <= 100_000)
  assert.deepEqual(errors, [])
  // One stream may use half, and a new stream always finds room.
  const { mux: one } = isolated({ maxQueuedBytes: 100_000, maxQueuedFramesPerStream: 1000 })
  for (let s = 1; s <= 200; s++) one.push(line('big', s, data))
  assert.ok(one.stats('big').queuedBytes <= 50_000 && one.stats('big').queuedBytes > 47_000)
  assert.equal(one.push(line('new', 1, data)), 1)
  assert.equal(createStreamMultiplexer({ parse: String, isolate: true, onStreamError() {} }).stats().parkedStreams, 0)
})

test('R20 the caller may reuse its buffer after an error', () => {
  const mux = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  const pool = new Uint8Array(4096)
  const read = bytes => { pool.fill(0); pool.set(bytes); return pool.subarray(0, bytes.length) }
  const got = [], b2 = line('b', 2, 'second')
  let held
  const accept = d => { got.push(d.stream + d.frame.sequence); if (d.stream === 'b') d.ack(); else held = d.ack }
  assert.throws(() => mux.push(read(join(line('a', 1), line('a', 2), line('b', 1), b2.subarray(0, 12))), accept), { code: 'QUEUE_FRAME_LIMIT' })
  held()
  mux.push(read(join(b2.subarray(12), [3, 4, 5].map(s => line('b', s)))), accept)
  assert.deepEqual(got, ['a1', 'a2', 'b1', 'b2', 'b3', 'b4', 'b5'])
})

test('R21 a bad envelope or a throwing callback fails or repeats one stream; before 0.2.0 it ends all or wedges one', () => {
  const bad = text.encode('{"stream":"bad","sequence":1}\n')
  const old = createStreamMultiplexer({ parse: String, onStreamError() {} })
  assert.throws(() => old.push(bad), { code: 'INVALID_FRAME' })
  assert.throws(() => old.push(line('good', 1)), { code: 'READER_CLOSED' })

  const { mux, errors, take } = isolated()
  mux.push(join(line('good', 1), bad, bad, line('bad', 2), line('good', 2)), d => { d.ack() })
  assert.deepEqual(errors, [['bad', 'INVALID_FRAME']])
  assert.equal(mux.cursor('good').afterSequence, 2)
  assert.equal(mux.stats('bad').state, 'failed')
  assert.equal(mux.stats().failedStreams, 1)
  assert.equal(mux.stats().parkedFramesDropped, 2)
  assert.deepEqual(mux.reconnect().map(r => r.stream), ['good'])
  assert.throws(() => mux.push(text.encode('{"sequence":1,"data":1}\n')), { code: 'INVALID_FRAME' })
  assert.throws(() => mux.push(EMPTY), { code: 'READER_CLOSED' })
  mux.reconnect()
  take()
  mux.resync({ stream: 'bad', afterSequence: 4 })
  assert.deepEqual(take(), [{ type: 'open', stream: 'bad', afterSequence: 4, through: 68 }])
  assert.equal(mux.push(join(line('bad', 6), line('bad', 5)), d => { d.ack() }), 1)

  // The event of a throwing callback comes back through drain(), with the events that follow it.
  const failing = isolated()
  failing.mux.push(join(line('s', 1), line('s', 2), line('t', 1)), d => { if (d.stream === 's') throw new Error('render failed'); d.ack() })
  assert.deepEqual(failing.errors, [['s', 'render failed']])
  assert.deepEqual(failing.mux.ready(), ['s'])
  const again = failing.mux.drain('s')
  assert.deepEqual(again.map(d => d.frame.sequence), [1, 2])
  for (const d of again) d.ack()
  assert.equal(failing.mux.push(line('s', 3), d => { d.ack() }), 1)
  assert.equal(failing.mux.cursor('s').afterSequence, 3)
})

test('one failed stream reports once; resync() and a new run start it again', () => {
  const { mux, errors, take } = isolated({ parse: v => { if (v === 'boom') throw new TypeError('no'); return v } })
  mux.register({ stream: 'a', afterSequence: 3, epoch: 'r1' })
  mux.register({ stream: 'b', afterSequence: 0 })
  take()
  const open = []
  const accept = d => { open.push(d) }
  mux.push(join(line('a', 4, 1, { epoch: 'r1' }), line('a', 5, 2, { epoch: 'r2' }), line('a', 6, 3, { epoch: 'r2' }), line('b', 1)), accept)
  assert.deepEqual(errors, [['a', 'REPLAY_WINDOW_EXPIRED']])
  assert.equal(mux.stats('b').queuedFrames, 1)
  mux.resync({ stream: 'a', afterSequence: 10, epoch: 'r2' })
  assert.deepEqual(take(), [{ type: 'open', stream: 'a', afterSequence: 10, epoch: 'r2', through: 74 }])
  assert.throws(open[0].ack, { code: 'INVALID_ACK' })
  assert.equal(mux.stats('a').queuedFrames, 0)
  // Lines of the old run are still on the wire, one of them with the number that comes next.
  assert.equal(mux.push(join(line('a', 11, 'old', { epoch: 'r1' }), line('a', 7, 'old', { epoch: 'r1' }), line('a', 11, 'new', { epoch: 'r2' })), accept), 1)
  assert.equal(open.at(-1).frame.data, 'new')
  assert.deepEqual(open.at(-1).cursor, { stream: 'a', afterSequence: 11, epoch: 'r2' })
  assert.equal(errors.length, 1)

  mux.push(line('b', 2, 'boom'), accept)
  mux.push(notice('a', { requested: 11 }), accept)
  assert.deepEqual(errors.slice(1), [['b', 'no'], ['a', 'REPLAY_WINDOW_EXPIRED']])
  mux.resync({ stream: 'a', afterSequence: 20 })
  mux.push(notice('a', { requested: 11 }), accept) // answers the position before resync()
  assert.equal(mux.stats('a').state, 'rejoining')
  mux.push(notice('a', { requested: 20, reason: 'evicted' }), accept)
  assert.equal(errors.length, 4)
  assert.throws(() => mux.resync({ stream: 'nobody', afterSequence: 0 }), { code: 'UNKNOWN_STREAM' })
  mux.push(text.encode('{"stream":"b","notice":"refused","requested":0,"earliest":0,"latest":0}\n'), accept)
  assert.equal(errors.length, 4, 'b already failed')
})

test('a bad line fails a rejoining stream, because the line that it waits for may be the bad one', () => {
  const { mux, errors } = isolated({ maxQueuedFramesPerStream: 1 })
  const acks = []
  mux.push(join(line('a', 1), line('a', 2)), d => { acks.push(d.ack) })
  acks[0]()
  assert.equal(mux.stats('a').state, 'rejoining')
  mux.push(text.encode('{"stream":"a","sequence":2}\n'))
  assert.deepEqual(errors, [['a', 'INVALID_FRAME']])
})

test('R18 a value in 360 parts passes a window of 64 and commits once', () => {
  const value = Array.from({ length: 2000 }, (_, i) => ({ id: i, note: `row "${i}" 🌍` }))
  const lines = [line('t', 1, 'first'), ...cut('t', 2, value, 360, { cursor: 900, end: 'completed' })]
  const logs = new Map([['t', lines]]), server = sender(logs)
  const { mux, errors } = isolated({ onRequest: r => server.request(r) })
  mux.register({ stream: 't', afterSequence: 0 })
  const got = []
  for (let guard = 0; server.ready().length > 0; guard++) {
    assert.ok(guard < 1000)
    mux.push(server.take('t'), d => { got.push(d) })
    if (guard === 200) {
      assert.deepEqual(mux.cursor('t'), { stream: 't', afterSequence: 0 })
      assert.ok(mux.stats('t').heldBytes > 0)
      const total = mux.stats()
      assert.equal(total.heldBytes, mux.stats('t').heldBytes)
      // A new connection continues inside the value.
      const [open] = mux.reconnect()
      assert.equal(open.afterSequence, 201)
      server.request(open)
    }
  }
  assert.deepEqual(errors, [])
  assert.equal(got.length, 2)
  assert.deepEqual(got[1].frame.data, value)
  assert.deepEqual(got[1].cursor, { stream: 't', afterSequence: lines.length, cursor: 900 })
  got[0].ack()
  assert.deepEqual(mux.cursor('t'), { stream: 't', afterSequence: 1 })
  got[1].ack()
  assert.equal(mux.ended('t'), 'completed')
  assert.equal(mux.stats().queuedBytes + mux.stats().heldBytes, 0)
})

test('two half received values that fill the memory finish one after the other', () => {
  const value = 'v'.repeat(4000)
  const logs = new Map([['a', cut('a', 1, value + 'a', 20, { end: 'completed' })], ['b', cut('b', 1, value + 'b', 20, { end: 'completed' })]])
  const server = sender(logs)
  const { mux, errors } = isolated({ maxQueuedBytes: 11_000, onRequest: r => server.request(r) })
  for (const stream of logs.keys()) mux.register({ stream, afterSequence: 0 })
  const got = []
  let sent = 0
  for (; server.ready().length > 0; sent++) {
    assert.ok(sent < 200)
    const ready = server.ready()
    mux.push(server.take(ready[sent % ready.length]), d => { got.push(d.frame.data); d.ack() })
    assert.ok(mux.stats().queuedBytes + mux.stats().heldBytes <= 11_000)
  }
  assert.deepEqual(got.sort(), [value + 'a', value + 'b'])
  assert.deepEqual(errors, [])
  assert.ok(sent > 40, 'one of them parked')
})

test('large values that compete with busy streams are sent about twice, not ten times', () => {
  const logs = new Map()
  for (let i = 0; i < 20; i++) logs.set(`big${i}`, cut(`big${i}`, 1, 'v'.repeat(8000), 40, { end: 'completed' }))
  for (let i = 0; i < 30; i++) logs.set(`small${i}`, Array.from({ length: 200 }, (_, k) => line(`small${i}`, k + 1, 'x', k === 199 ? { end: 'completed' } : {})))
  const server = sender(logs), up = [], pipe = []
  let step = 0, sent = 0
  const { mux, errors } = isolated({ maxQueuedBytes: 30_000, onRequest: q => up.push([step + 20, q]) })
  for (const stream of logs.keys()) mux.register({ stream, afterSequence: 0 })
  for (; mux.stats().endedStreams < logs.size; step++) {
    assert.ok(step < 50_000)
    while (up[0]?.[0] <= step) server.request(up.shift()[1])
    const ready = server.ready(), stream = ready[step % ready.length]
    if (stream) { pipe.push([step + 20, server.take(stream)]); if (stream.startsWith('big')) sent++ }
    while (pipe[0]?.[0] <= step) mux.push(pipe.shift()[1], d => { d.ack() })
  }
  assert.deepEqual(errors, [])
  assert.ok(sent <= 20 * 40 * 2.5, `${sent} lines for ${20 * 40}`)
})

test('a value that can never fit fails its stream once, whole or in parts', () => {
  for (const lines of [[line('big', 1, 'v'.repeat(4000))], cut('big', 1, 'v'.repeat(4000), 10)]) {
    const logs = new Map([['big', lines], ['small', [line('small', 1, 's'.repeat(900))]]]), server = sender(logs)
    const { mux, errors } = isolated({ maxQueuedBytes: 3000, onRequest: r => server.request(r) })
    const got = []
    mux.register({ stream: 'small', afterSequence: 0 })
    mux.push(server.take('small'), d => { got.push(d) })
    mux.register({ stream: 'big', afterSequence: 0 })
    let sent = 0
    while (server.ready().length > 0 && mux.stats('big').state !== 'failed') { assert.ok(++sent < 50); mux.push(server.take('big'), () => assert.fail()) }
    if (mux.stats('big').state !== 'failed') {
      assert.equal(mux.stats('big').state, 'parked') // the small stream still holds bytes
      got[0].ack()
      while (server.ready().length > 0 && mux.stats('big').state !== 'failed') { assert.ok(++sent < 50); mux.push(server.take('big'), () => assert.fail()) }
    }
    assert.deepEqual(errors, [['big', 'QUEUE_BYTE_LIMIT']])
    assert.equal(mux.stats().heldBytes, 0)
  }
})

test('requests: windows, detach, cancel, options, and none from inside parse', () => {
  assert.throws(() => createStreamMultiplexer({ parse: String, isolate: true }), { code: 'INVALID_OPTIONS' })
  assert.throws(() => createStreamMultiplexer({ parse: String, onRequest() {} }), { code: 'INVALID_OPTIONS' })
  assert.throws(() => createStreamMultiplexer({ parse: String, maxQueuedBytes: 0 }), { code: 'INVALID_OPTIONS' })
  let inside = false
  const { mux, take, errors } = isolated({
    maxQueuedFramesPerStream: 4,
    parse(v, stream) { inside = true; if (v === 'stop') mux.cancel(stream); inside = false; return v },
    onRequest: r => { assert.equal(inside, false); take.log.push(r) },
  })
  take.log = []
  const requests = () => take.log.splice(0)
  assert.throws(() => mux.register({ stream: 'a', afterSequence: 0 }, { priority: 'urgent' }), { code: 'INVALID_OPTIONS' })
  mux.register({ stream: 'a', afterSequence: 0 }, { priority: 'interactive' })
  assert.deepEqual(requests(), [{ type: 'open', stream: 'a', afterSequence: 0, through: 4, priority: 'interactive' }])
  const acks = []
  mux.push(join(line('a', 1), line('a', 2), line('a', 3)), d => { acks.push(d.ack) })
  acks[0]()
  assert.deepEqual(requests(), [])
  acks[1]()
  assert.deepEqual(requests(), [{ type: 'window', stream: 'a', through: 6 }])
  mux.push(join(line('a', 4, 'stop'), line('a', 5)), () => assert.fail())
  assert.deepEqual(requests(), [{ type: 'cancel', stream: 'a' }])
  assert.equal(mux.stats().cancelledFramesDropped, 2)
  mux.register({ stream: 'b', afterSequence: 0 })
  assert.equal(mux.unregister('b'), true)
  assert.deepEqual(requests().map(r => r.type), ['open', 'detach'])
  assert.equal(mux.isCancelled('b'), false)
  mux.push(line('b', 1), () => assert.fail()) // late
  assert.equal(mux.stats().activeStreams, 0)
  mux.register({ stream: 'b', afterSequence: 0 })
  assert.equal(mux.push(join(line('b', 2), line('b', 1), line('b', 2)), d => { d.ack() }), 2)
  // A request that cannot be made is reported, and does not break the stream.
  const failing = isolated({ onRequest() { throw new Error('offline') } })
  failing.mux.register({ stream: 'a', afterSequence: 0 })
  assert.deepEqual(failing.errors, [['a', 'offline']])
  assert.equal(failing.mux.push(line('a', 1)), 1)
  assert.deepEqual(errors, [])
})

test('ready() lists streams with undelivered events, oldest first', () => {
  const mux = createStreamMultiplexer({ parse: String })
  mux.push(join(line('b', 1), line('a', 1), line('b', 2), line('c', 1)))
  assert.deepEqual(mux.ready(), ['b', 'a', 'c'])
  mux.drain('b')
  assert.deepEqual(mux.ready(), ['a', 'c'])
  mux.cancel('a')
  mux.push(line('b', 3))
  assert.deepEqual(mux.ready(), ['c', 'b'])
  mux.push(line('d', 1), () => {})
  assert.deepEqual(mux.ready(), ['c', 'b'])
  mux.close()
  assert.deepEqual(mux.ready(), [])
})

test('delivery.cursor is the checkpoint that ack() returns, and internals stay out of sight', () => {
  const mux = createStreamMultiplexer({ parse: String })
  let checked = 0
  mux.push(join(line('a', 1), line('a', 2, 'x', { cursor: 7 }), line('a', 3)), d => {
    assert.deepEqual(Object.keys(d).sort(), ['ack', 'frame', 'stream'])
    const { cursor, ack } = d
    assert.deepEqual(ack(), cursor)
    assert.deepEqual(ack(), cursor)
    checked++
  })
  assert.equal(checked, 3)
  assert.deepEqual(mux.cursor('a'), { stream: 'a', afterSequence: 3, cursor: 7 })
})

test('acknowledged events do not survive a minor collection', () => {
  setFlagsFromString('--expose-gc')
  const gc = runInNewContext('gc'), events = 20_000
  const mux = createStreamMultiplexer({ parse: v => v })
  const retained = []
  for (let round = 0, sequence = 0; round < 5; round++) {
    gc()
    const before = process.memoryUsage().heapUsed
    for (let i = 0; i < events; i += 1000) {
      mux.push(join(Array.from({ length: 1000 }, () => line('a', ++sequence, 'some words of an answer'))), d => { d.ack() })
      gc({ type: 'minor' })
    }
    gc({ type: 'minor' })
    retained.push((process.memoryUsage().heapUsed - before) / events)
  }
  // Each event needs about 400 bytes. The lowest round ignores what the engine itself allocates.
  assert.ok(Math.min(...retained) < 100, `${retained.map(Math.round)} bytes for each event`)
})

test('a full collection between two events does not throw away the compiled code of the multiplexer or a reader', { timeout: 120_000 }, () => {
  // V8 drops the code when no object of a known shape is alive. Point shows that this engine still does it and says so.
  const script = `
    import { createStreamMultiplexer, readFrames } from ${JSON.stringify(new URL('./dist/index.js', import.meta.url).href)}
    const text = new TextEncoder()
    class Point { constructor(x) { this.x = x; this.y = x } }
    function control() { let sum = 0; for (let i = 0; i < 200_000; i++) sum += new Point(i).y; return sum }
    const collect = () => { for (let i = 0; i < 4; i++) gc() }
    const block = (b, n) => text.encode(Array.from({ length: n }, (_, i) =>
      '{"stream":"s","sequence":' + (b * n + i + 1) + ',"data":"some words"}\\n').join(''))
    const mux = createStreamMultiplexer({ parse: v => v })
    for (let b = 0; b < 12; b++) { mux.push(block(b, 20_000), d => { d.ack() }); control(); collect() }
    async function* source() { for (let b = 0; b < 12; b++) { yield block(b, 20_000); collect() } }
    let count = 0
    for await (const { ack } of readFrames(source(), { cursor: { stream: 's', afterSequence: 0 }, parse: v => v })) { ack(); count++ }
    console.log('frames ' + count)`
  const child = spawnSync(process.execPath, ['--expose-gc', '--trace-deopt', '--input-type=module', '-e', script], { encoding: 'utf8', maxBuffer: 2 ** 28 })
  assert.equal(child.status, 0, child.stderr)
  assert.match(child.stdout, /frames 240000/)
  const dropped = {}
  for (const [, name] of child.stdout.matchAll(/SharedFunctionInfo ([^>]+)>.*weak objects/g)) dropped[name] = (dropped[name] ?? 0) + 1
  assert.ok(dropped.Point > 0, 'the control lost no code, so this test shows nothing')
  for (const name of ['processLines', 'Entry', 'Delivery', 'take']) assert.ok((dropped[name] ?? 0) <= 1, JSON.stringify(dropped))
})

test('model: 3,000 schedules of 20 streams lose, repeat and reorder nothing within the memory limit', () => {
  const totals = { parked: 0, cuts: 0, resyncs: 0, cancels: 0, ended: 0 }
  for (let seed = 1; seed <= 3000; seed++) {
    try { schedule(seed, totals) } catch (error) { error.message = `seed ${seed}: ${error.message}`; throw error }
  }
  for (const [name, count] of Object.entries(totals)) assert.ok(count > 1000, `${name}: ${count}`)
})

function schedule(seed, totals) {
  const r = random(seed), int = n => Math.floor(r() * n), pick = list => list[int(list.length)]
  const limit = 3000 + int(6000), frames = 1 + int(8), drainMode = r() < 0.4
  const logs = new Map(), streams = new Map()
  for (let i = 0; i < 20; i++) {
    const stream = `s${i}`, epoch = r() < 0.5 ? { epoch: `r${i}` } : {}, lines = [], ends = [0]
    const events = 1 + int(12)
    for (let e = 1; e <= events; e++) {
      const extra = { ...(r() < 0.3 && { cursor: lines.length * 40 + 50 }), ...epoch, ...(e === events && { end: 'completed' }) }
      const data = `${e}:${'d'.repeat(int(pick([10, 60, 500])))}`
      if (r() < 0.2) {
        const body = `${e}:${'p'.repeat(100 + int(limit / 6))}`, count = 2 + int(8)
        const json = JSON.stringify(body), size = Math.ceil(json.length / count), of = Math.ceil(json.length / size)
        for (let k = 0; k < of; k++) lines.push(part(stream, lines.length + 1, k + 1, of, json.slice(k * size, (k + 1) * size), k === of - 1 ? extra : epoch))
      } else lines.push(line(stream, lines.length + 1, data, extra))
      ends.push(lines.length)
    }
    logs.set(stream, lines)
    streams.set(stream, { ends, epoch, next: 1, cancelled: false, open: [] })
  }
  const server = sender(logs)
  let pipe = [], up = [], rest = EMPTY
  const errors = []
  const mux = createStreamMultiplexer({
    parse: v => v, isolate: true, allowDynamicStreams: false, maxQueuedFramesPerStream: frames, maxQueuedBytes: limit,
    onRequest: q => up.push(q), onStreamError: (s, e) => errors.push(`${s} ${e.code} ${e.message}`),
  })
  const accept = d => {
    const s = streams.get(d.stream)
    if (s.cancelled || parseInt(d.frame.data) !== s.next || d.frame.sequence !== s.ends[s.next]) {
      assert.fail(`${d.stream}: got ${d.frame.data.slice(0, 9)} at ${d.frame.sequence}, expected event ${s.next}`)
    }
    s.next++
    s.open.push(d)
  }
  const receive = bytes => {
    mux.push(bytes, drainMode ? undefined : accept)
    if (drainMode && r() < 0.7) for (const s of mux.ready()) for (const d of mux.drain(s)) accept(d)
  }
  // A parked stream is rare and hard, so choose one half of the time.
  const victim = () => {
    const names = [...streams.keys()], parked = names.filter(s => mux.stats(s)?.state === 'parked')
    return pick(parked.length > 0 && r() < 0.5 ? parked : names)
  }
  const step = {
    up() { if (up.length) { const q = up.shift(); server.request(q); if (q.type === 'window' && r() < 0.2) server.request(q) } },
    send() { const ready = server.ready(); if (ready.length) pipe.push(server.take(pick(ready))) },
    down() {
      if (!pipe.length) return
      const bytes = join(rest, pipe.splice(0, 1 + int(4))), at = r() < 0.6 ? bytes.length : int(bytes.length + 1)
      // The multiplexer keeps the start of a cut line itself; `rest` is what the network still holds.
      rest = bytes.slice(at)
      receive(bytes.subarray(0, at))
    },
    ack() { const s = pick([...streams.values()].filter(v => v.open.length)) ; if (s) for (let n = 1 + int(3); n > 0 && s.open.length; n--) s.open.shift().ack() },
    cut() {
      if (r() > 0.15) return
      totals.cuts++
      pipe = []; up = []; rest = EMPTY
      server.lanes.clear()
      up = mux.reconnect()
    },
    cancel() { if (r() > 0.05) return; const name = victim(), s = streams.get(name); if (mux.cancel(name)) { s.cancelled = true; s.open = []; totals.cancels++ } },
    resync() {
      if (r() > 0.1) return
      const name = victim(), s = streams.get(name)
      if (s.cancelled || !mux.stats(name)) return
      const at = int(s.ends.length - 1)
      mux.resync({ stream: name, afterSequence: s.ends[at], ...s.epoch })
      s.next = at + 1; s.open = []
      totals.resyncs++
    },
  }
  const kinds = ['up', 'send', 'send', 'send', 'down', 'down', 'down', 'ack', 'ack', 'cut', 'cancel', 'resync']
  const check = () => {
    const { queuedBytes, heldBytes, activeStreams, parkedStreams, failedStreams } = mux.stats()
    const states = [...streams.keys()].map(s => mux.stats(s)?.state).filter(Boolean)
    assert.deepEqual([activeStreams, parkedStreams, failedStreams], [states.length, states.filter(s => s === 'parked').length, states.filter(s => s === 'failed').length])
    if (queuedBytes + heldBytes > limit) assert.fail(`${queuedBytes} + ${heldBytes} > ${limit}`)
    if (errors.length > 0) assert.fail(errors[0])
  }
  for (const stream of streams.keys()) mux.register({ stream, afterSequence: 0, ...(r() < 0.5 && streams.get(stream).epoch) })
  for (let i = 0; i < 250; i++) { step[pick(kinds)](); check() }
  // Now everybody works, without another reconnect.
  for (let guard = 0; ; guard++) {
    if (guard === 5000) assert.fail(`no progress: ${JSON.stringify([...streams.keys()].map(s => mux.stats(s)).filter(Boolean))}`)
    while (up.length) step.up()
    while (pipe.length) step.down()
    if (rest.length) { receive(rest); rest = EMPTY }
    for (const s of mux.ready()) for (const d of mux.drain(s)) accept(d)
    for (const s of streams.values()) for (const d of s.open.splice(0)) d.ack()
    check()
    if (server.ready().length) for (const s of server.ready()) pipe.push(server.take(s))
    else if (!up.length && !pipe.length) break
  }
  const { parkedFramesDropped, activeStreams, endedStreams, queuedBytes, heldBytes } = mux.stats()
  if (parkedFramesDropped > 0) totals.parked++
  totals.ended += endedStreams
  assert.equal(activeStreams, 0, 'every stream ended or was cancelled')
  assert.equal(queuedBytes + heldBytes, 0)
  for (const [name, s] of streams) {
    if (s.cancelled) assert.ok(server.stopped.includes(name))
    else { assert.equal(s.next, s.ends.length); assert.equal(mux.ended(name), 'completed') }
  }
}

test('requests that arrive 50 steps late or twice only delay a stream; a lost one needs a reconnect', () => {
  const lines = Array.from({ length: 500 }, (_, i) => line('a', i + 1, i, i === 499 ? { end: 'completed' } : {}))
  for (const late of [0, 50]) {
    const server = sender(new Map([['a', lines]])), up = []
    const { mux } = isolated({ maxQueuedFramesPerStream: 8, onRequest: q => up.push([step + late, q]) })
    let step = 0, seen = 0
    mux.register({ stream: 'a', afterSequence: 0 })
    for (; mux.ended('a') === undefined; step++) {
      assert.ok(step < 20_000)
      while (up.length && up[0][0] <= step) { const [, q] = up.shift(); server.request(q); if (q.type === 'window') server.request({ ...q, through: q.through - 3 }) }
      if (server.ready().length) mux.push(server.take('a'), d => { assert.equal(d.frame.data, seen++); d.ack() })
    }
    assert.equal(seen, 500)
    assert.equal(mux.stats().duplicatesSuppressed, 0)
  }
  const server = sender(new Map([['a', lines]]))
  let seen = 0
  const { mux } = isolated({ maxQueuedFramesPerStream: 8, onRequest() {} }) // nobody listens
  mux.register({ stream: 'a', afterSequence: 0 })
  const pump = () => { while (server.ready().length) mux.push(server.take('a'), d => { assert.equal(d.frame.data, seen++); d.ack() }) }
  for (let i = 0; i < 100 && seen < 500; i++) { for (const q of mux.reconnect()) server.request(q); pump() }
  assert.equal(seen, 500)
})

test('resync() without a reconnect never mixes two runs, and it continues or reports', () => {
  const totals = { none: 0, right: 0, wrong: 0, asked: 0, failed: 0 }
  for (let seed = 1; seed <= 3000; seed++) {
    try { restart(seed, totals) } catch (error) { error.message = `seed ${seed}: ${error.message}`; throw error }
  }
  for (const [name, count] of Object.entries(totals)) assert.ok(count > 300, `${name}: ${count}`)
})

test('a part without its first part and a notice for another run are old lines after resync()', () => {
  const { mux, errors, take } = isolated()
  mux.register({ stream: 'a', afterSequence: 0 })
  mux.resync({ stream: 'a', afterSequence: 1 })
  take()
  const open = { type: 'open', stream: 'a', afterSequence: 1, through: 65 }
  mux.push(part('a', 2, 2, 3, 'rest'), () => assert.fail())
  assert.deepEqual([take(), errors], [[open], []])
  assert.equal(mux.push(line('a', 2), d => { d.ack() }), 1)
  // The sender repeats it, so it is the answer, and it is wrong.
  mux.resync({ stream: 'a', afterSequence: 1 })
  mux.push(join(part('a', 2, 2, 3, 'rest'), part('a', 2, 2, 3, 'rest')), () => assert.fail())
  assert.deepEqual(errors.splice(0), [['a', 'INVALID_FRAME']])

  // Only a notice whose reason fits the request is an answer to it.
  const cases = [
    ['r1', 'r2', { reason: 'evicted', epoch: 'r1' }, false], ['r1', 'r2', { reason: 'epoch', epoch: 'r1' }, true],
    ['r1', 'r2', { reason: 'epoch', epoch: 'r2' }, false], ['r1', 'r2', { reason: 'epoch' }, true],
    ['r1', 'r2', { reason: 'ahead', epoch: 'r2' }, true], ['r1', 'r2', { epoch: 'r1' }, true],
    ['r1', undefined, { reason: 'epoch', epoch: 'r2' }, false], ['r1', undefined, { reason: 'evicted', epoch: 'r2' }, true],
  ]
  for (const [before, epoch, fields, fails] of cases) {
    mux.resync({ stream: 'a', afterSequence: 3, epoch: before })
    mux.resync({ stream: 'a', afterSequence: 3, ...(epoch && { epoch }) })
    mux.push(notice('a', { requested: 3, ...fields }))
    assert.equal(errors.splice(0).length, fails ? 1 : 0, JSON.stringify([epoch, fields]))
  }
})

test('a line of a run that the stream left before its first event is an old line, not the answer', () => {
  const ways = {
    resync: mux => mux.resync({ stream: 'a', afterSequence: 5, epoch: 'r2' }),
    register: mux => { mux.unregister('a'); mux.register({ stream: 'a', afterSequence: 5, epoch: 'r2' }) },
    cancel: mux => { mux.cancel('a'); mux.register({ stream: 'a', afterSequence: 5, epoch: 'r2' }) },
  }
  for (const [name, leave] of Object.entries(ways)) for (const requests of [true, false]) for (const old of [1, 4, 5, 6, 9]) {
    const { mux, errors, take } = isolated(requests ? {} : { onRequest: undefined }), got = []
    mux.register({ stream: 'a', afterSequence: 0 })
    leave(mux)
    take()
    mux.push(join(line('a', old, 'old', { epoch: 'r1' }), line('a', 6, 'new', { epoch: 'r2' }), line('a', 7, 'more', { epoch: 'r2' })), d => { got.push(d.frame.data); d.ack() })
    const where = `${name}, line ${old}, ${requests ? 'with' : 'without'} onRequest`
    if (old === 6 && !requests) {
      // Nobody can ask which run is right, so the host must hear it.
      assert.deepEqual([errors, got], [[['a', 'REPLAY_WINDOW_EXPIRED']], []], where)
      continue
    }
    assert.deepEqual([errors, got, mux.stats('a').state], [[], ['new', 'more'], 'live'], where)
    assert.equal(take().filter(({ type }) => type === 'open').length, old === 6 ? 1 : 0, where)
  }
  // From inside parse, while the next old line is in the same chunk.
  const got = [], mux = createStreamMultiplexer({
    isolate: true, onRequest() {}, onStreamError: (_, error) => assert.fail(error),
    parse: value => { if (value === 'restart') mux.resync({ stream: 'a', afterSequence: 5, epoch: 'r2' }); return value },
  })
  mux.register({ stream: 'a', afterSequence: 0 })
  mux.push(join(line('a', 1, 'restart', { epoch: 'r1' }), line('a', 2, 'old', { epoch: 'r1' }), line('a', 6, 'new', { epoch: 'r2' })), d => { got.push(d.frame.data) })
  assert.deepEqual(got, ['new'])
  // A sender that insists on another run is an error, as before.
  const { mux: wrong, errors } = isolated()
  wrong.register({ stream: 'a', afterSequence: 0 })
  wrong.resync({ stream: 'a', afterSequence: 5, epoch: 'r2' })
  wrong.push(join(line('a', 6, 'x', { epoch: 'r3' }), line('a', 6, 'x', { epoch: 'r3' })))
  assert.deepEqual(errors, [['a', 'REPLAY_WINDOW_EXPIRED']])
})

/** One stream whose server can start a new run. Old lines, an old notice and the answers share one wire. */
function restart(seed, totals) {
  const r = random(seed), int = n => Math.floor(r() * n)
  const run = (epoch, mark) => {
    const lines = [], events = [0], tag = epoch && { epoch }
    while (lines.length < 40) {
      const last = lines.length > 34, data = `${mark}${lines.length + 1}`
      if (r() < 0.3 && !last) lines.push(...cut('a', lines.length + 1, data, 2 + int(3), {}, tag))
      else lines.push(line('a', lines.length + 1, data, { ...tag, ...(last && { end: 'completed' }) }))
      events.push(lines.length)
      if (last) break
    }
    return { epoch, mark, lines, events }
  }
  const [first, second] = r() < 0.2 ? [undefined, 'r2'] : r() < 0.3 ? ['r1', undefined] : ['r1', 'r2']
  const old = run(first, 'old'), now = run(second, 'new'), restarted = r() < 0.7, current = restarted ? now : old
  const errors = [], up = [], got = [], wire = []
  const mux = createStreamMultiplexer({
    parse: v => v, isolate: true, onRequest: q => up.push(q), onStreamError: (_, e) => errors.push(e),
  })
  const accept = d => { got.push(d); d.ack() }
  mux.register({ stream: 'a', afterSequence: 0, ...(first && { epoch: first }) })
  const lost = r() < 0.2 // the first run also ends with a notice
  const sent = old.events[1 + int(8)] + int(3), read = int(sent + 1)
  for (const l of old.lines.slice(0, read)) mux.push(l, accept)
  wire.push(...old.lines.slice(read, sent))
  got.length = 0
  up.length = 0
  // Two positions without an epoch cannot tell runs apart, so after a run without one the host must name the new one.
  const named = first === undefined && restarted
  const kind = second === undefined || (r() < 0.4 && !named) ? 'none' : r() < 0.6 ? 'right' : 'wrong'
  const epoch = { none: undefined, right: current.epoch, wrong: 'r3' }[kind]
  const position = current.events[int(current.events.length)], start = { stream: 'a', afterSequence: position, ...(epoch && { epoch }) }
  if (lost && epoch && epoch !== first) wire.push(notice('a', { requested: position, reason: 'evicted', ...(first && { epoch: first }) }))
  if (r() < 0.5) mux.resync(start)
  else { mux.unregister('a'); mux.register(start) }
  let requests = 0
  for (let steps = 0; up.length > 0 || wire.length > 0; steps++) {
    assert.ok(steps < 1000)
    const q = r() < 0.5 && up.shift()
    if (q?.type === 'open') {
      requests++
      if (q.epoch !== undefined && q.epoch !== current.epoch) {
        wire.push(notice('a', { requested: q.afterSequence, reason: 'epoch', ...(current.epoch && { epoch: current.epoch }) }))
      } else wire.push(...current.lines.slice(Math.min(q.afterSequence, current.lines.length - 1)))
    } else if (wire.length > 0) mux.push(wire.shift(), accept)
  }
  totals[kind]++
  if (requests > 1) totals.asked++
  assert.ok(requests <= 2, `${requests} requests`)
  if (epoch !== undefined && epoch !== current.epoch) {
    assert.deepEqual([errors.length, errors[0]?.reason, got.length], [1, 'epoch', 0])
    totals.failed++
    return
  }
  assert.deepEqual(errors, [])
  assert.deepEqual(got.map(d => d.frame.data), current.events.slice(current.events.indexOf(position)).slice(0, -1).map(at => `${current.mark}${at + 1}`))
  assert.equal(mux.ended('a'), 'completed')
}

test('without isolate, a value in parts that fails gives its bytes back and can be sent again', () => {
  const cases = {
    'invalid JSON': [{}, cut('a', 1, 'x'.repeat(50), 2)[0], part('a', 2, 2, 2, 'oops')],
    'parse throws': [{}, ...cut('a', 1, 'boom', 2)],
    'too large': [{ maxBytes: 120 }, ...cut('a', 1, 'y'.repeat(80), 2)],
    'a gap': [{}, cut('a', 1, 'x'.repeat(50), 2)[0], line('a', 4)],
    'parts out of order': [{}, cut('a', 1, 'x'.repeat(50), 3)[0], cut('a', 1, 'x'.repeat(50), 3)[2]],
  }
  for (const [name, [options, one, two]] of Object.entries(cases)) for (const hook of [true, false]) {
    const errors = []
    const mux = createStreamMultiplexer({
      parse: v => { if (v === 'boom') throw new TypeError('no'); return v }, ...options, ...(hook && { onStreamError: (_, e) => errors.push(e) }),
    })
    mux.register({ stream: 'a', afterSequence: 0 })
    mux.push(one)
    assert.ok(mux.stats().heldBytes > 0, name)
    const push = () => mux.push(two)
    if (hook) { push(); assert.equal(errors.length, 1, name) } else assert.throws(push, name)
    assert.deepEqual([mux.stats().heldBytes, mux.stats('a').heldBytes, mux.stats('a').deliveredSequence], [0, 0, 0], name)
    assert.deepEqual(mux.reconnect(), [{ type: 'open', stream: 'a', afterSequence: 0 }])
    assert.equal(mux.push(join(cut('a', 1, 'fine', 2)), d => { d.ack() }), 1, name)
    assert.deepEqual(mux.cursor('a'), { stream: 'a', afterSequence: 2 })
  }
  // A line that waits for room is not a failure: the value goes on.
  const mux = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  const [one, two] = cut('a', 2, 'later', 2)
  mux.push(join(line('a', 1)))
  assert.throws(() => mux.push(one), { code: 'QUEUE_FRAME_LIMIT' })
  mux.drain('a')[0].ack()
  mux.push(join(two, line('a', 4)).subarray(0, two.length))
  assert.equal(mux.drain('a')[0].frame.data, 'later')
})

test('an idle stream keeps no input chunk alive', () => {
  setFlagsFromString('--expose-gc')
  const gc = runInNewContext('gc'), streams = 200
  const mux = createStreamMultiplexer({ parse: String })
  const name = i => `task-${i}-with-a-name-of-an-usual-length`
  for (let i = 0; i < streams; i++) mux.push(line(name(i), 1), d => { d.ack() })
  let bulk = 0
  const chunk = i => join(line(name(i), 2), Array.from({ length: 200 }, () => line('bulk', ++bulk, 'x'.repeat(250))))
  mux.push(chunk(0), d => { d.ack() })
  gc()
  const before = process.memoryUsage().heapUsed
  for (let i = 1; i < streams; i++) mux.push(chunk(i), d => { d.ack() })
  gc()
  const each = (process.memoryUsage().heapUsed - before) / streams
  assert.ok(each < 4096, `${Math.round(each)} bytes for each stream`)
})

test('a host callback that throws or closes keeps the state of the others', () => {
  for (const onRequest of [123, 'send', {}]) {
    assert.throws(() => createStreamMultiplexer({ parse: String, isolate: true, onStreamError() {}, onRequest }), { code: 'INVALID_OPTIONS' })
  }
  // parse() that closes ends push() the same way, whether it returns or throws.
  for (const fails of [false, true]) {
    const { mux, errors } = isolated({ parse() { mux.close(); if (fails) throw new Error('late') } })
    assert.throws(() => mux.push(line('a', 1)), { code: 'READER_CLOSED' })
    assert.deepEqual(errors, [])
  }
  // Two parked streams open again although the host throws for the first request and for its error.
  let broken = false
  const asked = []
  const { mux } = isolated({
    maxQueuedBytes: 4000,
    onRequest: r => { asked.push(r.stream); if (broken) throw new Error('offline') },
    onStreamError: (_, e) => { if (broken) throw e },
  })
  const held = []
  for (const stream of ['full', 'other', 'b', 'c']) mux.register({ stream, afterSequence: 0 })
  mux.push(join(line('full', 1, 'f'.repeat(1900)), line('other', 1, 'o'.repeat(1300))), d => { held.push(d) })
  for (const stream of ['b', 'c']) mux.push(line(stream, 1, 'v'.repeat(900)), () => assert.fail())
  assert.equal(mux.stats().parkedStreams, 2)
  broken = true
  asked.length = 0
  assert.throws(() => held[0].ack(), /offline/)
  assert.deepEqual(asked, ['b', 'c'], 'no stream waits for a request that was never made')
  assert.equal(mux.cursor('full').afterSequence, 1)
  assert.deepEqual([mux.stats('b').state, mux.stats('c').state], ['rejoining', 'rejoining'])
})

test('a stream that fails with a throwing hook still gives its room to a parked one', () => {
  let strict = false
  const { mux, take } = isolated({ maxQueuedBytes: 1000, onStreamError: (_, e) => { if (strict) throw e } })
  for (const stream of ['a', 'b']) mux.register({ stream, afterSequence: 0 })
  mux.push(part('a', 1, 1, 2, `"${'x'.repeat(340)}`))
  mux.push(line('b', 1, 'y'.repeat(620)))
  assert.equal(mux.stats('b').state, 'parked')
  take()
  strict = true
  assert.throws(() => mux.push(part('a', 2, 2, 2, 'oops')), { code: 'INVALID_JSON' })
  assert.deepEqual(take(), [{ type: 'open', stream: 'b', afterSequence: 0, through: 64 }])
  mux.reconnect() // INVALID_JSON from push() ends the connection
  assert.equal(mux.push(line('b', 1, 'y'.repeat(620))), 1)
})

test('a strict TypeScript consumer of 0.1.0 still compiles', { timeout: 60_000 }, async () => {
  const { default: ts } = await import('typescript')
  const file = new URL('./consumer-of-0.1.0.ts', import.meta.url), path = fileURLToPath(file)
  const source = `
    import { createStreamMultiplexer, type MultiplexerDiagnosticEvent, type StreamMultiplexer, type StreamMultiplexerOptions } from './dist/index.js'
    function name(event: MultiplexerDiagnosticEvent): string {
      switch (event.type) {
        case 'cancelled': return 'cancelled'
        case 'cancelled_frame_dropped': return 'dropped'
        default: { const nothing: never = event.type; return nothing }
      }
    }
    const options: StreamMultiplexerOptions<string> = { parse: value => String(value), onDiagnostic: event => { name(event) }, maxStreams: 4 }
    const mux: StreamMultiplexer<string> = createStreamMultiplexer(options)
    mux.register({ stream: 'a', afterSequence: 0 }, { signal: new AbortController().signal })
    const cursor: { stream: string; afterSequence: number; cursor?: number } = mux.ack('a')
    export const counted: number = mux.stats().queuedBytes + (mux.stats('a')?.queuedFrames ?? 0) + cursor.afterSequence
  `
  const settings = {
    strict: true, noImplicitReturns: true, noEmit: true, skipLibCheck: true, types: [], target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext, lib: ['lib.es2022.d.ts', 'lib.dom.d.ts'],
  }
  const host = ts.createCompilerHost(settings), { getSourceFile, fileExists } = host
  host.fileExists = name => name === path || fileExists(name)
  host.getSourceFile = (name, ...rest) => name === path ? ts.createSourceFile(name, source, ...rest) : getSourceFile(name, ...rest)
  const problems = ts.getPreEmitDiagnostics(ts.createProgram([path], settings, host))
  assert.deepEqual(problems.map(p => ts.flattenDiagnosticMessageText(p.messageText, ' ')), [])
})

// ---------------------------------------------------------------- session

/** An endless retry policy without delays that records what it was told. */
const eager = (limit = Infinity) => {
  const log = []
  return { log, next: error => { log.push(error); return log.length > limit ? undefined : 0 }, progress: fresh => log.push(fresh) }
}

/** Connections to one simple server. `cutEvery` lines end a connection inside the next line. */
function network(logs, { cutEvery = Infinity } = {}) {
  const net = { connects: 0, open: 0, most: 0, stopped: [], requests: [], links: [] }
  net.connect = async (requests, signal) => {
    const server = sender(logs)
    let wake, over = false, sent = 0
    const take = q => { if (over) throw new Error('closed'); net.requests.push(q); server.request(q); net.stopped.push(...server.stopped.splice(0)); wake?.() }
    net.connects++
    net.most = Math.max(net.most, ++net.open)
    requests.forEach(take)
    const end = () => { if (!over) { over = true; net.open--; wake?.() } }
    signal.addEventListener('abort', end, { once: true })
    const link = {
      send: take, end,
      source: {
        [Symbol.asyncIterator]: () => ({
          async next() {
            for (;;) {
              if (over) return { done: true, value: undefined }
              const [stream] = server.ready()
              if (stream !== undefined) {
                const bytes = server.take(stream)
                if (++sent > cutEvery) { end(); if (alternate()) throw new Error('cut'); return { done: false, value: bytes.subarray(0, 9) } }
                return { done: false, value: bytes }
              }
              await new Promise(resolve => { wake = resolve })
            }
          },
          async return() { end(); return { done: true, value: undefined } },
        }),
      },
    }
    net.links.push(link)
    return link
  }
  let flip = 0
  const alternate = () => flip++ % 2 === 0
  return net
}
const numbered = (stream, count, extra = {}) =>
  Array.from({ length: count }, (_, i) => line(stream, i + 1, i + 1, i === count - 1 ? { ...extra, end: 'completed' } : extra))
async function read(stream, onEvent = () => {}) {
  const got = []
  for await (const { frame, ack } of stream) { got.push(frame.data); onEvent(frame); ack() }
  return got
}
const upTo = n => Array.from({ length: n }, (_, i) => i + 1)

test('session: one iterator that never reads costs the nine others nothing, and loses nothing', timed, async () => {
  const names = Array.from({ length: 10 }, (_, i) => `t${i}`)
  const net = network(new Map(names.map(n => [n, numbered(n, 1000)])))
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry: eager() })
  const streams = names.map(stream => session.open({ stream, afterSequence: 0 }))
  const results = await Promise.all(streams.slice(1).map(s => read(s)))
  for (const got of results) assert.deepEqual(got, upTo(1000))
  assert.equal(net.connects, 1)
  assert.equal(session.stats().connected, true)
  assert.equal(streams[1].ended, 'completed')
  assert.equal(streams[0].ended, undefined)
  assert.equal(session.stats().queuedBytes > 0, true)
  assert.deepEqual(await read(streams[0]), upTo(1000))
  await until(() => !session.stats().connected && net.open === 0) // no open stream, no connection
  // The session is still usable.
  assert.deepEqual(await read(session.open({ stream: 't3', afterSequence: 990 })), upTo(1000).slice(990))
  assert.equal(net.connects, 2)
  session.close()
  assert.throws(() => session.open({ stream: 'x', afterSequence: 0 }), { code: 'READER_CLOSED' })
})

test('session: 1,000 reconnects repeat and lose nothing and leave no timer or listener', { timeout: 60_000 }, async () => {
  const names = ['a', 'b', 'c', 'd']
  const net = network(new Map(names.map(n => [n, numbered(n, 2500)])), { cutEvery: 10 })
  const host = new AbortController(), retry = eager(), events = []
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry, signal: host.signal, onDiagnostic: e => events.push(e.type) })
  const timers = () => process.getActiveResourcesInfo().filter(t => t === 'Timeout').length
  const before = timers()
  const all = await Promise.all(names.map(stream => read(session.open({ stream, afterSequence: 0 }))))
  for (const got of all) assert.deepEqual(got, upTo(2500))
  await until(() => net.open === 0)
  await turns()
  assert.ok(net.connects > 900, `${net.connects} connections`)
  assert.equal(net.most, 1, 'never two connections at once')
  assert.equal(net.open, 0)
  assert.equal(timers(), before)
  assert.equal(session.stats().reconnects, net.connects - 1)
  assert.equal(session.stats().duplicatesSuppressed, 0)
  assert.equal(events.filter(e => e === 'reconnect_succeeded').length, net.connects - 1)
  assert.equal(getEventListeners(host.signal, 'abort').length, 1)
  session.close()
  assert.equal(getEventListeners(host.signal, 'abort').length, 0)
})

test('session: return() ends a waiting next(); cancel() reaches the producer after a cut', timed, async () => {
  const net = network(new Map([['a', [line('a', 1)]], ['b', [line('b', 1)]]]))
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry: eager() })
  const a = session.open({ stream: 'a', afterSequence: 0 }), b = session.open({ stream: 'b', afterSequence: 0 })
  const first = await a.next()
  first.value.ack()
  const waiting = a.next(), also = a.next()
  assert.deepEqual(await a.return(), { done: true, value: undefined })
  assert.deepEqual(await waiting, { done: true, value: undefined })
  assert.deepEqual(await also, { done: true, value: undefined })
  assert.deepEqual(await a.next(), { done: true, value: undefined })
  assert.deepEqual(net.requests.at(-1), { type: 'detach', stream: 'a' })
  assert.deepEqual(net.stopped, [])
  net.links[0].end()
  b.cancel()
  assert.equal((await b.next()).done, true)
  await until(() => net.stopped.length > 0 && net.open === 0)
  assert.deepEqual(net.stopped, ['b'])
  assert.equal(net.connects, 2)
  session.close()
})

test('session: an error of one stream rejects its next() once, and the name can start again from a snapshot', timed, async () => {
  const logs = new Map([['a', [line('a', 1, 1, { epoch: 'r1' }), line('a', 2, 2, { epoch: 'r2' })]], ['b', numbered('b', 300)]])
  const net = network(logs), events = []
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry: eager(), onDiagnostic: e => events.push(e) })
  const a = session.open({ stream: 'a', afterSequence: 0, epoch: 'r1' }), b = session.open({ stream: 'b', afterSequence: 0 })
  assert.throws(() => session.open({ stream: 'a', afterSequence: 0 }), { code: 'INVALID_OPTIONS' })
  const one = await a.next()
  await until(() => session.stats().failedStreams === 1)
  one.value.ack() // still possible: the failure was not seen yet
  await assert.rejects(a.next(), e => e instanceof ReplayWindowExpiredError && e.reason === 'epoch')
  assert.equal((await a.next()).done, true)
  assert.ok(events.some(e => e.type === 'resync_required'))
  logs.set('a', numbered('a', 9, { epoch: 'r2' }))
  const again = session.open({ stream: 'a', afterSequence: 6, epoch: 'r2' })
  assert.deepEqual(await Promise.all([read(again), read(b)]), [[7, 8, 9], upTo(300)])
  assert.equal(net.connects, 1)
  session.close()
})

test('session: retry gives up, protocol errors do not retry, and a later stream starts fresh', timed, async () => {
  let up = false
  const net = network(new Map([['a', numbered('a', 3)]]))
  const retry = eager(3)
  const session = createStreamSession({ connect: (...args) => { if (!up) throw new Error('down'); return net.connect(...args) }, parse: v => v, retry })
  const a = session.open({ stream: 'a', afterSequence: 0 }), b = session.open({ stream: 'b', afterSequence: 0 })
  await assert.rejects(a.next(), /down/)
  await assert.rejects(b.next(), /down/)
  assert.equal(retry.log.at(-1), true)
  assert.equal(session.stats().reconnects, 3)
  up = true
  retry.log.length = 0
  assert.deepEqual(await read(session.open({ stream: 'a', afterSequence: 0 })), [1, 2, 3])

  const broken = createStreamSession({
    connect: () => ({ send() {}, source: (async function* () { yield join(line('a', 1), text.encode('{"broken\n')) })() }), parse: v => v, retry: eager(),
    idleTimeoutMs: Infinity, connectTimeoutMs: Infinity, closeTimeoutMs: Infinity,
  })
  const last = broken.open({ stream: 'a', afterSequence: 0 })
  assert.equal((await last.next()).value.frame.sequence, 1) // the event before the broken line
  await assert.rejects(last.next(), { code: 'INVALID_JSON' })
  assert.equal(broken.stats().reconnects, 0)
  const wrong = createStreamSession({ connect: async () => (async function* () {})(), parse: v => v, retry: eager() })
  await assert.rejects(wrong.open({ stream: 'a', afterSequence: 0 }).next(), { code: 'INVALID_OPTIONS' })
})

test('session: a delay longer than a timer can hold waits, and does not become a storm of connects', timed, async () => {
  let connects = 0
  const session = createStreamSession({
    connect() { connects++; throw new Error('down') }, parse: v => v, retry: { next: () => 2 ** 31 + 5, progress() {} },
  })
  const pull = session.open({ stream: 'a', afterSequence: 0 }).next()
  await new Promise(resolve => setTimeout(resolve, 30))
  session.close()
  assert.equal((await pull).done, true)
  assert.equal(connects, 1)
})

test('session: a retry policy that returns no delay or throws stops at once, and is not retried', timed, async () => {
  const run = async (retry, source) => {
    let connects = 0
    const session = createStreamSession({
      connect() { connects++; if (!source) throw new Error('down'); return { source: source(), send() {} } }, parse: v => v, retry,
    })
    const error = await session.open({ stream: 'a', afterSequence: 0 }).next().then(() => undefined, reason => reason)
    session.close()
    return [connects, error.code ?? error.message]
  }
  for (const delay of [NaN, -5, Infinity, '10', null]) {
    assert.deepEqual(await run({ next: () => delay, progress() {} }), [1, 'INVALID_OPTIONS'], `${delay}`)
  }
  for (const fails of [false, true]) {
    const progress = fresh => { if (fresh === fails) throw new Error('mine') }
    const source = async function* () { yield text.encode('\n'); yield line('a', 1, 'x'); await new Promise(resolve => setTimeout(resolve, 20)) }
    const [connects, error] = fails ? await (async () => {
      let connects = 0
      const session = createStreamSession({ connect: () => { connects++; return { source: source(), send() {} } }, parse: v => v, retry: { next: () => 0, progress } })
      const stream = session.open({ stream: 'a', afterSequence: 0 })
      assert.equal((await stream.next()).value.frame.data, 'x') // it arrived before the policy failed
      return [connects, await stream.next().then(() => undefined, reason => reason.message)]
    })() : await run({ next: () => 0, progress }, source)
    assert.deepEqual([connects, error], [1, 'mine'])
  }
  assert.throws(() => createStreamSession({ connect() {}, parse: v => v, retry: { next() {}, progress() {}, wait: 5 } }), { code: 'INVALID_OPTIONS' })
})

test('session: a finished stream gives its place and bytes back, also without the last ack', timed, async () => {
  const names = Array.from({ length: 20 }, (_, i) => `t${i}`)
  const net = network(new Map(names.map(n => [n, numbered(n, 5)])))
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry: eager(), maxStreams: 2 })
  for (const stream of names) {
    const deliveries = []
    for await (const delivery of session.open({ stream, afterSequence: 0 })) deliveries.push(delivery)
    const { activeStreams, queuedBytes } = session.stats()
    assert.deepEqual([deliveries.length, activeStreams, queuedBytes], [5, 0, 0])
    // A host that acknowledges after the loop still can.
    assert.deepEqual(deliveries.map(d => d.ack().afterSequence), upTo(5))
  }
  session.close()
})

test('session: the first bytes of a connection are reported, before any event', timed, async () => {
  const events = []
  let connects = 0, append
  const session = createStreamSession({
    parse: v => v, retry: eager(), onDiagnostic: ({ type, attempt }) => events.push([type, attempt]),
    connect: () => ({ send() {}, source: (async function* () {
      yield text.encode('\n')
      if (++connects === 1) throw new Error('cut')
      yield new Promise(resolve => { append = resolve })
    })() }),
  })
  const pull = session.open({ stream: 'a', afterSequence: 0 }).next()
  await until(() => append)
  assert.deepEqual(events, [['connected', 0], ['recoverable_error', undefined], ['reconnect_scheduled', 1], ['connected', 1]])
  append(line('a', 1, 'x', { end: 'completed' }))
  await pull
  assert.equal(events.at(-1)[0], 'reconnect_succeeded')
  session.close()
})

test('session: silence, a hanging connect, a hanging close and a failed send all lead to a new connection', timed, async () => {
  const lines = numbered('a', 3)
  const never = new Promise(() => {})
  const plans = [
    () => never, // hanging connect
    () => ({ send() {}, source: { [Symbol.asyncIterator]: () => ({ next: () => never, return: () => never }) } }), // silent, close hangs
    () => ({ send: async () => { throw new Error('refused') }, source: (async function* () { yield lines[0]; await never })() }),
    () => ({ send: () => { throw new Error('refused') }, source: (async function* () { yield lines[1]; await never })() }),
    () => ({ send() {}, source: (async function* () { yield lines[1]; yield lines[2] })() }),
  ]
  const retry = eager(), signals = []
  const session = createStreamSession({
    connect: (requests, signal) => { signals.push(signal); return plans.shift()(requests) }, parse: v => v, retry,
    maxQueuedFramesPerStream: 1, idleTimeoutMs: 40, connectTimeoutMs: 40, closeTimeoutMs: 20,
  })
  assert.deepEqual(await read(session.open({ stream: 'a', afterSequence: 0 })), [1, 2, 3])
  const failures = retry.log.filter(e => e instanceof Error)
  assert.deepEqual(failures.map(e => e.code ?? e.message), ['CONNECT_TIMEOUT', 'IDLE_TIMEOUT', 'refused', 'refused'])
  assert.ok(failures[0] instanceof StreamInterruptedError)
  await until(() => signals.every(s => s.aborted))
})

test('session: aborts reject what waits, unread errors stay quiet, and close() ends every iterator', timed, async () => {
  const unhandled = []
  const listener = e => unhandled.push(e)
  process.on('unhandledRejection', listener)
  const logs = new Map([['a', [line('a', 1)]], ['b', [line('b', 1)]]])
  const local = new AbortController(), host = new AbortController()
  const session = createStreamSession({ connect: network(logs).connect, parse: v => v, retry: eager(), signal: host.signal })
  const a = session.open({ stream: 'a', afterSequence: 0 }, { signal: local.signal }), b = session.open({ stream: 'b', afterSequence: 0 })
  const c = session.open({ stream: 'c', afterSequence: 0 })
  await a.next()
  const waiting = a.next()
  local.abort('left')
  await assert.rejects(waiting, e => e === 'left')
  assert.equal(getEventListeners(local.signal, 'abort').length, 0)
  const blocked = c.next()
  host.abort('host')
  await assert.rejects(blocked, e => e === 'host')
  await assert.rejects(b.next(), e => e === 'host')
  assert.equal((await b.next()).done, true)

  const quiet = createStreamSession({ connect: () => { throw new Error('down') }, parse: v => v, retry: eager(0) })
  quiet.open({ stream: 'a', afterSequence: 0 }) // nobody reads, so nobody sees the error
  await turns()
  const closing = createStreamSession({ connect: network(logs).connect, parse: v => v, retry: eager() })
  const d = closing.open({ stream: 'a', afterSequence: 0 }), e = d.next()
  closing.close()
  assert.equal((await e).done, true)
  await turns(20)
  process.off('unhandledRejection', listener)
  assert.deepEqual(unhandled, [])
  assert.throws(() => createStreamSession({ parse: v => v }), ChatProtocolError)
})

/** A connection that the test drives: `give()` hands over one chunk, `end()` closes it. */
function wire(send = () => {}) {
  const chunks = []
  let wake, over = false
  return {
    send, give(...parts) { chunks.push(join(parts)); wake?.() }, end() { over = true; wake?.() },
    source: {
      [Symbol.asyncIterator]: () => ({
        async next() {
          while (chunks.length === 0 && !over) await new Promise(resolve => { wake = resolve })
          return chunks.length > 0 ? { done: false, value: chunks.shift() } : { done: true, value: undefined }
        },
        async return() { over = true; wake?.(); return { done: true, value: undefined } },
      }),
    },
  }
}

test('session: events that share a chunk with the error of their stream arrive before it', timed, async () => {
  const errors = {
    SEQUENCE_GAP: line('a', 4), INVALID_FRAME: text.encode('{"stream":"a","sequence":3}\n'), 'no': line('a', 3, 'boom'),
  }
  for (const [code, bad] of Object.entries(errors)) for (const waiting of [0, 1, 4]) {
    const link = wire()
    const session = createStreamSession({ connect: () => link, parse: v => { if (v === 'boom') throw new TypeError('no'); return v }, retry: eager() })
    const a = session.open({ stream: 'a', afterSequence: 0 }), b = session.open({ stream: 'b', afterSequence: 0 })
    const early = Array.from({ length: waiting }, () => a.next())
    await until(() => session.stats().connected)
    link.give(line('a', 1, 'one'), line('b', 1, 'first'), line('a', 2, 'two'), bad, line('a', 3, 'late'), line('b', 2, 'second'))
    await until(() => session.stats().failedStreams === 1 || waiting === 4)
    const steps = await Promise.allSettled([...early, ...Array.from({ length: 4 - waiting }, () => a.next())])
    assert.deepEqual(steps.map(s => s.value?.value?.frame.data ?? s.reason?.code ?? s.reason?.message ?? 'done'), ['one', 'two', code, 'done'])
    assert.deepEqual([(await b.next()).value.frame.data, (await b.next()).value.frame.data], ['first', 'second'])
    session.close()
  }
})

test('session: a cancel that nobody received is dropped when the host opens the name again', timed, async () => {
  const links = [], given = []
  const session = createStreamSession({
    connect: requests => { given.push(requests.map(q => q.type)); links.push(wire()); return links.at(-1) }, parse: v => v, retry: eager(20),
  })
  session.open({ stream: 'a', afterSequence: 0 }).cancel()
  const a = session.open({ stream: 'a', afterSequence: 0 })
  await until(() => session.stats().connected)
  assert.deepEqual(given, [['open']])
  links[0].give(line('a', 1))
  const { value } = await a.next()
  value.ack()
  await a.return()
  await until(() => !session.stats().connected)
  await turns(20)
  assert.equal(links.length, 1, 'no stream is open, so nothing connects')
  session.close()
})

test('session: cancel, open and cancel of one name on a slow link still stop the producer after a cut', timed, async () => {
  const links = [], given = []
  let release
  const session = createStreamSession({
    connect: requests => {
      given.push(requests.map(q => q.type))
      links.push(wire(() => new Promise(resolve => { release = resolve })))
      return links.at(-1)
    }, parse: v => v, retry: eager(20),
  })
  const other = session.open({ stream: 'other', afterSequence: 0 })
  const a = session.open({ stream: 'a', afterSequence: 0 })
  await until(() => session.stats().connected)
  a.cancel()
  session.open({ stream: 'a', afterSequence: 0 }).cancel()
  await other.return()
  release() // the first cancel arrives, the requests after it do not
  await turns()
  links[0].end()
  await until(() => links.length === 2)
  assert.deepEqual(given[1], ['cancel'])
  await until(() => !session.stats().connected)
  await turns(20)
  assert.equal(links.length, 2)
  session.close()
})

test('session: a send that hangs leaves no timer after a cut or close(), and sends nothing after it', timed, async () => {
  const timers = () => process.getActiveResourcesInfo().filter(t => t === 'Timeout').length
  const before = timers(), links = [], signals = []
  let sends = 0
  const session = createStreamSession({
    connect: (_, signal) => { signals.push(signal); links.push(wire(() => { sends++; return new Promise(() => {}) })); return links.at(-1) },
    parse: v => v, retry: eager(20), idleTimeoutMs: Infinity, connectTimeoutMs: Infinity,
  })
  session.open({ stream: 'a', afterSequence: 0 })
  for (let i = 1; i <= 5; i++) {
    await until(() => links.length === i && session.stats().connected)
    for (const name of ['b', 'c']) session.open({ stream: name + i, afterSequence: 0 })
    assert.equal(sends, i, 'one request at a time')
    if (i < 5) links.at(-1).end()
  }
  session.close()
  await until(() => signals.every(s => s.aborted))
  await turns(20)
  assert.ok(timers() <= before, `${timers()} timers`)
  assert.equal(sends, 5)
  assert.deepEqual(signals.map(s => getEventListeners(s, 'abort').length), [0, 0, 0, 0, 0])
})

test('session: wrong options for open() leave the last use of the name alone', timed, async () => {
  const link = wire()
  const session = createStreamSession({ connect: () => link, parse: v => v, retry: eager() })
  const a = session.open({ stream: 'a', afterSequence: 0 })
  await until(() => session.stats().connected)
  link.give(line('a', 1), line('a', 2, 'x', { end: 'completed' }))
  const { value } = await a.next()
  for (const [cursor, options] of [[{ stream: 'a', afterSequence: 0 }, { priority: 'urgent' }], [{ stream: 'a', afterSequence: -1 }, {}]]) {
    assert.throws(() => session.open(cursor, options), ChatProtocolError)
  }
  assert.deepEqual(value.ack(), { stream: 'a', afterSequence: 1 })
  assert.equal((await a.next()).value.frame.sequence, 2)
  assert.equal((await a.next()).done, true)
  session.close()
})

test('session: a stream that is opened at its end finishes without an event, also before a broken line', timed, async () => {
  for (const tail of [[], [text.encode('{"broken\n')]]) {
    const link = wire(), events = []
    const session = createStreamSession({ connect: () => link, parse: v => v, retry: eager(), onDiagnostic: e => events.push(e.type) })
    const a = session.open({ stream: 'a', afterSequence: 7 }), b = session.open({ stream: 'b', afterSequence: 0 })
    await until(() => session.stats().connected)
    link.give(line('a', 7, 'x', { end: 'failed' }), ...tail)
    assert.deepEqual(await a.next(), { done: true, value: undefined })
    assert.equal(a.ended, 'failed')
    if (tail.length > 0) await assert.rejects(b.next(), { code: 'INVALID_JSON' })
    assert.deepEqual(events, tail.length > 0 ? ['connected', 'protocol_error'] : ['connected'])
    session.close()
  }
})

test('session: a name that is opened again without its epoch goes on over the same connection', timed, async () => {
  const net = network(new Map([['a', numbered('a', 30, { epoch: 'r1' })], ['open', [line('open', 1)]]]))
  const session = createStreamSession({ connect: net.connect, parse: v => v, retry: eager() })
  session.open({ stream: 'open', afterSequence: 0 }) // keeps the connection
  const first = session.open({ stream: 'a', afterSequence: 0 })
  for (let i = 1; i <= 5; i++) (await first.next()).value.ack()
  await first.return()
  for (const after of [5, 0]) {
    const again = session.open({ stream: 'a', afterSequence: after })
    assert.deepEqual(await read(again), upTo(30).slice(after))
    assert.equal(again.ended, 'completed')
  }
  assert.equal(net.connects, 1)
  session.close()
})
