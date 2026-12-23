import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import {
  ChatProtocolError, IncompleteChatStreamError, ReplayWindowExpiredError,
  classifyStreamError, isRecoverableStreamError, isResyncRequiredError,
  createMemoryTransport, createReplayBuffer, createStreamMultiplexer, encode, encodeBatch,
  readFrames, readResumableFrames,
} from './dist/index.js'
import { createMemoryTransport as subpath } from '@phil8-li/open-resumable-chat-stream/transport'

const cursor = { stream: 'a', afterSequence: 0 }
const other = { stream: 'b', afterSequence: 0 }
const options = { cursor, parse: String }
const secret = 'synthetic payload 雨 🌍'
const line = (sequence, stream = 'a') => ({ stream, sequence, cursor: 10 * sequence, data: secret })
const frames = [line(1), line(2), line(3)]
const fault = (type, sequence = 2) => ({ type, stream: 'a', sequence })
const batch = encodeBatch(frames)
const lineBytes = encode(frames[0]).length - 1
const timed = { timeout: 2000 }
async function* chunks(...pieces) { yield* pieces }
async function collect(stream) {
  const seen = []
  for await (const { frame, ack } of stream) {
    seen.push(frame)
    assert.deepEqual(ack(), { stream: frame.stream, afterSequence: frame.sequence, cursor: frame.cursor })
  }
  return seen
}
function checkPrivate(...values) {
  for (const value of values) {
    assert.doesNotMatch(JSON.stringify(value), /synthetic payload|"data"|"message"|"error"/)
  }
}

test('transport subpath and reader reproduce arbitrary deterministic UTF-8 cuts, blank lines and duplicates', async () => {
  assert.equal(subpath, createMemoryTransport)
  for (const split of ['1byte', 'mid-utf8', 'random', 'fixed']) {
    const config = { frames, split, chunkBytes: 11, seed: 0x1234, blankLines: true, faults: [fault('duplicate')] }
    const transport = createMemoryTransport(config)
    const input = readFrames(transport.open(cursor), options)
    assert.deepEqual(await collect(input), frames)
    assert.equal(input.stats().duplicatesSuppressed, 1)
    const pieces = await Array.fromAsync(createMemoryTransport(config).open(cursor))
    assert.deepEqual(pieces, await Array.fromAsync(createMemoryTransport(config).open(cursor)))
    assert.ok(pieces.every(b => b.length <= (split === '1byte' ? 1 : 11)))
    if (split === 'mid-utf8') assert.ok(pieces.some(b => (b[0] & 0xc0) === 0x80))
    assert.equal(transport.stats().bytesSent, input.stats().bytesDecoded)
    checkPrivate(transport.stats(), input.stats())
  }
})

test('transport snapshots its log, never shares bytes and separates simulated network wait', timed, async () => {
  const original = line(1)
  const transport = createMemoryTransport({ frames: [original], networkDelayMs: 1 })
  original.sequence = 42
  const [piece] = await Array.fromAsync(transport.open(cursor))
  piece.fill(0)
  assert.deepEqual(await collect(readFrames(transport.open(cursor), options)), [frames[0]])
  assert.ok(transport.stats().networkWaitMs > 0)
  const delayed = createMemoryTransport({ frames, networkDelayMs: 60_000 })
  const ac = new AbortController()
  const next = delayed.open(cursor, ac.signal).next()
  ac.abort()
  await assert.rejects(next, e => e === ac.signal.reason)
  assert.equal(delayed.stats().bytesSent, 0)
})

for (const [type, code] of [
  ['out-of-order', 'SEQUENCE_GAP'], ['drop', 'SEQUENCE_GAP'], ['stale-cursor', 'INVALID_CURSOR'],
  ['oversized', 'FRAME_BYTE_LIMIT'], ['invalid-utf8', 'INVALID_UTF8'], ['malformed-json', 'INVALID_JSON'],
]) {
  test(`fault ${type} fails closed with a stable code and no reconnect`, async () => {
    const events = []
    const transport = createMemoryTransport({ frames, faults: [{ ...fault(type), bytes: 256 }] })
    const input = readResumableFrames(transport.connect, {
      ...options, maxBytes: 128, onDiagnostic: event => events.push(event),
    })
    assert.deepEqual((await input.next()).value.ack(), { stream: 'a', afterSequence: 1, cursor: 10 })
    await assert.rejects(input.next(), e => {
      assert.ok(e instanceof ChatProtocolError)
      assert.equal(e.code, code)
      assert.equal(classifyStreamError(e).kind, 'protocol')
      return true
    })
    assert.deepEqual(events, [{ type: 'protocol_error', code }])
    assert.equal(transport.stats().connections, 1)
    assert.equal(input.stats().protocolErrors, 1)
    assert.equal(input.stats().bufferedBytes, 0)
    checkPrivate(events)
  })
}

test('expiry requires a snapshot; the exact lower boundary still replays', async () => {
  const transport = createMemoryTransport({ frames, replayWindowFrames: 2 })
  const events = []
  const input = readResumableFrames(transport.connect, { ...options, onDiagnostic: e => events.push(e) })
  await assert.rejects(input.next(), e => {
    assert.ok(e instanceof ReplayWindowExpiredError && e instanceof IncompleteChatStreamError)
    assert.deepEqual([e.name, e.stream, e.requestedAfterSequence, e.earliestSequence, e.latestSequence],
      ['ReplayWindowExpiredError', 'a', 0, 2, 3])
    assert.deepEqual(classifyStreamError(e), {
      kind: 'resync_required', code: 'REPLAY_WINDOW_EXPIRED', recoverable: false, resyncRequired: true,
    })
    assert.ok(isResyncRequiredError(e) && !isRecoverableStreamError(e))
    return true
  })
  assert.deepEqual(events, [{ type: 'resync_required', code: 'REPLAY_WINDOW_EXPIRED' }])
  assert.equal(input.stats().resyncRequired, 1)
  assert.equal(input.stats().reconnects, 0)
  const valid = { ...cursor, afterSequence: 1, cursor: 10 }
  assert.deepEqual(await collect(readFrames(transport.open(valid), { ...options, cursor: valid })), frames.slice(1))
  assert.equal(new ChatProtocolError('generic').code, 'PROTOCOL_ERROR')
  assert.equal(classifyStreamError(new Error('network')).kind, 'recoverable')
  assert.equal(classifyStreamError(new DOMException('aborted', 'AbortError')).kind, 'aborted')
  assert.equal(isRecoverableStreamError(new Error(), AbortSignal.abort()), false)
})

test('mid-frame disconnects resume only durable acks, invalidate old deliveries and time recovery', async () => {
  const transport = createMemoryTransport({
    frames, replayOverlap: 1, split: 'random', faults: [fault('disconnect', 3), fault('disconnect', 3)],
  })
  const events = [], checkpoints = []
  const input = readResumableFrames((checkpoint, signal) => {
    checkpoints.push({ ...checkpoint })
    return transport.connect(checkpoint, signal)
  }, { ...options, maxQueuedFrames: 2, backoffMs: 1, onDiagnostic: e => events.push(e) })
  const first = (await input.next()).value
  first.ack().afterSequence = 99
  const stale = (await input.next()).value
  const replay = (await input.next()).value
  assert.deepEqual(replay.frame, stale.frame)
  assert.throws(stale.ack, { code: 'INVALID_ACK' })
  await delay(1)
  replay.ack()
  assert.deepEqual(await collect(input), frames.slice(2))
  assert.deepEqual(checkpoints, [cursor, { ...cursor, afterSequence: 1, cursor: 10 }, { ...cursor, afterSequence: 2, cursor: 20 }])
  const stats = input.stats()
  assert.equal(stats.reconnects, 2)
  assert.equal(stats.recoverableErrors, 2)
  assert.equal(stats.duplicatesSuppressed, 2)
  assert.equal(transport.stats().disconnects, 2)
  const times = events.filter(e => e.type === 'reconnect_succeeded').map(e => e.recoveryMs)
  assert.deepEqual(events.map(e => e.type), Array(2).fill(['recoverable_error', 'reconnect_scheduled', 'reconnect_succeeded']).flat())
  assert.ok(times.every(t => t > 0))
  assert.equal(stats.lastRecoveryMs, times[1])
  assert.equal(stats.totalRecoveryMs, times[0] + times[1])
  assert.equal(stats.maxRecoveryMs, Math.max(...times))
  checkPrivate(events, stats)
})

for (const mode of ['frames', 'bytes']) {
  test(`wait mode: slow durable ack gates ${mode}, high-water crossings and upstream pulls`, timed, async () => {
    const events = []
    let pulls = 0
    async function* producer() {
      for (const frame of frames) { pulls++; yield encode(frame) }
    }
    const input = readFrames(producer(), {
      ...options, backpressure: 'wait', onDiagnostic: e => events.push(e),
      ...(mode === 'frames' ? { maxQueuedFrames: 1, highWaterMarkFrames: 1 } :
        { maxQueuedFrames: 4, maxQueuedBytes: lineBytes + 1, highWaterMarkBytes: lineBytes }),
    })
    const first = (await input.next()).value
    let delivered = false
    const next = input.next().then(step => { delivered = true; return step.value })
    await delay(10)
    assert.equal(delivered, false)
    assert.equal(pulls, mode === 'frames' ? 1 : 2)
    assert.equal(input.stats().queuedBytes, lineBytes)
    assert.equal(first.ack().afterSequence, 1)
    const second = await next
    assert.deepEqual(second.frame, frames[1])
    second.ack()
    await collect(input)
    assert.equal(input.stats().peakQueuedFrames, 1)
    assert.equal(input.stats().peakQueuedBytes, lineBytes)
    assert.equal(input.stats().backpressureWaits, 1)
    assert.ok(input.stats().backpressureWaitMs > 0)
    assert.deepEqual(events.map(e => e.type), [
      'high_water_mark', 'backpressure_enter', 'backpressure_exit', 'high_water_mark', 'high_water_mark',
    ])
    checkPrivate(events)
  })
}

test('queue and pending limits fail closed; impossible waits never hang', timed, async () => {
  for (const [settings, code] of [
    [{ backpressure: 'wait', maxQueuedBytes: lineBytes - 1 }, 'QUEUE_BYTE_LIMIT'],
    [{ maxPendingBytes: batch.length - 1 }, 'PENDING_BYTE_LIMIT'],
    [{ highWaterMarkFrames: 0 }, 'INVALID_OPTIONS'], [{ highWaterMarkBytes: NaN }, 'INVALID_OPTIONS'],
    [{ backpressure: 'other' }, 'INVALID_OPTIONS'],
  ]) {
    await assert.rejects(readFrames(chunks(batch), { ...options, ...settings }).next(), { code })
  }
  const input = readFrames(chunks(batch), options)
  await input.next()
  await assert.rejects(input.next(), { code: 'QUEUE_FRAME_LIMIT' })
})

for (const action of ['abort', 'return', 'throw']) {
  test(`${action} interrupts a pending wait, invalidates ack and releases decoder and transport`, timed, async () => {
    const ac = new AbortController()
    const reason = new Error(secret)
    const events = []
    let cleaned = false
    const entered = Promise.withResolvers()
    const input = readResumableFrames(async function* () {
      try { yield batch } finally { cleaned = true }
    }, {
      ...options, backpressure: 'wait', signal: ac.signal,
      onDiagnostic(e) { events.push(e); if (e.type === 'backpressure_enter') entered.resolve() },
    })
    const first = (await input.next()).value
    const next = input.next()
    await entered.promise
    assert.ok(input.stats().bufferedBytes > 0)
    if (action === 'abort') {
      ac.abort(reason)
      await assert.rejects(next, e => e === reason)
      assert.throws(first.ack, e => e === reason)
      assert.equal(events.filter(e => e.type === 'cancelled').length, 1)
    } else {
      if (action === 'return') assert.ok((await input.return()).done)
      else await assert.rejects(input.throw(reason), e => e === reason)
      assert.ok((await next).done)
      assert.throws(first.ack, { code: 'INVALID_ACK' })
    }
    assert.ok(cleaned)
    assert.equal(input.stats().bufferedBytes, 0)
    assert.equal(input.stats().queuedBytes, 0)
    assert.equal(input.stats().reconnects, 0)
    assert.equal(getEventListeners(ac.signal, 'abort').length, 0)
    checkPrivate(events)
  })
}

for (const phase of ['connect', 'pull', 'backoff']) {
  test(`abort interrupts stalled ${phase} without retry or leaking listeners`, timed, async () => {
    const ac = new AbortController()
    const events = []
    const stall = () => {
      queueMicrotask(() => ac.abort(new Error(secret)))
      return new Promise(() => {})
    }
    let returned = false
    const input = readResumableFrames(() => {
      if (phase === 'connect') return stall()
      if (phase === 'backoff') throw new Error(secret)
      return {
        [Symbol.asyncIterator]() { return this }, next: stall,
        return() { returned = true; return new Promise(() => {}) },
      }
    }, { ...options, signal: ac.signal, backoffMs: 60_000, onReconnect: stall, onDiagnostic: e => events.push(e) })
    await assert.rejects(input.next(), e => e === ac.signal.reason)
    assert.equal(returned, phase === 'pull')
    assert.equal(input.stats().reconnects, phase === 'backoff' ? 1 : 0)
    assert.equal(events.at(-1).type, 'cancelled')
    assert.equal(getEventListeners(ac.signal, 'abort').length, 0)
    checkPrivate(events)
  })
}

test('many pulls use one abort listener; parser and consumer exceptions never reconnect', async () => {
  const ac = new AbortController()
  const tracker = test.mock.method(ac.signal, 'addEventListener')
  const transport = createMemoryTransport({ frames, split: '1byte' })
  const input = readResumableFrames(transport.connect, { ...options, signal: ac.signal })
  await collect(input)
  assert.equal(tracker.mock.callCount(), 1)
  tracker.mock.restore()
  for (const parser of [true, false]) {
    const events = []
    const error = new Error(secret)
    const reader = readResumableFrames(transport.connect, {
      ...options, parse(value) { if (parser) throw error; return value },
      shouldReconnect: () => true, onDiagnostic: e => events.push(e),
    })
    if (parser) await assert.rejects(reader.next(), e => e === error)
    else {
      await reader.next()
      await assert.rejects(reader.throw(error), e => e === error)
    }
    assert.equal(reader.stats().reconnects, 0)
    assert.deepEqual(events, parser ? [{ type: 'protocol_error', code: 'PARSE_ERROR' }] : [])
  }
})

test('multiplexed abort discards in-flight frames and retained bytes without stalling siblings', async () => {
  const events = []
  const ac = new AbortController()
  const mux = createStreamMultiplexer({ parse: String, allowDynamicStreams: false, onDiagnostic: e => events.push(e) })
  mux.register(cursor, { signal: ac.signal })
  mux.register(other)
  const transport = createMemoryTransport({ frames: [...frames, line(1, 'b'), line(2, 'b'), line(3, 'b')], split: 'random' })
  const seen = []
  let outstanding
  for await (const bytes of transport.openMultiplexed([cursor, other])) {
    mux.push(bytes, d => {
      seen.push([d.stream, d.frame.sequence])
      if (d.stream === 'a') outstanding = d
      else {
        if (d.frame.sequence === 1) {
          assert.equal(mux.stats().queuedBytes, lineBytes * 2)
          ac.abort(new Error(secret))
          assert.equal(mux.stats().queuedBytes, lineBytes)
        }
        d.ack()
      }
    })
  }
  mux.finish()
  assert.deepEqual(seen, [['a', 1], ['b', 1], ['b', 2], ['b', 3]])
  assert.equal(mux.stats().peakQueuedBytes, lineBytes * 2)
  assert.equal(mux.stats().queuedBytes, 0)
  assert.equal(mux.stats().cancelledFramesDropped, 2)
  assert.equal(mux.stats().cancelledStreams, 1)
  assert.equal(mux.cursor('b').afterSequence, 3)
  assert.throws(outstanding.ack, e => e === ac.signal.reason)
  assert.throws(() => mux.ack('a'), { code: 'STREAM_CANCELLED' })
  assert.ok(mux.isCancelled('a'))
  assert.deepEqual(events.map(e => e.type), ['cancelled', 'cancelled_frame_dropped', 'cancelled_frame_dropped'])
  checkPrivate(events, mux.stats())
})

test('FIFO cancellation tombstones are bounded; re-register never revives an old delivery', () => {
  const mux = createStreamMultiplexer({ parse: String, maxCancelledStreams: 2, maxStreams: 1 })
  mux.push(batch)
  const [stale] = mux.drain('a')
  assert.ok(mux.cancel('a'))
  assert.equal(mux.cancel('a'), false)
  assert.equal(mux.stats().queuedBytes, 0)
  mux.push(encode(line(77)))
  mux.register(cursor)
  assert.ok(!mux.isCancelled('a'))
  mux.push(encode(line(1)))
  assert.throws(stale.ack, { code: 'STREAM_CANCELLED' })
  assert.throws(() => mux.ack('a'), { code: 'INVALID_ACK' })
  assert.equal(mux.cursor('a').afterSequence, 0)
  assert.equal(mux.drain('a').length, 1)
  assert.equal(mux.ack('a').afterSequence, 1)
  mux.cancel('a')
  for (const stream of ['b', 'c']) mux.register({ stream, afterSequence: 0 }, { signal: AbortSignal.abort() })
  assert.equal(mux.isCancelled('a'), false)
  assert.ok(mux.isCancelled('b') && mux.isCancelled('c'))
  assert.equal(mux.push(encode(line(1))), 1)
  mux.close()
  assert.equal(mux.stats().queuedBytes, 0)
})

test('cancellation during parse drops only that stream; unregister, cancel and close detach listeners', () => {
  const ac = new AbortController()
  const mux = createStreamMultiplexer({ parse(v, name) { if (name === 'a') ac.abort(); return v } })
  mux.register(cursor, { signal: ac.signal })
  assert.equal(mux.push(encodeBatch([line(1), line(1, 'b'), line(2)])), 1)
  assert.equal(mux.stats().cancelledFramesDropped, 2)
  assert.equal(mux.drain('b').length, 1)
  assert.equal(mux.ack('b').afterSequence, 1)
  for (const operation of ['unregister', 'cancel', 'close']) {
    const { signal } = new AbortController()
    mux.register(cursor, { signal })
    assert.equal(getEventListeners(signal, 'abort').length, 1)
    mux[operation]('a')
    assert.equal(getEventListeners(signal, 'abort').length, 0)
  }
})

test('byte pressure rechecks capacity after each ack, without parsing a blocked frame', timed, async () => {
  const large = { ...line(3), data: secret + 'x'.repeat(12) }
  const parsed = []
  const input = readResumableFrames(() => chunks(encodeBatch([line(1), line(2), large])), {
    ...options, backpressure: 'wait', maxQueuedFrames: 3, maxQueuedBytes: lineBytes * 2,
    parse(value) { parsed.push(value); return value },
  })
  const first = (await input.next()).value
  const second = (await input.next()).value
  const third = input.next()
  assert.throws(second.ack, { code: 'INVALID_ACK' })
  first.ack()
  await delay(1)
  assert.equal(parsed.length, 2)
  assert.equal(input.stats().queuedBytes, lineBytes)
  second.ack()
  assert.deepEqual((await third).value.frame, large)
  assert.equal(input.stats().backpressureWaits, 1)
  assert.equal(input.stats().peakQueuedBytes, lineBytes * 2)
  await input.return()
})

test('abort while suspended at delivery releases the backlog before the next pull', async () => {
  const ac = new AbortController()
  const input = readResumableFrames(() => chunks(batch), { ...options, signal: ac.signal })
  const first = (await input.next()).value
  assert.ok(input.stats().bufferedBytes > 0)
  ac.abort(new Error(secret))
  assert.equal(input.stats().bufferedBytes, 0)
  assert.equal(input.stats().queuedBytes, 0)
  assert.throws(first.ack, e => e === ac.signal.reason)
  await assert.rejects(input.next(), e => e === ac.signal.reason)
  assert.equal(input.stats().reconnects, 0)
})

test('createReplayBuffer.replayOrThrow throws ReplayWindowExpiredError on evicted or ahead cursors', () => {
  const rb = createReplayBuffer({ stream: 'hist', maxFrames: 2 })
  rb.append('m1', 10)
  rb.append('m2', 20)
  rb.append('m3', 30)
  const ok = rb.replayOrThrow(1)
  assert.equal(ok.gap, false)
  assert.deepEqual(ok.frames.map(f => f.sequence), [2, 3])
  assert.throws(() => rb.replayOrThrow(0), e => {
    assert.ok(e instanceof ReplayWindowExpiredError)
    assert.equal(e.code, 'REPLAY_WINDOW_EXPIRED')
    assert.equal(e.stream, 'hist')
    assert.equal(e.requestedAfterSequence, 0)
    assert.equal(e.earliestSequence, 2)
    assert.equal(e.latestSequence, 3)
    assert.equal(isResyncRequiredError(e), true)
    return true
  })
  assert.throws(() => rb.replayOrThrow({ stream: 'hist', afterSequence: 9 }), ReplayWindowExpiredError)
})

test('transport rejects future checkpoints with ReplayWindowExpiredError', async () => {
  const transport = createMemoryTransport({ frames })
  const future = { stream: 'a', afterSequence: 99 }
  await assert.rejects(
    readFrames(transport.open(future), { cursor: future, parse: String }).next(),
    e => {
      assert.ok(e instanceof ReplayWindowExpiredError)
      assert.equal(e.code, 'REPLAY_WINDOW_EXPIRED')
      assert.equal(e.requestedAfterSequence, 99)
      assert.equal(e.earliestSequence, 1)
      assert.equal(e.latestSequence, 3)
      return true
    },
  )
})

test('iterator return() interrupts a stalled transport pull without an AbortSignal', timed, async () => {
  let returned = false
  const stalled = {
    [Symbol.asyncIterator]() { return this },
    next() { return new Promise(() => {}) },
    async return() { returned = true; return { value: undefined, done: true } },
  }
  const stream = readResumableFrames(() => stalled, { cursor, parse: String })
  const pullPromise = stream.next()
  await delay(5)
  const end = await stream.return()
  assert.equal(end.done, true)
  assert.equal((await pullPromise).done, true)
  assert.equal(returned, true)
})

test('multiplexer ack() refuses to commit an undelivered buffered frame', () => {
  const mux = createStreamMultiplexer({ parse: String })
  mux.push(encodeBatch([line(1), line(2)]))
  assert.throws(() => mux.ack('a'), { code: 'INVALID_ACK' })
  assert.throws(() => mux.ack('a', 1), { code: 'INVALID_ACK' })
  assert.equal(mux.cursor('a').afterSequence, 0)
  const items = mux.drain('a')
  assert.equal(items.length, 2)
  assert.equal(mux.ack('a', 1).afterSequence, 1)
  assert.equal(mux.ack('a', 2).afterSequence, 2)
})

test('multiplexer recovers cleanly after recoverable queue/pending/stream limit errors without bricking', () => {
  // 1. QUEUE_FRAME_LIMIT recovery after drain + ack
  const mux1 = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  assert.equal(mux1.push(encode(line(1))), 1)
  assert.throws(() => mux1.push(encode(line(2))), { code: 'QUEUE_FRAME_LIMIT' })
  const d1 = mux1.drain('a')
  assert.equal(d1.length, 1)
  assert.equal(d1[0].ack().afterSequence, 1)
  assert.equal(mux1.push(encode(line(2))), 1)
  assert.equal(mux1.drain('a')[0].ack().afterSequence, 2)
  assert.equal(mux1.finish(), 0)
  assert.throws(() => mux1.push(encode(line(3))), { code: 'READER_CLOSED' })

  // 2. QUEUE_BYTE_LIMIT recovery (both transient queue full -> drain/ack+flush and oversized single-frame rejection)
  const mux2 = createStreamMultiplexer({
    parse: String,
    maxQueuedFramesPerStream: 4,
    maxQueuedBytesPerStream: lineBytes + 10,
  })
  assert.equal(mux2.push(encode(line(1))), 1)
  assert.throws(() => mux2.push(encode(line(2))), { code: 'QUEUE_BYTE_LIMIT' })
  mux2.drain('a')[0].ack()
  assert.equal(mux2.push(new Uint8Array(0)), 1) // flushes stashed line(2)
  assert.equal(mux2.drain('a')[0].ack().afterSequence, 2)
  // Oversized single frame (> maxQueuedBytesPerStream) is rejected and NOT stashed, so valid line(3) succeeds
  assert.throws(
    () => mux2.push(encode({ stream: 'a', sequence: 3, cursor: 30, data: 'x'.repeat(300) })),
    { code: 'QUEUE_BYTE_LIMIT' },
  )
  assert.equal(mux2.stats().bufferedBytes, 0)
  assert.equal(mux2.push(encode(line(3))), 1)
  assert.equal(mux2.drain('a')[0].ack().afterSequence, 3)

  // 3. PENDING_BYTE_LIMIT recovery on oversized chunk without corrupting decoder
  const mux3 = createStreamMultiplexer({ parse: String, maxPendingBytes: lineBytes + 16 })
  assert.throws(
    () => mux3.push(encodeBatch([line(1), line(2), line(3)])),
    { code: 'PENDING_BYTE_LIMIT' },
  )
  assert.equal(mux3.stats().bufferedBytes, 0)
  assert.equal(mux3.push(encode(line(1))), 1)
  assert.equal(mux3.drain('a')[0].ack().afterSequence, 1)

  // 4. STREAM_LIMIT and UNKNOWN_STREAM recovery after unregister/register
  const mux4 = createStreamMultiplexer({ parse: String, maxStreams: 1, allowDynamicStreams: false })
  assert.throws(() => mux4.push(encode(line(1))), { code: 'UNKNOWN_STREAM' })
  mux4.register(cursor)
  assert.equal(mux4.push(encode(line(1))), 1)
  assert.equal(mux4.drain('a')[0].ack().afterSequence, 1)
  assert.throws(() => mux4.push(encode(line(1, 'b'))), { code: 'UNKNOWN_STREAM' })
  assert.equal(mux4.unregister('a'), true)
  mux4.register(other)
  assert.equal(mux4.push(encode(line(1, 'b'))), 1)
  assert.equal(mux4.drain('b')[0].ack().afterSequence, 1)

  const mux5 = createStreamMultiplexer({ parse: String, maxStreams: 1 })
  assert.equal(mux5.push(encode(line(1))), 1)
  assert.throws(() => mux5.push(encode(line(1, 'b'))), { code: 'STREAM_LIMIT' })
  assert.equal(mux5.unregister('a'), true)
  assert.equal(mux5.push(encode(line(1, 'b'))), 1)
  assert.equal(mux5.drain('b')[0].ack().afterSequence, 1)
})

test('multiplexer terminal wire errors and abort fail closed and release buffered decoder bytes', () => {
  // Terminal INVALID_JSON releases unread trailing bytes and closes mux
  const muxJson = createStreamMultiplexer({ parse: String })
  const trailing = encode({ stream: 'a', sequence: 2, data: 'y'.repeat(1024) })
  assert.throws(
    () => muxJson.push(Buffer.concat([Buffer.from('{"stream":"a","sequence":1,"data":BROKEN}\n'), trailing])),
    { code: 'INVALID_JSON' },
  )
  assert.equal(muxJson.stats().bufferedBytes, 0)
  assert.throws(() => muxJson.push(encode(line(1))), { code: 'READER_CLOSED' })

  // Terminal INVALID_UTF8 releases unread trailing bytes and closes mux
  const muxUtf8 = createStreamMultiplexer({ parse: String })
  assert.throws(
    () => muxUtf8.push(Buffer.concat([Uint8Array.of(0xff, 0xfe, 0x0a), trailing])),
    { code: 'INVALID_UTF8' },
  )
  assert.equal(muxUtf8.stats().bufferedBytes, 0)
  assert.throws(() => muxUtf8.push(encode(line(1))), { code: 'READER_CLOSED' })

  // Terminal FRAME_BYTE_LIMIT releases unread trailing bytes and closes mux
  const muxLimit = createStreamMultiplexer({ parse: String, maxBytes: 64 })
  assert.throws(
    () => muxLimit.push(Buffer.concat([encode({ stream: 'a', sequence: 1, data: 'z'.repeat(128) }), trailing])),
    { code: 'FRAME_BYTE_LIMIT' },
  )
  assert.equal(muxLimit.stats().bufferedBytes, 0)
  assert.throws(() => muxLimit.push(encode(line(1))), { code: 'READER_CLOSED' })

  // Mux-level AbortSignal releases buffered partial bytes
  const ac = new AbortController()
  const muxAbort = createStreamMultiplexer({ parse: String, signal: ac.signal })
  const partial = encode(line(1)).subarray(0, 12)
  assert.equal(muxAbort.push(partial), 0)
  assert.equal(muxAbort.stats().bufferedBytes, 12)
  const reason = new Error('mux aborted')
  ac.abort(reason)
  assert.throws(() => muxAbort.push(encode(line(1))), e => e === reason)
  assert.equal(muxAbort.stats().bufferedBytes, 0)
})

test('wait mode fails immediately on oversized frame > maxQueuedBytes even when queuedFrames > 0', timed, async () => {
  const oversized = { stream: 'a', sequence: 2, cursor: 20, data: 'x'.repeat(256) }
  const wire = encodeBatch([line(1), oversized])
  const events = []
  const stream = readFrames(chunks(wire), {
    ...options,
    backpressure: 'wait',
    maxQueuedFrames: 4,
    maxQueuedBytes: lineBytes + 16,
    onDiagnostic: e => events.push(e),
  })
  const first = (await stream.next()).value
  assert.equal(first.frame.sequence, 1)
  // Do NOT ack first: frame 2 exceeds maxQueuedBytes and can never fit even after ack.
  await assert.rejects(stream.next(), { code: 'QUEUE_BYTE_LIMIT' })
  const st = stream.stats()
  assert.equal(st.backpressureWaits, 0)
  assert.equal(st.backpressureWaitMs, 0)
  assert.equal(st.bufferedBytes, 0)
  assert.equal(st.queuedFrames, 0)
  assert.equal(st.queuedBytes, 0)
  assert.equal(events.some(e => e.type === 'backpressure_enter' || e.type === 'backpressure_exit'), false)
  assert.deepEqual(events.filter(e => e.type === 'protocol_error'), [{ type: 'protocol_error', code: 'QUEUE_BYTE_LIMIT' }])
  assert.throws(first.ack, { code: 'INVALID_ACK' })

  // Same check for readResumableFrames (must never reconnect or stall)
  let connects = 0
  const rEvents = []
  const resumable = readResumableFrames(() => { connects++; return chunks(wire) }, {
    ...options,
    backpressure: 'wait',
    maxReconnects: 3,
    maxQueuedFrames: 4,
    maxQueuedBytes: lineBytes + 16,
    onDiagnostic: e => rEvents.push(e),
  })
  await resumable.next()
  await assert.rejects(resumable.next(), { code: 'QUEUE_BYTE_LIMIT' })
  assert.equal(connects, 1)
  assert.equal(resumable.stats().reconnects, 0)
  assert.equal(resumable.stats().backpressureWaits, 0)
  assert.equal(rEvents.some(e => e.type === 'backpressure_enter'), false)
})

test('createReplayBuffer default 1024 cap, dual frame/byte caps, caught-up vs gap, and snapshot-recovery dedup', async () => {
  // 1. Default maxFrames = 1024
  const defBuf = createReplayBuffer({ stream: 'def' })
  for (let i = 1; i <= 1200; i++) defBuf.append(`d-${i}`, i * 2)
  assert.equal(defBuf.size, 1024)
  assert.equal(defBuf.evictedBefore(), 177)
  assert.equal(defBuf.replayAfter(175).gap, true)
  assert.throws(() => defBuf.replayOrThrow(175), ReplayWindowExpiredError)
  assert.equal(defBuf.replayAfter(176).gap, false)
  assert.equal(defBuf.replayAfter(176).frames.length, 1024)
  // Caught-up vs gap distinction
  assert.deepEqual(defBuf.replayAfter(1200), {
    frames: [], encoded: [], gap: false, earliestSequence: 177, latestSequence: 1200,
  })
  assert.equal(defBuf.replayOrThrow(1200).gap, false)
  assert.equal(defBuf.replayAfter(1201).gap, true)
  assert.throws(() => defBuf.replayOrThrow(1201), ReplayWindowExpiredError)

  // 2. Dual frame-count & byte-size limits + atomic oversized rejection preserving valid buffered frames
  const dualBuf = createReplayBuffer({ stream: 'dual', maxFrames: 8, maxBytes: 240 })
  for (let i = 1; i <= 12; i++) dualBuf.append(`p-${i}-雨`, i * 3)
  const beforeOversize = { size: dualBuf.size, bytes: dualBuf.stats().bytes, latest: dualBuf.latestCursor(), ev: dualBuf.evictedBefore() }
  assert.ok(beforeOversize.size <= 8)
  assert.ok(beforeOversize.bytes <= 240)
  assert.throws(() => dualBuf.append('O'.repeat(300)), { code: 'FRAME_BYTE_LIMIT' })
  assert.equal(dualBuf.size, beforeOversize.size)
  assert.equal(dualBuf.stats().bytes, beforeOversize.bytes)
  assert.deepEqual(dualBuf.latestCursor(), beforeOversize.latest)
  assert.equal(dualBuf.evictedBefore(), beforeOversize.ev)

  // 3. End-to-end snapshot recovery deduplication (zero duplicate frames across overlap + concurrent live appends + eviction race)
  const srvBuf = createReplayBuffer({ stream: 'ans', maxFrames: 6 })
  const log = []
  const pushServer = text => {
    const entry = srvBuf.append(text, (log.length + 1) * 10)
    log.push(entry.frame)
  }
  for (let i = 1; i <= 12; i++) pushServer(`token-${i} 雨`) // retains 7..12

  // Client stuck at expired cursor 2 -> MUST fail with ReplayWindowExpiredError, NEVER silent gap
  let expiredErr = null
  const expiredReader = readResumableFrames(
    async function* (c) {
      const r = srvBuf.replayOrThrow(c)
      for (const b of r.encoded) yield b
    },
    { cursor: { stream: 'ans', afterSequence: 2 }, parse: String, maxReconnects: 3 },
  )
  try {
    for await (const { ack } of expiredReader) ack()
  } catch (e) {
    expiredErr = e
  }
  assert.ok(expiredErr instanceof ReplayWindowExpiredError)
  assert.equal(expiredErr.resyncRequired, true)
  assert.equal(isResyncRequiredError(expiredErr), true)
  assert.equal(expiredReader.stats().reconnects, 0)

  // Host fetches authoritative snapshot at seq 10 while server advances to 14 (overlap 9..10 + new 11..14)
  const snapshotSeq = 10
  const committed = log.slice(0, snapshotSeq).map(f => ({ seq: f.sequence, data: f.data }))
  let durableCursor = { stream: 'ans', afterSequence: snapshotSeq, cursor: snapshotSeq * 10 }
  pushServer('token-13 🌍')
  pushServer('token-14 ✅') // srvBuf now retains 9..14

  const resumed = readResumableFrames(
    async function* (c) {
      // Server intentionally replays 2 overlap frames (9, 10) plus new frames (11..14) split mid-UTF-8
      const overlapStart = Math.max(srvBuf.evictedBefore() - 1, c.afterSequence - 2)
      const r = srvBuf.replayOrThrow(overlapStart)
      const wire = Buffer.concat(r.encoded.map(b => Buffer.from(b)))
      for (let off = 0; off < wire.byteLength; off += 5) {
        yield wire.subarray(off, Math.min(wire.byteLength, off + 5))
      }
    },
    { cursor: durableCursor, parse: String, maxReconnects: 2 },
  )
  const deliveredAfterSnapshot = []
  for await (const { frame, ack } of resumed) {
    deliveredAfterSnapshot.push(frame.sequence)
    committed.push({ seq: frame.sequence, data: frame.data })
    durableCursor = ack()
  }
  assert.deepEqual(deliveredAfterSnapshot, [11, 12, 13, 14])
  assert.equal(resumed.stats().duplicatesSuppressed, 2) // 9 and 10 suppressed
  assert.equal(committed.length, 14)
  assert.deepEqual(committed.map(x => x.seq), Array.from({ length: 14 }, (_, i) => i + 1))
  assert.deepEqual(durableCursor, { stream: 'ans', afterSequence: 14, cursor: 140 })

  // Concurrent eviction race during snapshot recovery: snapshot at 10, server evicts to 13..18 -> MUST throw ReplayWindowExpiredError again
  for (let i = 15; i <= 18; i++) pushServer(`token-${i}`) // retains 13..18
  assert.throws(
    () => srvBuf.replayOrThrow({ stream: 'ans', afterSequence: 10, cursor: 100 }),
    ReplayWindowExpiredError,
  )
  // Second snapshot at tip (18) + caught-up overlap reconnect -> 0 duplicates delivered
  const tipCursor = srvBuf.latestCursor()
  const tipResumed = readResumableFrames(
    async function* () {
      const r = srvBuf.replayOrThrow(16) // replays 17, 18 (both already in snapshot!)
      for (const b of r.encoded) yield b
    },
    { cursor: tipCursor, parse: String },
  )
  const tipDelivered = []
  for await (const { frame, ack } of tipResumed) { tipDelivered.push(frame.sequence); ack() }
  assert.deepEqual(tipDelivered, [])
  assert.equal(tipResumed.stats().duplicatesSuppressed, 2)
})

test('multiplexer recovers deterministically from multi-frame backpressure, split trailing frames, and idle/in-callback abort', () => {
  // 1A. Complete-line batch [a#1, a#2, a#3]: drain+ack #1 then re-push #2 -> delivers #2, stashes #3, NO SEQUENCE_GAP!
  const muxRepro = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  assert.throws(
    () => muxRepro.push(encodeBatch([line(1, 'a'), line(2, 'a'), line(3, 'a')])),
    { code: 'QUEUE_FRAME_LIMIT' },
  )
  assert.ok(muxRepro.stats().bufferedBytes > 0)
  assert.equal(muxRepro.drain('a')[0].ack().afterSequence, 1)
  assert.throws(() => muxRepro.push(encode(line(2, 'a'))), { code: 'QUEUE_FRAME_LIMIT' })
  assert.equal(muxRepro.drain('a')[0].ack().afterSequence, 2)
  assert.equal(muxRepro.push(new Uint8Array(0)), 1) // delivers #3, suppresses re-pushed #2
  assert.equal(muxRepro.drain('a')[0].ack().afterSequence, 3)
  assert.equal(muxRepro.finish(), 0)
  assert.equal(muxRepro.stats().bufferedBytes, 0)
  assert.equal(muxRepro.stats().duplicatesSuppressed, 1)
  assert.equal(muxRepro.cursor('a').afterSequence, 3)

  // 1B. Multi-frame batch with split trailing frame [a#1, a#2, a#3, a#4_head] + a#4_tail -> 0 gaps, 0 dupes
  const muxSplit = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  const f4Bytes = encode(line(4, 'a'))
  const f4Split = Math.floor(f4Bytes.byteLength / 2)
  assert.throws(
    () => muxSplit.push(Buffer.concat([encodeBatch([line(1, 'a'), line(2, 'a'), line(3, 'a')]), f4Bytes.subarray(0, f4Split)])),
    { code: 'QUEUE_FRAME_LIMIT' },
  )
  assert.equal(muxSplit.drain('a')[0].ack().afterSequence, 1)
  assert.throws(() => muxSplit.push(new Uint8Array(0)), { code: 'QUEUE_FRAME_LIMIT' }) // delivers #2, stashes #3
  assert.equal(muxSplit.drain('a')[0].ack().afterSequence, 2)
  assert.throws(() => muxSplit.push(f4Bytes.subarray(f4Split)), { code: 'QUEUE_FRAME_LIMIT' }) // delivers #3, reassembles & stashes #4
  assert.equal(muxSplit.drain('a')[0].ack().afterSequence, 3)
  assert.equal(muxSplit.finish(), 1) // delivers #4 and releases decoder
  assert.equal(muxSplit.drain('a')[0].ack().afterSequence, 4)
  assert.equal(muxSplit.stats().bufferedBytes, 0)
  assert.equal(muxSplit.stats().duplicatesSuppressed, 0)
  assert.equal(muxSplit.cursor('a').afterSequence, 4)

  // 1C. Multi-frame batch QUEUE_BYTE_LIMIT transient recovery + cancel-while-deferred drops stashed frame
  const muxBytes = createStreamMultiplexer({
    parse: String,
    maxQueuedFramesPerStream: 4,
    maxQueuedBytesPerStream: lineBytes + 10,
  })
  assert.throws(
    () => muxBytes.push(encodeBatch([line(1, 'a'), line(2, 'a'), line(1, 'b')])),
    { code: 'QUEUE_BYTE_LIMIT' },
  )
  assert.ok(muxBytes.stats().bufferedBytes > 0)
  assert.equal(muxBytes.drain('a')[0].ack().afterSequence, 1)
  assert.equal(muxBytes.push(new Uint8Array(0)), 2) // delivers a#2 and b#1 in exact wire order
  assert.equal(muxBytes.drain('a')[0].ack().afterSequence, 2)
  assert.equal(muxBytes.drain('b')[0].ack().afterSequence, 1)
  assert.equal(muxBytes.stats().bufferedBytes, 0)

  // Cancel stream while its frame is stashed in deferredLine -> drops stashed frame cleanly without stalling sibling
  const muxCancelDeferred = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  assert.throws(
    () => muxCancelDeferred.push(encodeBatch([line(1, 'a'), line(2, 'a'), line(1, 'b')])),
    { code: 'QUEUE_FRAME_LIMIT' },
  )
  assert.equal(muxCancelDeferred.cancel('a'), true)
  assert.equal(muxCancelDeferred.push(new Uint8Array(0)), 1)
  assert.equal(muxCancelDeferred.drain('b')[0].ack().afterSequence, 1)
  assert.equal(muxCancelDeferred.stats().cancelledFramesDropped, 1)
  assert.equal(muxCancelDeferred.stats().bufferedBytes, 0)

  // 2. PENDING_CHUNK_LIMIT recovery via empty push flush after draining/acking full stream
  const mux2 = createStreamMultiplexer({ parse: String, maxQueuedFramesPerStream: 1 })
  // Chunk 1: a#1 delivered, a#2 stashed in deferredLine, a#3 & b#1 remain in headChunk
  assert.throws(
    () => mux2.push(encodeBatch([line(1, 'a'), line(2, 'a'), line(3, 'a'), line(1, 'b')])),
    { code: 'QUEUE_FRAME_LIMIT' },
  )
  // Push chunk 2 -> fills nextChunk, then deferred a#2 hits QUEUE_FRAME_LIMIT again while both chunk slots stay occupied!
  assert.throws(
    () => mux2.push(encode(line(1, 'c'))),
    { code: 'QUEUE_FRAME_LIMIT' },
  )
  // Both headChunk and nextChunk are occupied -> chunk 3 hits PENDING_CHUNK_LIMIT without bricking mux2!
  assert.throws(
    () => mux2.push(encode(line(1, 'd'))),
    { code: 'PENDING_CHUNK_LIMIT' },
  )
  // Drain/ack 'a' and step through deferred a#2 -> a#3 -> b#1 & c#1 cleanly with 0 gaps!
  mux2.drain('a')[0].ack()
  assert.throws(() => mux2.push(new Uint8Array(0)), { code: 'QUEUE_FRAME_LIMIT' }) // delivers a#2, stashes a#3
  assert.equal(mux2.drain('a')[0].ack().afterSequence, 2)
  assert.equal(mux2.push(new Uint8Array(0)), 3) // delivers a#3, b#1, c#1!
  assert.equal(mux2.drain('a')[0].ack().afterSequence, 3)
  assert.equal(mux2.drain('b')[0].ack().afterSequence, 1)
  assert.equal(mux2.drain('c')[0].ack().afterSequence, 1)
  assert.equal(mux2.push(encode(line(1, 'd'))), 1)
  assert.equal(mux2.drain('d')[0].ack().afterSequence, 1)
  assert.equal(mux2.stats().bufferedBytes, 0)

  // 3. Idle abort immediately releases buffered bytes and detaches listener without needing another push()
  const acIdle = new AbortController()
  const idleReason = new Error('mux aborted while idle')
  const muxIdle = createStreamMultiplexer({ parse: String, signal: acIdle.signal })
  assert.equal(getEventListeners(acIdle.signal, 'abort').length, 1)
  assert.equal(muxIdle.push(encode(line(1, 'a')).subarray(0, 15)), 0)
  assert.equal(muxIdle.stats().bufferedBytes, 15)
  acIdle.abort(idleReason)
  assert.equal(muxIdle.stats().bufferedBytes, 0)
  assert.equal(muxIdle.stats().queuedBytes, 0)
  assert.equal(getEventListeners(acIdle.signal, 'abort').length, 0)
  assert.throws(() => muxIdle.push(encode(line(1, 'a'))), e => e === idleReason)

  // 4A. In-callback (onFrame) abort after ack with trailing partial bytes throws signal.reason and leaves 0 buffered bytes
  const acCb = new AbortController()
  const cbReason = new Error('mux aborted inside onFrame')
  const muxCb = createStreamMultiplexer({ parse: String, signal: acCb.signal })
  const partial16 = encode(line(2, 'a')).subarray(0, 16)
  assert.throws(
    () => muxCb.push(Buffer.concat([encode(line(1, 'a')), partial16]), d => {
      d.ack()
      acCb.abort(cbReason)
    }),
    e => e === cbReason,
  )
  assert.equal(muxCb.cursor('a').afterSequence, 1)
  assert.equal(muxCb.stats().bufferedBytes, 0)
  assert.equal(muxCb.stats().queuedBytes, 0)
  assert.equal(getEventListeners(acCb.signal, 'abort').length, 0)

  // 4B. In-callback (onFrame) abort WITHOUT ack with trailing partial bytes releases queued & buffered bytes and invalidates delivery.ack()
  const acUnacked = new AbortController()
  const unackedReason = new Error('mux aborted before ack')
  const muxUnacked = createStreamMultiplexer({ parse: String, signal: acUnacked.signal })
  let staleDelivery
  assert.throws(
    () => muxUnacked.push(Buffer.concat([encode(line(1, 'a')), partial16]), d => {
      staleDelivery = d
      acUnacked.abort(unackedReason)
    }),
    e => e === unackedReason,
  )
  assert.equal(muxUnacked.cursor('a').afterSequence, 0)
  assert.equal(muxUnacked.stats().bufferedBytes, 0)
  assert.equal(muxUnacked.stats().queuedBytes, 0)
  assert.throws(() => staleDelivery.ack(), e => e === unackedReason)

  // 5. close(), finish(), and throwing constructors detach/never leak mux-level AbortSignal listeners (0 leaks)
  for (const op of ['close', 'finish']) {
    const acClean = new AbortController()
    const muxClean = createStreamMultiplexer({ parse: String, signal: acClean.signal })
    assert.equal(getEventListeners(acClean.signal, 'abort').length, 1)
    muxClean[op]()
    assert.equal(getEventListeners(acClean.signal, 'abort').length, 0)
  }
  {
    const acCtor = new AbortController()
    for (let i = 0; i < 3; i++) {
      assert.throws(
        () => createStreamMultiplexer({ parse: String, signal: acCtor.signal, cursors: [cursor, cursor] }),
        { code: 'INVALID_OPTIONS' },
      )
    }
    assert.throws(
      () => createStreamMultiplexer({
        parse: String,
        signal: acCtor.signal,
        cursors: (function* () { yield cursor; throw new Error('iterable failed') })(),
      }),
      /iterable failed/,
    )
    assert.equal(getEventListeners(acCtor.signal, 'abort').length, 0)

    const acMid = new AbortController()
    const midReason = new Error('aborted during initialCursors')
    assert.throws(
      () => createStreamMultiplexer({
        parse: String,
        signal: acMid.signal,
        cursors: (function* () { yield cursor; acMid.abort(midReason) })(),
      }),
      e => e === midReason,
    )
    assert.equal(getEventListeners(acMid.signal, 'abort').length, 0)
  }

  // 6. Mux-level abort inside parse() is NEVER swallowed by onStreamError and releases buffered bytes
  const ac = new AbortController()
  const abortReason = new Error('mux abort during parse')
  const streamErrors = []
  const muxAbort = createStreamMultiplexer({
    signal: ac.signal,
    onStreamError: (s, err) => streamErrors.push([s, err]),
    parse(v) {
      ac.abort(abortReason)
      throw abortReason
    },
  })
  assert.throws(
    () => muxAbort.push(encodeBatch([line(1, 'a'), line(2, 'a')])),
    e => e === abortReason,
  )
  assert.equal(streamErrors.length, 0)
  assert.equal(muxAbort.stats().bufferedBytes, 0)
  assert.equal(getEventListeners(ac.signal, 'abort').length, 0)
})

test('wait mode exact maxQueuedBytes boundary waits and delivers while maxQueuedBytes + 1 fails immediately', timed, async () => {
  const exact = { stream: 'a', sequence: 2, cursor: 20, data: 'e'.repeat(40) }
  const exactBytes = encode(exact).byteLength - 1
  const over = { stream: 'a', sequence: 2, cursor: 20, data: 'e'.repeat(41) }

  // Exact match (lineBytes === maxQueuedBytes) waits for frame 1 ack and succeeds!
  const streamOk = readFrames(chunks(encodeBatch([line(1), exact])), {
    ...options,
    backpressure: 'wait',
    maxQueuedFrames: 4,
    maxQueuedBytes: exactBytes,
  })
  const f1 = (await streamOk.next()).value
  const f2Promise = streamOk.next()
  await delay(5)
  f1.ack()
  const f2 = (await f2Promise).value
  assert.equal(f2.frame.sequence, 2)
  assert.equal(f2.frame.data, exact.data)
  f2.ack()
  assert.equal((await streamOk.next()).done, true)
  assert.equal(streamOk.stats().backpressureWaits, 1)

  // +1 byte (lineBytes === maxQueuedBytes + 1) fails IMMEDIATELY without waiting!
  const streamOver = readFrames(chunks(encodeBatch([line(1), over])), {
    ...options,
    backpressure: 'wait',
    maxQueuedFrames: 4,
    maxQueuedBytes: exactBytes,
  })
  await streamOver.next()
  await assert.rejects(streamOver.next(), { code: 'QUEUE_BYTE_LIMIT' })
  assert.equal(streamOver.stats().backpressureWaits, 0)
})

test('answers integration contract: NDJSON stream delivers ordered UTF-8 markdown deltas and GenUI surface events with 0 duplicates across reconnect', async () => {
  const events = [
    { stream: 'ans-1', sequence: 1, cursor: 10, data: { kind: 'md.delta', delta: '# 回答\n\nこんにちは ' } },
    { stream: 'ans-1', sequence: 2, cursor: 20, data: { kind: 'md.delta', delta: '**世界** 🌍\n' } },
    { stream: 'ans-1', sequence: 3, cursor: 30, data: { kind: 'surface.create', surfaceId: 'card-1', revision: 1 } },
    { stream: 'ans-1', sequence: 4, cursor: 40, data: { kind: 'surface.patch', surfaceId: 'card-1', revision: 2, ops: [{ op: 'set', path: '/title', value: 'Done ✅' }] } },
  ]
  const transport = createMemoryTransport({
    frames: events,
    split: 'mid-utf8',
    chunkBytes: 13,
    replayOverlap: 1,
    faults: [{ stream: 'ans-1', sequence: 3, type: 'disconnect', bytes: 19 }],
  })
  const mdDeltas = []
  const surfaceEvents = []
  const stream = readResumableFrames(transport.connect, {
    cursor: { stream: 'ans-1', afterSequence: 0 },
    parse: value => {
      if (!value || typeof value !== 'object') throw new Error('Expected object event')
      return value
    },
    maxBytes: 64 * 1024,
    maxQueuedFrames: 2,
    maxQueuedBytes: 16 * 1024,
    backpressure: 'wait',
    maxReconnects: 3,
  })
  for await (const { frame, ack } of stream) {
    if (frame.data.kind === 'md.delta') mdDeltas.push(frame.data.delta)
    else surfaceEvents.push(frame.data)
    ack()
  }
  assert.equal(mdDeltas.join(''), '# 回答\n\nこんにちは **世界** 🌍\n')
  assert.deepEqual(surfaceEvents.map(e => e.revision), [1, 2])
  assert.equal(stream.stats().reconnects, 1)
  assert.equal(stream.stats().duplicatesSuppressed, 1)
  assert.equal(stream.stats().bufferedBytes, 0)
})
