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
