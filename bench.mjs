import assert from 'node:assert/strict'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import * as current from './dist/index.js'

const message = sequence => `Message ${sequence}: 雨 🌍`

async function run10kReconnects(mod, useBatch = false) {
  let seed = 0x51eed
  function random(limit) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % limit
  }
  const count = 10_000
  const disconnect = Error('synthetic disconnect')
  const frameObj = sequence => ({ stream: 'bench', sequence, cursor: sequence * 3, data: message(sequence) })
  const record = sequence => mod.encode(frameObj(sequence))

  async function* connection(after) {
    // Replay the last ack too. Bound fixture memory independently of log length.
    const end = Math.min(count, after + 300 + random(500))
    let bytes
    if (useBatch && typeof mod.encodeBatch === 'function') {
      const batch = []
      for (let i = Math.max(1, after); i <= end; i++) batch.push(frameObj(i))
      const mainBytes = mod.encodeBatch(batch)
      if (end !== count) {
        const partial = record(end + 1).subarray(0, 1 + random(40))
        bytes = Buffer.concat([mainBytes, partial])
      } else {
        bytes = mainBytes
      }
    } else {
      const records = []
      for (let i = Math.max(1, after); i <= end; i++) records.push(record(i))
      if (end !== count) records.push(record(end + 1).subarray(0, 1 + random(40)))
      bytes = Buffer.concat(records)
    }
    for (let offset = 0; offset < bytes.length;) {
      const next = offset + 1 + random(250)
      yield bytes.subarray(offset, next)
      offset = next
    }
    if (end !== count) throw disconnect
  }

  let cursor = { stream: 'bench', afterSequence: 0 }
  let delivered = 0, failedAt, heapPeak = 0
  const recoveries = []
  const start = performance.now()
  while (cursor.afterSequence < count) {
    try {
      for await (const { frame, ack } of mod.readFrames(connection(cursor.afterSequence), { cursor, parse: String })) {
        assert.equal(frame.sequence, ++delivered)
        assert.equal(frame.data, message(delivered))
        cursor = ack()
        assert.equal(cursor.cursor, delivered * 3)
        if (failedAt !== undefined) {
          recoveries.push(performance.now() - failedAt)
          failedAt = undefined
        }
        if (delivered % 100 === 0) heapPeak = Math.max(heapPeak, process.memoryUsage().heapUsed)
      }
      assert.equal(delivered, count)
    } catch (error) {
      if (error !== disconnect) throw error
      failedAt = performance.now()
    }
  }
  assert.equal(delivered, count)
  return {
    delivered,
    reconnects: recoveries.length,
    elapsedMs: performance.now() - start,
    meanRecoveryMs: recoveries.reduce((a, b) => a + b, 0) / recoveries.length,
    maxRecoveryMs: Math.max(...recoveries),
    peakRssMiB: process.resourceUsage().maxRSS / 1024,
    sampledPeakHeapMiB: heapPeak / 2 ** 20,
  }
}

export async function benchmark() {
  return run10kReconnects(current, false)
}

function buildChunks(wire, mode) {
  const chunks = []
  if (mode === '16kb') {
    for (let off = 0; off < wire.length; off += 16384) {
      chunks.push(wire.subarray(off, Math.min(wire.length, off + 16384)))
    }
    return chunks
  }
  let seed = 0x51eed
  for (let off = 0; off < wire.length;) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    const next = Math.min(wire.length, off + 1 + (seed % 250))
    chunks.push(wire.subarray(off, next))
    off = next
  }
  return chunks
}

function measureSync(fn, warmup = true) {
  if (warmup) fn()
  const t0 = performance.now()
  const value = fn()
  const ms = performance.now() - t0
  return { ms, value }
}

function run200kSuite(mod, isAfter) {
  const count = 200_000
  const frames = new Array(count)
  for (let i = 0; i < count; i++) {
    frames[i] = { stream: 'high', sequence: i + 1, cursor: (i + 1) * 3, data: message(i + 1) }
  }

  const encSingle = measureSync(() => {
    const out = new Array(count)
    for (let i = 0; i < count; i++) out[i] = mod.encode(frames[i])
    return Buffer.concat(out)
  })

  const encBatch = isAfter && typeof mod.encodeBatch === 'function'
    ? measureSync(() => mod.encodeBatch(frames))
    : null

  const wire = encBatch ? encBatch.value : encSingle.value
  const randomChunks = buildChunks(wire, 'random')
  const netChunks = buildChunks(wire, '16kb')

  const decRandom = measureSync(() => {
    const d = new mod.ChatNdjsonDecoder()
    let lines = 0
    if (isAfter && typeof d.pushEach === 'function') {
      const onLine = () => { lines++ }
      for (let i = 0; i < randomChunks.length; i++) d.pushEach(randomChunks[i], onLine)
      d.finishEach(onLine)
    } else {
      for (let i = 0; i < randomChunks.length; i++) for (const _ of d.push(randomChunks[i])) lines++
      for (const _ of d.finish()) lines++
    }
    assert.equal(lines, count)
    return lines
  })

  const dec16k = measureSync(() => {
    const d = new mod.ChatNdjsonDecoder()
    let lines = 0
    if (isAfter && typeof d.pushEach === 'function') {
      const onLine = () => { lines++ }
      for (let i = 0; i < netChunks.length; i++) d.pushEach(netChunks[i], onLine)
      d.finishEach(onLine)
    } else {
      for (let i = 0; i < netChunks.length; i++) for (const _ of d.push(netChunks[i])) lines++
      for (const _ of d.finish()) lines++
    }
    assert.equal(lines, count)
    return lines
  })

  const readerRandom = measureSync(() => {
    const r = mod.reader({ stream: 'high', afterSequence: 0 }, String)
    let delivered = 0
    const accept = () => { delivered++ }
    for (let i = 0; i < randomChunks.length; i++) r.push(randomChunks[i], accept)
    r.finish(accept)
    assert.equal(delivered, count)
    assert.equal(r.cursor().afterSequence, count)
    return delivered
  })

  const reader16k = measureSync(() => {
    const r = mod.reader({ stream: 'high', afterSequence: 0 }, String)
    let delivered = 0
    const accept = () => { delivered++ }
    for (let i = 0; i < netChunks.length; i++) r.push(netChunks[i], accept)
    r.finish(accept)
    assert.equal(delivered, count)
    assert.equal(r.cursor().afterSequence, count)
    return delivered
  })

  const fps = ms => Math.round(count / (ms / 1000))
  return {
    count,
    wireMiB: +(wire.byteLength / 2 ** 20).toFixed(2),
    encodeMs: +encSingle.ms.toFixed(2),
    encodeFps: fps(encSingle.ms),
    encodeBatchMs: encBatch ? +encBatch.ms.toFixed(2) : null,
    encodeBatchFps: encBatch ? fps(encBatch.ms) : null,
    decodeRandomMs: +decRandom.ms.toFixed(2),
    decodeRandomFps: fps(decRandom.ms),
    decode16kMs: +dec16k.ms.toFixed(2),
    decode16kFps: fps(dec16k.ms),
    readerRandomMs: +readerRandom.ms.toFixed(2),
    readerRandomFps: fps(readerRandom.ms),
    reader16kMs: +reader16k.ms.toFixed(2),
    reader16kFps: fps(reader16k.ms),
  }
}

function runMultiplex100x1000(mod) {
  const streams = 100
  const perStream = 1_000
  const total = streams * perStream
  const frames = new Array(total)
  let idx = 0
  for (let seq = 1; seq <= perStream; seq++) {
    for (let s = 0; s < streams; s++) {
      frames[idx++] = { stream: `s-${s}`, sequence: seq, cursor: seq * 2, data: `m-${s}-${seq}` }
    }
  }
  const wire = mod.encodeBatch(frames)
  const chunks = buildChunks(wire, '16kb')

  const res = measureSync(() => {
    const mux = mod.createStreamMultiplexer({ parse: String, maxStreams: streams, maxQueuedFramesPerStream: 8 })
    let delivered = 0
    const onFrame = d => {
      delivered++
      d.ack()
    }
    for (let i = 0; i < chunks.length; i++) mux.push(chunks[i], onFrame)
    mux.finish(onFrame)
    assert.equal(delivered, total)
    assert.equal(mux.stats().activeStreams, streams)
    return mux.stats()
  })

  return {
    streams,
    perStream,
    totalFrames: total,
    elapsedMs: +res.ms.toFixed(2),
    framesPerSec: Math.round(total / (res.ms / 1000)),
    bytesDecodedMiB: +(res.value.bytesDecoded / 2 ** 20).toFixed(2),
    peakQueuedFrames: res.value.peakQueuedFrames,
  }
}

function findBaselinePath() {
  const argIdx = process.argv.indexOf('--baseline')
  if (argIdx >= 0 && process.argv[argIdx + 1]) return resolve(process.argv[argIdx + 1])
  if (process.env.BENCH_BASELINE) return resolve(process.env.BENCH_BASELINE)
  const sibling = resolve(import.meta.dirname, '../../open-resumable-chat-stream/dist/index.js')
  if (existsSync(sibling)) return sibling
  return null
}

async function median10k(mod, useBatch) {
  const runs = []
  for (let i = 0; i < 3; i++) runs.push(await run10kReconnects(mod, useBatch))
  runs.sort((a, b) => a.elapsedMs - b.elapsedMs)
  return runs[1]
}

async function runAll() {
  const baselinePath = findBaselinePath()
  const baseline = baselinePath ? await import(pathToFileURL(baselinePath).href) : null

  // Warmup 10k reconnect benchmark before measuring
  await run10kReconnects(current, false)
  if (baseline) await run10kReconnects(baseline, false)

  const after10k = await median10k(current, false)
  const after10kBatch = await median10k(current, true)
  const before10k = baseline ? await median10k(baseline, false) : null

  const after200k = run200kSuite(current, true)
  const before200k = baseline ? run200kSuite(baseline, false) : null

  const mux100k = runMultiplex100x1000(current)

  const report = {
    baselineLoaded: baselinePath ?? 'none (pass --baseline <path> to compare)',
    scenario1_10k_reconnects: before10k
      ? {
          before: { elapsedMs: +before10k.elapsedMs.toFixed(2), meanRecoveryMs: +before10k.meanRecoveryMs.toFixed(2), sampledPeakHeapMiB: +before10k.sampledPeakHeapMiB.toFixed(2) },
          after: { elapsedMs: +after10k.elapsedMs.toFixed(2), meanRecoveryMs: +after10k.meanRecoveryMs.toFixed(2), sampledPeakHeapMiB: +after10k.sampledPeakHeapMiB.toFixed(2) },
          afterWithBatch: { elapsedMs: +after10kBatch.elapsedMs.toFixed(2), meanRecoveryMs: +after10kBatch.meanRecoveryMs.toFixed(2), sampledPeakHeapMiB: +after10kBatch.sampledPeakHeapMiB.toFixed(2) },
          speedupSameApi: +(before10k.elapsedMs / after10k.elapsedMs).toFixed(2) + 'x',
          speedupWithBatch: +(before10k.elapsedMs / after10kBatch.elapsedMs).toFixed(2) + 'x',
        }
      : {
          after: after10k,
          afterWithBatch: after10kBatch,
        },
    scenario2_200k_throughput: before200k
      ? {
          before: before200k,
          after: after200k,
          speedups: {
            encode: +(before200k.encodeMs / after200k.encodeMs).toFixed(2) + 'x',
            encodeBatchVsEncode: +(before200k.encodeMs / after200k.encodeBatchMs).toFixed(2) + 'x',
            decodeRandomSplit: +(before200k.decodeRandomMs / after200k.decodeRandomMs).toFixed(2) + 'x',
            decode16kChunks: +(before200k.decode16kMs / after200k.decode16kMs).toFixed(2) + 'x',
            readerRandomSplit: +(before200k.readerRandomMs / after200k.readerRandomMs).toFixed(2) + 'x',
            reader16kChunks: +(before200k.reader16kMs / after200k.reader16kMs).toFixed(2) + 'x',
          },
        }
      : { after: after200k },
    scenario3_100_streams_100k_mux: mux100k,
  }
  console.log(JSON.stringify(report, null, 2))
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await runAll()
}
