import assert from 'node:assert/strict'
import { pathToFileURL } from 'node:url'
import { encode, readFrames } from './dist/index.js'

const message = sequence => `Message ${sequence}: 雨 🌍`
const record = sequence => encode({ stream: 'bench', sequence, cursor: sequence * 3, data: message(sequence) })

export async function benchmark() {
  let seed = 0x51eed
  function random(limit) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % limit
  }
  const count = 10_000
  const disconnect = Error('synthetic disconnect')
  async function* connection(after) {
    // Replay the last ack too. Bound fixture memory independently of log length.
    const end = Math.min(count, after + 300 + random(500))
    const records = []
    for (let i = Math.max(1, after); i <= end; i++) records.push(record(i))
    if (end !== count) records.push(record(end + 1).subarray(0, 1 + random(40)))
    const bytes = Buffer.concat(records)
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
      for await (const { frame, ack } of readFrames(connection(cursor.afterSequence), { cursor, parse: String })) {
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
    delivered, reconnects: recoveries.length, elapsedMs: performance.now() - start,
    meanRecoveryMs: recoveries.reduce((a, b) => a + b, 0) / recoveries.length,
    maxRecoveryMs: Math.max(...recoveries), peakRssMiB: process.resourceUsage().maxRSS / 1024,
    sampledPeakHeapMiB: heapPeak / 2 ** 20,
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) console.log(await benchmark())
