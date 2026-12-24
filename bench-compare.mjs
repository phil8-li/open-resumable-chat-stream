import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { createHash } from "node:crypto"
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath, pathToFileURL } from "node:url"

const SCRIPT_PATH = fileURLToPath(import.meta.url)
const DEFAULT_SEED = 0x51eed
const DEFAULT_RUNS = 11
const DEFAULT_WARMUP = 2
const MIB = 1024 * 1024

export const BENCH_GROUPS = Object.freeze([
  "reconnects",
  "encode",
  "decode",
  "replay",
  "mux",
  "resumable",
])

function createRng(seedInput) {
  let state = (Number(seedInput) >>> 0) || 1
  return {
    next() {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return state
    },
    int(limit) {
      return Math.floor((this.next() / 0x100000000) * limit)
    },
  }
}

function parseStrictInt(raw, flagName, minValue) {
  if (raw === undefined || raw.startsWith("--")) {
    throw new Error(`Missing value for ${flagName}`)
  }
  if (!/^\d+$/.test(raw)) {
    throw new Error(`Invalid integer for ${flagName}: ${raw}`)
  }
  const value = Number.parseInt(raw, 10)
  if (!Number.isSafeInteger(value) || value < minValue) {
    throw new Error(`Invalid ${flagName}: ${raw} (expected integer >= ${minValue})`)
  }
  return value
}

function parseStrictSeed(raw) {
  if (raw === undefined || raw.startsWith("--")) {
    throw new Error("Missing value for --seed")
  }
  let parsed
  if (/^0[xX][0-9a-fA-F]+$/.test(raw)) {
    parsed = Number.parseInt(raw.slice(2), 16)
  } else if (/^\d+$/.test(raw)) {
    parsed = Number.parseInt(raw, 10)
  } else {
    throw new Error(`Invalid --seed value: ${raw} (expected non-negative decimal or 0x hex)`)
  }
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new Error(`Invalid --seed value: ${raw}`)
  }
  return parsed >>> 0
}

function sha256Hex(bytes) {
  return createHash("sha256").update(bytes).digest("hex")
}

function getMaxRssMiB() {
  // Node reports kilobytes on every platform, macOS included.
  return process.resourceUsage().maxRSS / 1024
}

function maybeGc() {
  if (typeof globalThis.gc === "function") {
    globalThis.gc()
    globalThis.gc()
  }
}

function createMemorySampler() {
  const start = process.memoryUsage()
  const beforeHeap = start.heapUsed / MIB
  const beforeAb = start.arrayBuffers / MIB
  return {
    beforeHeap,
    beforeAb,
    peakHeap: beforeHeap,
    peakAb: beforeAb,
    sample() {
      const m = process.memoryUsage()
      const h = m.heapUsed / MIB
      const ab = m.arrayBuffers / MIB
      if (h > this.peakHeap) this.peakHeap = h
      if (ab > this.peakAb) this.peakAb = ab
    },
    finish(frames, elapsedMs, extra = {}) {
      this.sample()
      const end = process.memoryUsage()
      return {
        frames,
        elapsedMs,
        peakHeapMiB: this.peakHeap,
        deltaHeapMiB: Math.max(0, this.peakHeap - this.beforeHeap),
        peakArrayBuffersMiB: this.peakAb,
        deltaArrayBuffersMiB: Math.max(0, this.peakAb - this.beforeAb),
        rssMiB: end.rss / MIB,
        maxRssMiB: getMaxRssMiB(),
        ...extra,
      }
    },
  }
}

function encodeBatchCompat(mod, frames) {
  if (typeof mod.encodeBatch === "function") {
    return mod.encodeBatch(frames)
  }
  const parts = []
  for (const frame of frames) parts.push(mod.encode(frame))
  return Buffer.concat(parts)
}

// Neutral NDJSON fixture encoders (independent of baseline/candidate `encode` implementations).
function encodeNeutralFrameLine(frame) {
  return frame.cursor === undefined
    ? `{"stream":${JSON.stringify(frame.stream)},"sequence":${frame.sequence},"data":${JSON.stringify(frame.data)}}`
    : `{"stream":${JSON.stringify(frame.stream)},"sequence":${frame.sequence},"cursor":${frame.cursor},"data":${JSON.stringify(frame.data)}}`
}

function encodeNeutralFrame(frame) {
  return Buffer.from(`${encodeNeutralFrameLine(frame)}\n`, "utf8")
}

function encodeNeutralNdjson(frames) {
  const chunkSize = 8192
  const parts = []
  for (let start = 0; start < frames.length; start += chunkSize) {
    const end = Math.min(frames.length, start + chunkSize)
    const lines = new Array(end - start)
    for (let i = start; i < end; i++) {
      lines[i - start] = encodeNeutralFrameLine(frames[i])
    }
    parts.push(Buffer.from(`${lines.join("\n")}\n`, "utf8"))
  }
  return parts.length === 1 ? parts[0] : Buffer.concat(parts)
}

function resolveTarget(inputPath) {
  const abs = resolve(inputPath)
  if (!existsSync(abs)) {
    throw new Error(`Target path does not exist: ${abs}`)
  }
  const st = statSync(abs)
  if (st.isDirectory()) {
    const entry = join(abs, "dist", "index.js")
    if (!existsSync(entry)) {
      throw new Error(`Missing built entry ${entry} (run npm run build first)`)
    }
    return { repoDir: abs, entryFile: entry }
  }
  const repoDir = resolve(dirname(abs), "..")
  return { repoDir, entryFile: abs }
}

function sumDirectoryBytes(dirPath) {
  let totalBytes = 0
  let fileCount = 0
  const files = {}
  function walk(current, prefix) {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const full = join(current, entry.name)
      const rel = prefix ? `${prefix}/${entry.name}` : entry.name
      if (entry.isDirectory()) {
        walk(full, rel)
      } else if (entry.isFile()) {
        const size = statSync(full).size
        totalBytes += size
        fileCount++
        files[rel] = size
      }
    }
  }
  walk(dirPath, "")
  return { totalBytes, fileCount, files }
}

function measureArtifactSizes(repoDir) {
  const distDir = join(repoDir, "dist")
  const distInfo = existsSync(distDir)
    ? sumDirectoryBytes(distDir)
    : { totalBytes: 0, fileCount: 0, files: {} }

  let packedTgzBytes = null
  let packedFilename = null
  const packTmp = mkdtempSync(join(tmpdir(), "orcs-pack-size-"))
  try {
    // `--ignore-scripts` packs existing built artifacts without mutating the target directory.
    execFileSync("npm", ["pack", "--ignore-scripts", "--silent", "--pack-destination", packTmp], {
      cwd: repoDir,
      stdio: ["ignore", "pipe", "pipe"],
    })
    const packed = readdirSync(packTmp).filter((f) => f.endsWith(".tgz"))
    if (packed.length > 0) {
      packedFilename = packed[0]
      packedTgzBytes = statSync(join(packTmp, packedFilename)).size
    }
  } finally {
    rmSync(packTmp, { recursive: true, force: true })
  }

  return {
    distTotalBytes: distInfo.totalBytes,
    distFileCount: distInfo.fileCount,
    packedTgzBytes,
    packedFilename,
  }
}

// ============================================================================
// Isolated Benchmark Groups (`--worker --mode bench --group <name>`)
// ============================================================================

const benchMessage = (seq) => `Message ${seq}: 雨 🌍`

function buildChunks(wire, mode, seed) {
  const chunks = []
  if (mode === "16kb") {
    for (let off = 0; off < wire.byteLength; off += 16384) {
      chunks.push(wire.subarray(off, Math.min(wire.byteLength, off + 16384)))
    }
    return chunks
  }
  const rng = createRng(seed)
  for (let off = 0; off < wire.byteLength; ) {
    const next = Math.min(wire.byteLength, off + 1 + rng.int(250))
    chunks.push(wire.subarray(off, next))
    off = next
  }
  return chunks
}

async function run10kReconnectsOnce(mod, seed, useBatch, count, measure) {
  const sampler = measure ? createMemorySampler() : null
  const rng = createRng(seed)
  const disconnect = new Error("synthetic disconnect")
  const frameObj = (sequence) => ({
    stream: "bench",
    sequence,
    cursor: sequence * 3,
    data: benchMessage(sequence),
  })
  const record = (sequence) => mod.encode(frameObj(sequence))

  async function* connection(after) {
    const end = Math.min(count, after + 300 + rng.int(500))
    let bytes
    if (useBatch) {
      const batch = []
      for (let i = Math.max(1, after); i <= end; i++) batch.push(frameObj(i))
      const mainBytes = encodeBatchCompat(mod, batch)
      if (end !== count) {
        const partial = record(end + 1).subarray(0, 1 + rng.int(40))
        bytes = Buffer.concat([mainBytes, partial])
      } else {
        bytes = mainBytes
      }
    } else {
      const records = []
      for (let i = Math.max(1, after); i <= end; i++) records.push(record(i))
      if (end !== count) records.push(record(end + 1).subarray(0, 1 + rng.int(40)))
      bytes = Buffer.concat(records)
    }
    for (let offset = 0; offset < bytes.byteLength; ) {
      const next = Math.min(bytes.byteLength, offset + 1 + rng.int(250))
      yield bytes.subarray(offset, next)
      offset = next
    }
    if (end !== count) throw disconnect
  }

  let cursor = { stream: "bench", afterSequence: 0 }
  let delivered = 0
  let failedAt
  let recoveryCount = 0
  let recoverySum = 0
  const t0 = performance.now()

  while (cursor.afterSequence < count) {
    try {
      for await (const { frame, ack } of mod.readFrames(connection(cursor.afterSequence), {
        cursor,
        parse: String,
      })) {
        if (frame.sequence !== ++delivered) {
          throw new Error(`reconnects sequence mismatch: got ${frame.sequence}, expected ${delivered}`)
        }
        cursor = ack()
        if (failedAt !== undefined) {
          recoverySum += performance.now() - failedAt
          recoveryCount++
          failedAt = undefined
        }
        if (sampler && (delivered & 255) === 0) sampler.sample()
      }
    } catch (err) {
      if (err !== disconnect) throw err
      failedAt = performance.now()
    }
  }
  const elapsedMs = performance.now() - t0
  if (delivered !== count) {
    throw new Error(`reconnects delivered ${delivered}, expected ${count}`)
  }
  if (!sampler) return null
  return sampler.finish(count, elapsedMs, {
    reconnects: recoveryCount,
    meanRecoveryMs: recoverySum / Math.max(1, recoveryCount),
  })
}

async function benchGroupReconnects(mod, seed) {
  // Scale-matched untimed warmup of both same-API and batch paths.
  await run10kReconnectsOnce(mod, seed, false, 10_000, false)
  maybeGc()
  const reconnects_10k_same_api = await run10kReconnectsOnce(mod, seed, false, 10_000, true)

  await run10kReconnectsOnce(mod, seed, true, 10_000, false)
  maybeGc()
  const reconnects_10k_batch = await run10kReconnectsOnce(mod, seed, true, 10_000, true)

  return { reconnects_10k_same_api, reconnects_10k_batch }
}

function benchGroupEncode(mod) {
  const count = 200_000
  const warmCount = 50_000
  const frames = new Array(count)
  for (let i = 0; i < count; i++) {
    frames[i] = { stream: "high", sequence: i + 1, cursor: (i + 1) * 3, data: benchMessage(i + 1) }
  }
  const warmFrames = frames.slice(0, warmCount)

  // Run encodeBatch BEFORE encode_200k so encodeBatch RSS is unaffected by 200k individual Uint8Array allocs.
  let warmWire = encodeBatchCompat(mod, warmFrames)
  if (warmWire.byteLength === 0) throw new Error("encodeBatch warmup failed")
  warmWire = null
  maybeGc()

  const batchSampler = createMemorySampler()
  let t0 = performance.now()
  let batchWire = encodeBatchCompat(mod, frames)
  const batchMs = performance.now() - t0
  if (batchWire.byteLength === 0) throw new Error("encodeBatch produced empty output")
  const encodeBatch_200k = batchSampler.finish(count, batchMs)
  batchWire = null

  // Scale-matched warmup for single-frame encode()
  {
    const wOut = new Array(warmCount)
    for (let i = 0; i < warmCount; i++) wOut[i] = mod.encode(warmFrames[i])
    if (wOut[warmCount - 1].byteLength === 0) throw new Error("encode warmup failed")
  }
  maybeGc()

  const singleSampler = createMemorySampler()
  t0 = performance.now()
  let outSingle = new Array(count)
  for (let i = 0; i < count; i++) {
    outSingle[i] = mod.encode(frames[i])
    if ((i & 16383) === 0) singleSampler.sample()
  }
  let wireSingle = Buffer.concat(outSingle)
  const encodeMs = performance.now() - t0
  if (wireSingle.byteLength === 0) throw new Error("encode produced empty output")
  const encode_200k = singleSampler.finish(count, encodeMs)
  outSingle = null
  wireSingle = null

  return { encode_200k, encodeBatch_200k }
}

function runDecoderPass(mod, chunks, expectedCount, sampler) {
  const d = new mod.ChatNdjsonDecoder()
  let lines = 0
  if (typeof d.pushEach === "function") {
    const onLine = () => {
      lines++
    }
    const sampleMask = chunks.length > 4096 ? 16383 : 127
    for (let i = 0; i < chunks.length; i++) {
      d.pushEach(chunks[i], onLine)
      if (sampler && (i & sampleMask) === 0) sampler.sample()
    }
    d.finishEach(onLine)
  } else {
    const sampleMask = chunks.length > 4096 ? 16383 : 127
    for (let i = 0; i < chunks.length; i++) {
      for (const _ of d.push(chunks[i])) lines++
      if (sampler && (i & sampleMask) === 0) sampler.sample()
    }
    for (const _ of d.finish()) lines++
  }
  if (lines !== expectedCount) {
    throw new Error(`decoder emitted ${lines} lines, expected ${expectedCount}`)
  }
}

function runReaderPass(mod, chunks, expectedCount, sampler) {
  const r = mod.reader({ stream: "high", afterSequence: 0 }, String)
  let delivered = 0
  const accept = () => {
    delivered++
  }
  const sampleMask = chunks.length > 4096 ? 16383 : 127
  for (let i = 0; i < chunks.length; i++) {
    r.push(chunks[i], accept)
    if (sampler && (i & sampleMask) === 0) sampler.sample()
  }
  r.finish(accept)
  if (delivered !== expectedCount || r.cursor().afterSequence !== expectedCount) {
    throw new Error(`reader delivered ${delivered}/${r.cursor().afterSequence}, expected ${expectedCount}`)
  }
}

function benchGroupDecode(mod, seed) {
  const count = 200_000
  const warmCount = 50_000
  let frames = new Array(count)
  for (let i = 0; i < count; i++) {
    frames[i] = { stream: "high", sequence: i + 1, cursor: (i + 1) * 3, data: benchMessage(i + 1) }
  }
  // Neutral fixture encoding — independent of baseline/candidate encoder.
  const wire = encodeNeutralNdjson(frames)
  const warmWire = encodeNeutralNdjson(frames.slice(0, warmCount))
  frames = null

  const netChunks = buildChunks(wire, "16kb", seed)
  const randomChunks = buildChunks(wire, "random", seed)
  const warmNetChunks = buildChunks(warmWire, "16kb", seed)
  const warmRandomChunks = buildChunks(warmWire, "random", seed)

  // Warm up BOTH 16 KiB and random chunks for decoder before measuring either.
  runDecoderPass(mod, warmNetChunks, warmCount, null)
  runDecoderPass(mod, warmRandomChunks, warmCount, null)

  maybeGc()
  let sampler = createMemorySampler()
  let t0 = performance.now()
  runDecoderPass(mod, netChunks, count, sampler)
  const decoder_16k_200k = sampler.finish(count, performance.now() - t0)

  maybeGc()
  sampler = createMemorySampler()
  t0 = performance.now()
  runDecoderPass(mod, randomChunks, count, sampler)
  const decoder_random_200k = sampler.finish(count, performance.now() - t0)

  // Warm up BOTH 16 KiB and random chunks for reader() before measuring either.
  runReaderPass(mod, warmNetChunks, warmCount, null)
  runReaderPass(mod, warmRandomChunks, warmCount, null)

  maybeGc()
  sampler = createMemorySampler()
  t0 = performance.now()
  runReaderPass(mod, netChunks, count, sampler)
  const reader_16k_200k = sampler.finish(count, performance.now() - t0)

  maybeGc()
  sampler = createMemorySampler()
  t0 = performance.now()
  runReaderPass(mod, randomChunks, count, sampler)
  const reader_random_200k = sampler.finish(count, performance.now() - t0)

  return {
    decoder_16k_200k,
    decoder_random_200k,
    reader_16k_200k,
    reader_random_200k,
  }
}

function benchGroupReplay(mod) {
  const count = 50_000
  const payloads = new Array(count)
  for (let i = 0; i < count; i++) payloads[i] = benchMessage(i + 1)

  // Scale-matched warmup hitting maxFrames + maxBytes eviction AND 1,000-frame replayAfter.
  {
    const warmBuf = mod.createReplayBuffer({
      stream: "replay-warm",
      maxFrames: 1024,
      maxBytes: 256 * 1024,
    })
    for (let i = 0; i < 10_000; i++) warmBuf.append(payloads[i], (i + 1) * 2)
    const warmBatch = Math.min(1000, warmBuf.size)
    for (let i = 0; i < 5; i++) {
      const r = warmBuf.replayAfter(10_000 - warmBatch)
      if (r.gap || r.frames.length !== warmBatch) throw new Error("replay warmup mismatch")
    }
  }

  // 3a. 50k append + eviction
  maybeGc()
  const appendSampler = createMemorySampler()
  const buf = mod.createReplayBuffer({
    stream: "replay-bench",
    maxFrames: 1024,
    maxBytes: 256 * 1024,
  })
  let t0 = performance.now()
  for (let i = 0; i < count; i++) {
    buf.append(payloads[i], (i + 1) * 2)
    if ((i & 4095) === 0) appendSampler.sample()
  }
  const appendMs = performance.now() - t0
  const bufStats = buf.stats()
  if (bufStats.latestSequence !== count || bufStats.totalEvicted <= 48_000) {
    throw new Error(`replay append stats unexpected: latest=${bufStats.latestSequence}, evicted=${bufStats.totalEvicted}`)
  }
  const replay_append_50k = appendSampler.finish(count, appendMs)

  // 3b. 50k replayed frames (50 × 1,000 retained frames)
  maybeGc()
  const readSampler = createMemorySampler()
  const replayBatchSize = Math.min(1000, buf.size)
  const iterations = Math.ceil(count / replayBatchSize)
  const startAfter = count - replayBatchSize
  let replayedTotal = 0
  t0 = performance.now()
  for (let i = 0; i < iterations; i++) {
    const res = buf.replayAfter(startAfter)
    if (res.gap) throw new Error("unexpected replay gap")
    replayedTotal += res.frames.length
    if ((i & 3) === 0) readSampler.sample()
  }
  const replayMs = performance.now() - t0
  const replay_read_50k = readSampler.finish(replayedTotal, replayMs)

  return { replay_append_50k, replay_read_50k }
}

function benchGroupMux(mod, seed) {
  const streams = 100
  const perStream = 1_000
  const warmPerStream = 200
  const total = streams * perStream
  const warmTotal = streams * warmPerStream

  const buildInterleaved = (rowsPerStream) => {
    const arr = new Array(streams * rowsPerStream)
    let idx = 0
    for (let seq = 1; seq <= rowsPerStream; seq++) {
      for (let s = 0; s < streams; s++) {
        arr[idx++] = { stream: `s-${s}`, sequence: seq, cursor: seq * 2, data: `m-${s}-${seq}` }
      }
    }
    return arr
  }

  // Neutral fixture encoding — independent of baseline/candidate encoder.
  const warmWire = encodeNeutralNdjson(buildInterleaved(warmPerStream))
  const warmChunks = buildChunks(warmWire, "16kb", seed)
  const wire = encodeNeutralNdjson(buildInterleaved(perStream))
  const chunks = buildChunks(wire, "16kb", seed)

  // Scale-matched 100-stream interleaved warmup.
  {
    const wm = mod.createStreamMultiplexer({
      parse: String,
      maxStreams: streams,
      maxQueuedFramesPerStream: 8,
    })
    let wd = 0
    const onWarm = (d) => {
      wd++
      d.ack()
    }
    for (let i = 0; i < warmChunks.length; i++) wm.push(warmChunks[i], onWarm)
    wm.finish(onWarm)
    if (wd !== warmTotal) throw new Error(`mux warmup delivered ${wd}, expected ${warmTotal}`)
  }

  maybeGc()
  const sampler = createMemorySampler()
  const t0 = performance.now()
  const mux = mod.createStreamMultiplexer({
    parse: String,
    maxStreams: streams,
    maxQueuedFramesPerStream: 8,
  })
  let delivered = 0
  const onFrame = (d) => {
    delivered++
    d.ack()
  }
  for (let i = 0; i < chunks.length; i++) {
    mux.push(chunks[i], onFrame)
    if ((i & 31) === 0) sampler.sample()
  }
  mux.finish(onFrame)
  const elapsedMs = performance.now() - t0
  if (delivered !== total || mux.stats().activeStreams !== streams) {
    throw new Error(`mux mismatch: delivered=${delivered}, active=${mux.stats().activeStreams}`)
  }

  return {
    multiplexer_100x1000: sampler.finish(total, elapsedMs),
  }
}

function buildResumableSegments(totalFrames, segmentSize, seed) {
  const numReconnects = Math.floor(totalFrames / segmentSize) - 1
  const rng = createRng(seed ^ 0xa5a5a5a5)
  const segments = []
  for (let seg = 0; seg <= numReconnects; seg++) {
    const startSeq = seg === 0 ? 1 : seg * segmentSize - 1 // 2 overlap frames on reconnect
    const endSeq = Math.min(totalFrames, (seg + 1) * segmentSize)
    const batch = []
    for (let seq = startSeq; seq <= endSeq; seq++) {
      batch.push({
        stream: "resumable-50k",
        sequence: seq,
        cursor: seq * 2,
        data: benchMessage(seq),
      })
    }
    const parts = [Buffer.from("\n"), encodeNeutralNdjson(batch)]
    const hasDisconnect = seg < numReconnects
    if (hasDisconnect) {
      const partial = encodeNeutralFrame({
        stream: "resumable-50k",
        sequence: endSeq + 1,
        cursor: (endSeq + 1) * 2,
        data: benchMessage(endSeq + 1),
      })
      parts.push(partial.subarray(0, 1 + rng.int(partial.byteLength - 1)))
    }
    const wire = Buffer.concat(parts)
    const chunks = []
    for (let off = 0; off < wire.byteLength; ) {
      const next = Math.min(wire.byteLength, off + 64 + rng.int(448))
      chunks.push(wire.subarray(off, next))
      off = next
    }
    segments.push({ chunks, hasDisconnect })
  }
  return { segments, numReconnects }
}

async function runResumablePass(mod, totalFrames, segments, numReconnects, sampler) {
  let attempt = 0
  let transportWaitMs = 0
  const disconnectErr = new Error("synthetic resumable disconnect")

  const stream = mod.readResumableFrames(
    async function* connect() {
      const tGen = performance.now()
      const seg = segments[attempt++]
      transportWaitMs += performance.now() - tGen
      for (let i = 0; i < seg.chunks.length; i++) {
        yield seg.chunks[i]
      }
      if (seg.hasDisconnect) throw disconnectErr
    },
    {
      cursor: { stream: "resumable-50k", afterSequence: 0 },
      parse: String,
      maxReconnects: numReconnects + 2,
      backoffMs: 0,
    },
  )

  let delivered = 0
  const t0 = performance.now()
  for await (const { frame, ack } of stream) {
    if (frame.sequence !== ++delivered) {
      throw new Error(`resumable sequence mismatch: got ${frame.sequence}, expected ${delivered}`)
    }
    ack()
    if (sampler && (delivered & 2047) === 0) sampler.sample()
  }
  const totalMs = performance.now() - t0
  const st = stream.stats()
  if (delivered !== totalFrames || st.reconnects !== numReconnects || st.bufferedBytes !== 0) {
    throw new Error(`resumable stats mismatch: delivered=${delivered}, reconnects=${st.reconnects}, buf=${st.bufferedBytes}`)
  }
  if (numReconnects > 0 && st.duplicatesSuppressed < numReconnects) {
    throw new Error(`resumable overlap dedup mismatch: suppressed=${st.duplicatesSuppressed}`)
  }
  if (!sampler) return null
  const protocolMs = Math.max(0.01, totalMs - transportWaitMs)
  return sampler.finish(totalFrames, protocolMs, {
    transportWaitMs,
    totalWallMs: totalMs,
  })
}

async function benchGroupResumable(mod, seed) {
  // Neutral pre-built segments for both warmup (10k / 9 reconnects) and timed (50k / 49 reconnects).
  const warm = buildResumableSegments(10_000, 1_000, seed)
  await runResumablePass(mod, 10_000, warm.segments, warm.numReconnects, null)

  const main = buildResumableSegments(50_000, 1_000, seed)
  maybeGc()
  const sampler = createMemorySampler()
  const resumable_50k_protocol = await runResumablePass(mod, 50_000, main.segments, main.numReconnects, sampler)
  return { resumable_50k_protocol }
}

async function runBenchWorker(targetEntry, seed, group) {
  const mod = await import(pathToFileURL(targetEntry).href)
  let metrics
  if (group === "reconnects") metrics = await benchGroupReconnects(mod, seed)
  else if (group === "encode") metrics = benchGroupEncode(mod)
  else if (group === "decode") metrics = benchGroupDecode(mod, seed)
  else if (group === "replay") metrics = benchGroupReplay(mod)
  else if (group === "mux") metrics = benchGroupMux(mod, seed)
  else if (group === "resumable") metrics = await benchGroupResumable(mod, seed)
  else throw new Error(`Unknown benchmark group: ${group}`)

  return {
    group,
    metrics,
    processMaxRssMiB: getMaxRssMiB(),
  }
}

// ============================================================================
// Identical Event-Log Parity Suite (`--worker --mode parity`)
// ============================================================================

function normalizeError(mod, err) {
  if (!err) return null
  return {
    name: err instanceof Error ? err.name : typeof err,
    isProtocolError: err instanceof mod.ChatProtocolError,
    isIncompleteError: err instanceof mod.IncompleteChatStreamError,
    message: err instanceof Error ? err.message : String(err),
  }
}

async function runParityWorker(targetEntry, seed) {
  const mod = await import(pathToFileURL(targetEntry).href)
  const rng = createRng(seed)

  // 1. Wire encode & encodeBatch byte-for-byte parity
  //    (special escapes, UTF-8, lone surrogates, -0, NaN, Infinity, toJSON)
  const specialFrames = [
    { stream: "p", sequence: 1, data: 'hello "quoted" \\ backslash \n\r\t\b\f \u0000 \u001f' },
    { stream: "p", sequence: 2, cursor: 10, data: "UTF-8: 雨 🌍 👨‍👩‍👧‍👦 café 東京" },
    { stream: "p", sequence: 3, cursor: 15, data: { nested: [1, true, null, "ok"], k: "v" } },
    {
      stream: "p",
      sequence: 4,
      cursor: 20,
      data: {
        toJSON(key) {
          return { key, ok: true }
        },
      },
    },
    { stream: "p", sequence: 5, data: 42 },
    { stream: "p", sequence: 6, data: false },
    { stream: "p", sequence: 7, data: null },
    { stream: "p", sequence: 8, data: "\uD800" },
    { stream: "p", sequence: 9, data: "\uDFFF" },
    { stream: "p", sequence: 10, data: "pre\uD800mid\uDFFFpost" },
    { stream: "p", sequence: 11, data: -0 },
    { stream: "p", sequence: 12, data: Number.NaN },
    { stream: "p", sequence: 13, data: Number.POSITIVE_INFINITY },
    { stream: "p", sequence: 14, data: Number.NEGATIVE_INFINITY },
  ]
  const encodedSingles = specialFrames.map((f) => {
    const b = mod.encode(f)
    assert.equal(b.byteOffset, 0)
    assert.equal(b.buffer.byteLength, b.byteLength)
    assert.equal(Object.getPrototypeOf(b), Uint8Array.prototype)
    return b
  })
  const encodedBatch = encodeBatchCompat(mod, specialFrames)
  assert.equal(encodedBatch.byteOffset, 0)
  assert.equal(encodedBatch.buffer.byteLength, encodedBatch.byteLength)
  assert.equal(Object.getPrototypeOf(encodedBatch), Uint8Array.prototype)
  assert.equal(Buffer.compare(Buffer.concat(encodedSingles), Buffer.from(encodedBatch)), 0)

  // 2. Seeded multi-fault resumable event log: UTF-8 cuts, blank lines, duplicates, reconnects
  const totalParityFrames = 200
  const parityFrames = Array.from({ length: totalParityFrames }, (_, i) => ({
    stream: "parity-main",
    sequence: i + 1,
    cursor: (i + 1) * 4,
    data: `Event ${i + 1}: 雨🌍 café "${i % 7}"`,
  }))
  const disconnectCuts = [17, 39, 61, 88, 105, 130, 152, 179, 195]
  let cutPos = 0
  let attempt = 0
  const disconnectErr = new Error("parity synthetic drop")

  const resumableDelivered = []
  let resumableCursor = { stream: "parity-main", afterSequence: 0 }
  const rs = mod.readResumableFrames(
    async function* (cursor) {
      attempt++
      const nextCut = cutPos < disconnectCuts.length ? disconnectCuts[cutPos] : totalParityFrames
      const willDrop = cutPos < disconnectCuts.length
      const startSeq = attempt > 1 && cursor.afterSequence > 0 ? Math.max(1, cursor.afterSequence - 1) : 1
      const parts = [Buffer.from("\n  \n")]
      for (let seq = startSeq; seq <= nextCut; seq++) {
        parts.push(encodeNeutralFrame(parityFrames[seq - 1]))
        if (seq % 11 === 0) parts.push(Buffer.from("\r\n\n"))
      }
      if (willDrop) {
        const nextRec = encodeNeutralFrame(parityFrames[nextCut])
        parts.push(nextRec.subarray(0, 1 + rng.int(nextRec.byteLength - 1)))
        cutPos++
      }
      const wire = Buffer.concat(parts)
      for (let off = 0; off < wire.byteLength; ) {
        const next = Math.min(wire.byteLength, off + 1 + rng.int(19))
        yield wire.subarray(off, next)
        off = next
      }
      if (willDrop) throw disconnectErr
    },
    { cursor: resumableCursor, parse: String, maxReconnects: 16 },
  )
  for await (const { frame, ack } of rs) {
    resumableDelivered.push(frame)
    resumableCursor = ack()
  }
  const rsStats = rs.stats()

  // 3. Synchronous `reader()` parity (split UTF-8, blank lines, duplicates, AND atomic gap failure)
  const readerDelivered = []
  const readerWire = Buffer.concat([
    Buffer.from("\n   \n"),
    encodeNeutralNdjson(parityFrames.slice(0, 40)),
    encodeNeutralNdjson(parityFrames.slice(35, 40)), // duplicate replay
    Buffer.from("\r\n\n"),
    encodeNeutralNdjson(parityFrames.slice(40, 80)),
  ])
  const syncReader = mod.reader({ stream: "parity-main", afterSequence: 0 }, String)
  const acceptReader = (frame) => {
    readerDelivered.push(frame)
  }
  for (let off = 0; off < readerWire.byteLength; ) {
    const next = Math.min(readerWire.byteLength, off + 1 + rng.int(17))
    syncReader.push(readerWire.subarray(off, next), acceptReader)
    off = next
  }
  syncReader.finish(acceptReader)
  const readerStats = syncReader.stats()

  let readerGapErr = null
  const gapSyncReader = mod.reader({ stream: "rgap", afterSequence: 0 }, String)
  const readerGapDelivered = []
  try {
    gapSyncReader.push(
      Buffer.concat([
        encodeNeutralFrame({ stream: "rgap", sequence: 1, cursor: 5, data: "ok" }),
        encodeNeutralFrame({ stream: "rgap", sequence: 3, cursor: 15, data: "gap" }),
      ]),
      (f) => {
        readerGapDelivered.push(f)
      },
    )
  } catch (err) {
    readerGapErr = normalizeError(mod, err)
  }

  // 4. Sequence gap parity (readFrames)
  const gapDelivered = []
  let gapCursor = { stream: "gap", afterSequence: 0 }
  let gapErr = null
  try {
    const wire = Buffer.concat([
      encodeNeutralFrame({ stream: "gap", sequence: 1, cursor: 2, data: "a" }),
      encodeNeutralFrame({ stream: "gap", sequence: 2, cursor: 4, data: "b" }),
      encodeNeutralFrame({ stream: "gap", sequence: 4, cursor: 8, data: "d" }),
    ])
    const s = mod.readFrames(
      (async function* () {
        yield wire.subarray(0, 25)
        yield wire.subarray(25)
      })(),
      { cursor: gapCursor, parse: String },
    )
    for await (const { frame, ack } of s) {
      gapDelivered.push(frame)
      gapCursor = ack()
    }
  } catch (err) {
    gapErr = normalizeError(mod, err)
  }

  // 5. Cursor regression parity
  const regDelivered = []
  let regCursor = { stream: "reg", afterSequence: 0 }
  let regErr = null
  try {
    const wire = Buffer.concat([
      encodeNeutralFrame({ stream: "reg", sequence: 1, cursor: 10, data: "a" }),
      encodeNeutralFrame({ stream: "reg", sequence: 2, cursor: 9, data: "b" }),
    ])
    const s = mod.readFrames(
      (async function* () {
        yield wire
      })(),
      { cursor: regCursor, parse: String },
    )
    for await (const { frame, ack } of s) {
      regDelivered.push(frame)
      regCursor = ack()
    }
  } catch (err) {
    regErr = normalizeError(mod, err)
  }

  // 6. Malformed wire parity (invalid UTF-8, bad JSON, wrong stream, oversize, BOM strip)
  async function runSingleWire(bytes, opts = {}) {
    const out = []
    let cur = { stream: "w", afterSequence: 0 }
    let err = null
    try {
      const s = mod.readFrames(
        (async function* () {
          yield bytes
        })(),
        { cursor: cur, parse: String, ...opts },
      )
      for await (const { frame, ack } of s) {
        out.push(frame)
        cur = ack()
      }
    } catch (e) {
      err = normalizeError(mod, e)
    }
    return { out, cur, err }
  }

  const invalidUtf8 = await runSingleWire(
    Buffer.concat([
      encodeNeutralFrame({ stream: "w", sequence: 1, data: "ok" }),
      Buffer.from([0xff, 0xfe, 0x0a]),
    ]),
  )
  const badJson = await runSingleWire(
    Buffer.concat([
      encodeNeutralFrame({ stream: "w", sequence: 1, data: "ok" }),
      Buffer.from("{bad-json}\n", "utf8"),
    ]),
  )
  const wrongStream = await runSingleWire(
    Buffer.concat([
      encodeNeutralFrame({ stream: "w", sequence: 1, data: "ok" }),
      encodeNeutralFrame({ stream: "other", sequence: 2, data: "bad" }),
    ]),
  )
  const oversize = await runSingleWire(
    encodeNeutralFrame({ stream: "w", sequence: 1, data: "x".repeat(128) }),
    { maxBytes: 64 },
  )
  const bomLine = await runSingleWire(
    Buffer.concat([
      Buffer.from([0xef, 0xbb, 0xbf]),
      encodeNeutralFrame({ stream: "w", sequence: 1, data: "bom-1" }),
      Buffer.from([0xef, 0xbb, 0xbf]),
      encodeNeutralFrame({ stream: "w", sequence: 2, data: "bom-2" }),
    ]),
  )

  // 7. Slow async ack + queue limit parity (default backpressure: "error")
  const slowDelivered = []
  let slowCursor = { stream: "slow", afterSequence: 0 }
  {
    const wire = encodeNeutralNdjson([
      { stream: "slow", sequence: 1, cursor: 5, data: "s1" },
      { stream: "slow", sequence: 2, cursor: 10, data: "s2" },
      { stream: "slow", sequence: 3, cursor: 15, data: "s3" },
    ])
    const s = mod.readFrames(
      (async function* () {
        yield wire
      })(),
      { cursor: slowCursor, parse: String, maxQueuedFrames: 1, maxQueuedBytes: 512 },
    )
    for await (const { frame, ack } of s) {
      await new Promise((r) => setTimeout(r, 3))
      slowDelivered.push(frame)
      slowCursor = ack()
    }
  }

  let queueLimitErr = null
  try {
    const wire = encodeNeutralNdjson([
      { stream: "ql", sequence: 1, data: "one" },
      { stream: "ql", sequence: 2, data: "two" },
    ])
    const s = mod.readFrames(
      (async function* () {
        yield wire
      })(),
      { cursor: { stream: "ql", afterSequence: 0 }, parse: String, maxQueuedFrames: 1 },
    )
    for await (const _ of s) {
      // Intentionally omit ack() so frame 2 hits default maxQueuedFrames error.
    }
  } catch (err) {
    queueLimitErr = normalizeError(mod, err)
  }

  // 8. Abort parity
  const abortDelivered = []
  let abortCursor = { stream: "ab", afterSequence: 0 }
  const ac = new AbortController()
  const abortReason = new Error("parity abort")
  let abortErr = null
  const abortStream = mod.readResumableFrames(
    async function* () {
      for (let i = 1; i <= 5; i++) {
        yield encodeNeutralFrame({ stream: "ab", sequence: i, cursor: i * 2, data: `a-${i}` })
      }
    },
    { cursor: abortCursor, parse: String, maxReconnects: 3, signal: ac.signal },
  )
  try {
    for await (const { frame, ack } of abortStream) {
      if (frame.sequence === 3) {
        ac.abort(abortReason)
      }
      abortCursor = ack()
      abortDelivered.push(frame)
    }
  } catch (err) {
    abortErr = normalizeError(mod, err)
  }
  const abortStats = abortStream.stats()

  // 9. Replay buffer parity (mutation isolation + special primitives: -0, NaN, Infinity, lone surrogates)
  const rb = mod.createReplayBuffer({ stream: "par-rb", maxFrames: 8, maxBytes: 1024 })
  for (let i = 1; i <= 25; i++) {
    const obj = { i, tag: `t-${i}` }
    const entry = rb.append(obj, i * 3)
    obj.tag = "mutated-by-host"
    entry.encoded[0] ^= 0xff
  }
  const rbGap = rb.replayAfter(2)
  const rbTail = rb.replayAfter(20)

  const rbEdge = mod.createReplayBuffer({ stream: "par-rb-edge", maxFrames: 16 })
  const edgeNegZero = rbEdge.append(-0, 1)
  const edgeNan = rbEdge.append(Number.NaN, 2)
  const edgeInf = rbEdge.append(Number.POSITIVE_INFINITY, 3)
  const edgeNegInf = rbEdge.append(Number.NEGATIVE_INFINITY, 4)
  const edgeSurr1 = rbEdge.append("\uD800", 5)
  const edgeSurr2 = rbEdge.append("a\uDFFFb", 6)
  const rbEdgeReplay = rbEdge.replayAfter(0)

  // 10. Multiplexer parity
  const muxFrames = []
  for (let seq = 1; seq <= 20; seq++) {
    for (let s = 0; s < 10; s++) {
      muxFrames.push({ stream: `mx-${s}`, sequence: seq, cursor: seq * 2, data: `d-${s}-${seq} 🌍` })
    }
  }
  const muxWire = Buffer.concat([
    Buffer.from("\n"),
    encodeNeutralNdjson(muxFrames.slice(0, 30)),
    encodeNeutralNdjson(muxFrames.slice(0, 10)), // duplicate replay
    encodeNeutralNdjson(muxFrames.slice(30)),
  ])
  const mux = mod.createStreamMultiplexer({ parse: String, maxStreams: 10, maxQueuedFramesPerStream: 8 })
  const muxDelivered = []
  for (let off = 0; off < muxWire.byteLength; off += 31) {
    mux.push(muxWire.subarray(off, Math.min(muxWire.byteLength, off + 31)), (d) => {
      muxDelivered.push(d.frame)
      d.ack()
    })
  }
  mux.finish((d) => {
    muxDelivered.push(d.frame)
    d.ack()
  })
  const muxCursors = [...mux.cursors().entries()].sort((a, b) => a[0].localeCompare(b[0]))
  const muxSt = mux.stats()

  return {
    wireHash: sha256Hex(encodedBatch),
    resumable: {
      delivered: resumableDelivered,
      finalCursor: resumableCursor,
      duplicatesSuppressed: rsStats.duplicatesSuppressed,
      reconnects: rsStats.reconnects,
      bufferedBytes: rsStats.bufferedBytes,
    },
    syncReader: {
      delivered: readerDelivered,
      finalCursor: syncReader.cursor(),
      duplicatesSuppressed: readerStats.duplicatesSuppressed,
      bufferedBytes: readerStats.bufferedBytes,
      gapDelivered: readerGapDelivered,
      gapCursor: gapSyncReader.cursor(),
      gapErr: readerGapErr,
    },
    gap: { delivered: gapDelivered, cursor: gapCursor, err: gapErr },
    regression: { delivered: regDelivered, cursor: regCursor, err: regErr },
    malformed: { invalidUtf8, badJson, wrongStream, oversize, bomLine },
    slowAck: { delivered: slowDelivered, cursor: slowCursor, queueLimitErr },
    abort: {
      delivered: abortDelivered,
      cursor: abortCursor,
      err: abortErr,
      reconnects: abortStats.reconnects,
      bufferedBytes: abortStats.bufferedBytes,
    },
    replayBuffer: {
      evictedBefore: rb.evictedBefore(),
      latestCursor: rb.latestCursor(),
      gapResult: {
        gap: rbGap.gap,
        earliestSequence: rbGap.earliestSequence,
        latestSequence: rbGap.latestSequence,
        count: rbGap.frames.length,
      },
      tailFrames: rbTail.frames,
      tailWireHash: sha256Hex(Buffer.concat(rbTail.encoded)),
      edgePrimitives: {
        negZeroIsPositiveZero: Object.is(edgeNegZero.frame.data, 0),
        nanData: edgeNan.frame.data,
        infData: edgeInf.frame.data,
        negInfData: edgeNegInf.frame.data,
        surr1Data: edgeSurr1.frame.data,
        surr2Data: edgeSurr2.frame.data,
        replayWireHash: sha256Hex(Buffer.concat(rbEdgeReplay.encoded)),
        replayFrames: rbEdgeReplay.frames,
      },
    },
    multiplexer: {
      deliveredCount: muxDelivered.length,
      deliveredHash: sha256Hex(Buffer.from(JSON.stringify(muxDelivered), "utf8")),
      cursors: muxCursors,
      framesDelivered: muxSt.framesDelivered,
      duplicatesSuppressed: muxSt.duplicatesSuppressed,
      bufferedBytes: muxSt.bufferedBytes,
    },
  }
}

// ============================================================================
// Orchestrator (ABBA per-group isolated child processes + stats + parity)
// ============================================================================

function spawnWorker(mode, entryFile, seed, group) {
  const argv = [
    "--expose-gc",
    SCRIPT_PATH,
    "--worker",
    "--mode",
    mode,
    "--target",
    entryFile,
    "--seed",
    String(seed),
  ]
  if (group) argv.push("--group", group)
  const stdout = execFileSync(process.execPath, argv, {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", "pipe", "inherit"],
  })
  return JSON.parse(stdout)
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b)
  const mid = Math.floor(sorted.length / 2)
  return sorted.length % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2
}

function p95(values) {
  const sorted = [...values].sort((a, b) => a - b)
  const idx = Math.min(sorted.length - 1, Math.ceil(0.95 * sorted.length) - 1)
  return sorted[Math.max(0, idx)]
}

function pctDelta(cand, base) {
  if (!Number.isFinite(base) || base === 0) return null
  return +(((cand - base) / base) * 100).toFixed(2)
}

function summarizeSamples(rows) {
  const frames = rows[0].frames
  const times = rows.map((r) => r.elapsedMs)
  const peakHeaps = rows.map((r) => r.peakHeapMiB)
  const deltaHeaps = rows.map((r) => r.deltaHeapMiB)
  const peakAbs = rows.map((r) => r.peakArrayBuffersMiB)
  const deltaAbs = rows.map((r) => r.deltaArrayBuffersMiB)
  const rsses = rows.map((r) => r.rssMiB)
  const maxRsses = rows.map((r) => r.maxRssMiB)

  const medianMs = median(times)
  const p95Ms = p95(times)
  const medianFps = Math.round(frames / (Math.max(medianMs, 0.001) / 1000))
  const p95Fps = Math.round(frames / (Math.max(p95Ms, 0.001) / 1000))

  const summary = {
    frames,
    n: rows.length,
    medianMs: +medianMs.toFixed(2),
    p95Ms: +p95Ms.toFixed(2),
    medianFps,
    p95Fps,
    medianPeakHeapMiB: +median(peakHeaps).toFixed(2),
    medianDeltaHeapMiB: +median(deltaHeaps).toFixed(2),
    medianPeakArrayBuffersMiB: +median(peakAbs).toFixed(2),
    medianDeltaArrayBuffersMiB: +median(deltaAbs).toFixed(2),
    medianRssMiB: +median(rsses).toFixed(2),
    medianMaxRssMiB: +median(maxRsses).toFixed(2),
  }

  if (rows[0].transportWaitMs !== undefined) {
    summary.medianTransportWaitMs = +median(rows.map((r) => r.transportWaitMs)).toFixed(2)
    summary.medianTotalWallMs = +median(rows.map((r) => r.totalWallMs)).toFixed(2)
  }
  if (rows[0].meanRecoveryMs !== undefined) {
    summary.medianMeanRecoveryMs = +median(rows.map((r) => r.meanRecoveryMs)).toFixed(3)
  }
  return summary
}

function fmtSignedPct(val) {
  if (val === null || val === undefined) return "n/a"
  return val >= 0 ? `+${val.toFixed(1)}%` : `${val.toFixed(1)}%`
}

function formatTable(report) {
  const lines = []
  lines.push(
    `Bench Compare (node=${report.environment.nodeVersion}, ${report.environment.platform}, warmup=${report.config.warmup}, runs=${report.config.runs}, seed=0x${report.config.seed.toString(16)})`,
  )
  lines.push(`  Baseline:  ${report.targets.baseline}`)
  lines.push(`  Candidate: ${report.targets.candidate}`)
  lines.push(`  Order:     ${report.config.alternatingOrder}`)
  lines.push(
    `  Parity:    ${report.parity.passed ? "PASSED (100% identical frames, cursors, wire hashes, and error outcomes)" : "FAILED"}`,
  )
  lines.push(
    `  Artifacts: dist ${report.artifacts.baseline.distTotalBytes}B -> ${report.artifacts.candidate.distTotalBytes}B (${fmtSignedPct(report.artifacts.delta.distBytesDeltaPct)}) | .tgz ${report.artifacts.baseline.packedTgzBytes}B -> ${report.artifacts.candidate.packedTgzBytes}B (${fmtSignedPct(report.artifacts.delta.packedTgzDeltaPct)})`,
  )
  if (Object.keys(report.benchmarks).length === 0) {
    return lines.join("\n")
  }
  lines.push("")
  lines.push(
    "Metric                  | Base Med | Cand Med | Base P95 | Cand P95 | Base f/s   | Cand f/s   | Thru Δ%  | PeakHeap MiB (Δ%)      | RSS MiB (Δ%)",
  )
  lines.push(
    "------------------------+----------+----------+----------+----------+------------+------------+----------+------------------------+------------------------",
  )
  for (const [name, row] of Object.entries(report.benchmarks)) {
    const b = row.baseline
    const c = row.candidate
    const d = row.delta
    const thruStr = fmtSignedPct(d.throughputDeltaPct)
    const heapCol = `${b.medianPeakHeapMiB.toFixed(1)}->${c.medianPeakHeapMiB.toFixed(1)} (${fmtSignedPct(d.peakHeapDeltaPct)})`
    const rssCol = `${b.medianRssMiB.toFixed(1)}->${c.medianRssMiB.toFixed(1)} (${fmtSignedPct(d.rssDeltaPct)})`
    lines.push(
      `${name.padEnd(23)} | ${`${b.medianMs.toFixed(1)}ms`.padStart(8)} | ${`${c.medianMs.toFixed(1)}ms`.padStart(8)} | ${`${b.p95Ms.toFixed(1)}ms`.padStart(8)} | ${`${c.p95Ms.toFixed(1)}ms`.padStart(8)} | ${b.medianFps.toLocaleString().padStart(10)} | ${c.medianFps.toLocaleString().padStart(10)} | ${thruStr.padStart(8)} | ${heapCol.padStart(22)} | ${rssCol.padStart(22)}`,
    )
  }
  return lines.join("\n")
}

export async function runComparison(options) {
  const baseline = resolveTarget(options.baseline)
  const candidate = resolveTarget(options.candidate)
  const runs = options.runs ?? DEFAULT_RUNS
  const warmup = options.warmup ?? DEFAULT_WARMUP
  const seed = options.seed ?? DEFAULT_SEED
  const parityOnly = options.parityOnly ?? false
  const selectedGroups = options.group ? [options.group] : [...BENCH_GROUPS]

  // 1. Identical Event-Log Parity Check in isolated processes
  const baseParity = spawnWorker("parity", baseline.entryFile, seed)
  const candParity = spawnWorker("parity", candidate.entryFile, seed)
  assert.deepStrictEqual(candParity, baseParity, "Baseline vs candidate event-log parity mismatch")

  const paritySummary = {
    passed: true,
    wireHash: candParity.wireHash,
    resumableDelivered: candParity.resumable.delivered.length,
    resumableReconnects: candParity.resumable.reconnects,
    syncReaderDelivered: candParity.syncReader.delivered.length,
    multiplexerDelivered: candParity.multiplexer.deliveredCount,
    checksVerified: [
      "wire_encode_and_encodeBatch_sha256_incl_surrogates_negzero_nan_inf",
      "utf8_cuts_blank_lines_duplicates_reconnects",
      "sync_reader_utf8_duplicates_and_atomic_gap",
      "sequence_gap_error_outcome",
      "cursor_regression_error_outcome",
      "invalid_utf8_bad_json_wrong_stream_oversize_bom",
      "slow_ack_and_queue_limit_error",
      "abort_mid_stream_cursor_and_cleanup",
      "replay_buffer_eviction_mutation_isolation_and_edge_primitives",
      "multiplexer_interleaved_streams",
    ],
  }

  // 2. Artifact sizes
  const baseArtifacts = measureArtifactSizes(baseline.repoDir)
  const candArtifacts = measureArtifactSizes(candidate.repoDir)
  const artifacts = {
    baseline: baseArtifacts,
    candidate: candArtifacts,
    delta: {
      distBytesDiff: candArtifacts.distTotalBytes - baseArtifacts.distTotalBytes,
      distBytesDeltaPct: pctDelta(candArtifacts.distTotalBytes, baseArtifacts.distTotalBytes),
      packedTgzBytesDiff:
        candArtifacts.packedTgzBytes !== null && baseArtifacts.packedTgzBytes !== null
          ? candArtifacts.packedTgzBytes - baseArtifacts.packedTgzBytes
          : null,
      packedTgzDeltaPct:
        candArtifacts.packedTgzBytes !== null && baseArtifacts.packedTgzBytes !== null
          ? pctDelta(candArtifacts.packedTgzBytes, baseArtifacts.packedTgzBytes)
          : null,
    },
  }

  if (parityOnly) {
    return {
      environment: {
        nodeVersion: process.version,
        platform: `${process.platform}-${process.arch}`,
      },
      config: {
        warmup: 0,
        runs: 0,
        seed,
        parityOnly: true,
        groups: [],
        alternatingOrder: "parity-only",
      },
      targets: { baseline: baseline.entryFile, candidate: candidate.entryFile },
      artifacts,
      parity: paritySummary,
      benchmarks: {},
    }
  }

  // 3. Per-group ABBA counterbalanced independent child-process warmup + measured runs
  const baseByMetric = new Map()
  const candByMetric = new Map()
  const metricOrder = []

  for (const group of selectedGroups) {
    for (let w = 0; w < warmup; w++) {
      if (w % 2 === 0) {
        spawnWorker("bench", baseline.entryFile, seed, group)
        spawnWorker("bench", candidate.entryFile, seed, group)
      } else {
        spawnWorker("bench", candidate.entryFile, seed, group)
        spawnWorker("bench", baseline.entryFile, seed, group)
      }
    }

    for (let r = 0; r < runs; r++) {
      let baseRes
      let candRes
      if (r % 2 === 0) {
        baseRes = spawnWorker("bench", baseline.entryFile, seed, group)
        candRes = spawnWorker("bench", candidate.entryFile, seed, group)
      } else {
        candRes = spawnWorker("bench", candidate.entryFile, seed, group)
        baseRes = spawnWorker("bench", baseline.entryFile, seed, group)
      }
      for (const [key, val] of Object.entries(baseRes.metrics)) {
        if (!baseByMetric.has(key)) {
          baseByMetric.set(key, [])
          candByMetric.set(key, [])
          metricOrder.push(key)
        }
        baseByMetric.get(key).push(val)
        candByMetric.get(key).push(candRes.metrics[key])
      }
    }
  }

  const benchmarks = {}
  for (const key of metricOrder) {
    const b = summarizeSamples(baseByMetric.get(key))
    const c = summarizeSamples(candByMetric.get(key))
    benchmarks[key] = {
      warmup,
      runs,
      baseline: b,
      candidate: c,
      delta: {
        timeDeltaPct: pctDelta(c.medianMs, b.medianMs),
        throughputDeltaPct: pctDelta(c.medianFps, b.medianFps),
        speedup: +(b.medianMs / Math.max(c.medianMs, 0.001)).toFixed(3),
        peakHeapDeltaPct: pctDelta(c.medianPeakHeapMiB, b.medianPeakHeapMiB),
        deltaHeapDeltaPct:
          b.medianDeltaHeapMiB > 0.05 ? pctDelta(c.medianDeltaHeapMiB, b.medianDeltaHeapMiB) : null,
        peakArrayBuffersDeltaPct:
          b.medianPeakArrayBuffersMiB > 0.05
            ? pctDelta(c.medianPeakArrayBuffersMiB, b.medianPeakArrayBuffersMiB)
            : null,
        deltaArrayBuffersDeltaPct:
          b.medianDeltaArrayBuffersMiB > 0.05
            ? pctDelta(c.medianDeltaArrayBuffersMiB, b.medianDeltaArrayBuffersMiB)
            : null,
        rssDeltaPct: pctDelta(c.medianRssMiB, b.medianRssMiB),
      },
    }
  }

  return {
    environment: {
      nodeVersion: process.version,
      platform: `${process.platform}-${process.arch}`,
    },
    config: {
      warmup,
      runs,
      seed,
      groups: selectedGroups,
      alternatingOrder: "ABBA counterbalanced per-group isolated processes (B->C / C->B)",
      isolatedChildProcessesPerGroup: true,
    },
    targets: {
      baseline: baseline.entryFile,
      candidate: candidate.entryFile,
    },
    artifacts,
    parity: paritySummary,
    benchmarks,
  }
}

function requireNextArg(argv, i, flagName) {
  const value = argv[i + 1]
  if (value === undefined || value.startsWith("--")) {
    throw new Error(`Missing value for ${flagName}`)
  }
  return value
}

function parseArgs(argv) {
  const args = {
    worker: false,
    mode: "bench",
    group: null,
    target: null,
    baseline: null,
    candidate: ".",
    runs: DEFAULT_RUNS,
    warmup: DEFAULT_WARMUP,
    seed: DEFAULT_SEED,
    jsonOut: null,
    jsonStdout: false,
    parityOnly: false,
  }

  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === "--worker") {
      args.worker = true
    } else if (a === "--mode") {
      const m = requireNextArg(argv, i, "--mode")
      i++
      if (m !== "bench" && m !== "parity") {
        throw new Error(`Invalid --mode: ${m} (expected bench or parity)`)
      }
      args.mode = m
    } else if (a === "--group") {
      const g = requireNextArg(argv, i, "--group")
      i++
      if (!BENCH_GROUPS.includes(g)) {
        throw new Error(`Invalid --group: ${g} (expected one of ${BENCH_GROUPS.join(", ")})`)
      }
      args.group = g
    } else if (a === "--target") {
      args.target = requireNextArg(argv, i, "--target")
      i++
    } else if (a === "--baseline") {
      args.baseline = requireNextArg(argv, i, "--baseline")
      i++
    } else if (a === "--candidate") {
      args.candidate = requireNextArg(argv, i, "--candidate")
      i++
    } else if (a === "--runs") {
      args.runs = parseStrictInt(argv[++i], "--runs", 1)
    } else if (a === "--warmup") {
      args.warmup = parseStrictInt(argv[++i], "--warmup", 0)
    } else if (a === "--seed") {
      args.seed = parseStrictSeed(argv[++i])
    } else if (a === "--json") {
      if (argv[i + 1] && !argv[i + 1].startsWith("--")) {
        args.jsonOut = argv[++i]
      } else {
        args.jsonStdout = true
      }
    } else if (a === "--parity") {
      // Parity check is always included; flag accepted for CLI ergonomics.
    } else if (a === "--parity-only") {
      args.parityOnly = true
    } else if (a === "--help" || a === "-h") {
      console.log(
        `Usage: node bench-compare.mjs --baseline <dir> --candidate <dir> [--runs 11] [--warmup 2] [--seed 0x51eed] [--group ${BENCH_GROUPS.join("|")}] [--parity] [--parity-only] [--json [<out>]]`,
      )
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${a}`)
    }
  }
  return args
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = parseArgs(process.argv.slice(2))
  if (args.worker) {
    if (!args.target) throw new Error("Missing --target for --worker")
    let out
    if (args.mode === "parity") {
      out = await runParityWorker(args.target, args.seed)
    } else {
      if (!args.group) throw new Error("Missing --group for --worker --mode bench")
      out = await runBenchWorker(args.target, args.seed, args.group)
    }
    process.stdout.write(JSON.stringify(out))
  } else {
    if (!args.baseline) {
      throw new Error("Missing required --baseline <dir> argument")
    }
    const report = await runComparison(args)
    if (args.jsonOut) {
      const outPath = resolve(args.jsonOut)
      mkdirSync(dirname(outPath), { recursive: true })
      writeFileSync(outPath, `${JSON.stringify(report, null, 2)}\n`, "utf8")
    }
    if (args.jsonStdout) {
      console.log(JSON.stringify(report, null, 2))
    } else {
      console.log(formatTable(report))
      if (args.jsonOut) {
        console.log(`\nJSON report written to: ${resolve(args.jsonOut)}`)
      }
    }
  }
}
