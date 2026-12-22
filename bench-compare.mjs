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

function createRng(seedInput) {
  let state = (Number(seedInput) >>> 0) || 1
  return {
    next() {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return state
    },
    int(limit) {
      return this.next() % limit
    },
  }
}

function sha256Hex(bytes) {
  return createHash("sha256").update(bytes).digest("hex")
}

function getRssMiB() {
  return process.memoryUsage().rss / MIB
}

function getMaxRssMiB() {
  const raw = process.resourceUsage().maxRSS
  return process.platform === "darwin" ? raw / MIB : raw / 1024
}

function getHeapMiB() {
  return process.memoryUsage().heapUsed / MIB
}

function getArrayBuffersMiB() {
  return process.memoryUsage().arrayBuffers / MIB
}

function maybeGc() {
  if (typeof globalThis.gc === "function") {
    globalThis.gc()
    globalThis.gc()
  }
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
// Benchmark Suite (runs inside isolated child process `--worker --mode bench`)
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

async function jitWarmup(mod) {
  const count = 1_000
  const frames = new Array(count)
  for (let i = 0; i < count; i++) {
    frames[i] = { stream: "warm", sequence: i + 1, cursor: (i + 1) * 3, data: benchMessage(i + 1) }
  }
  const single = frames.map((f) => mod.encode(f))
  const wire = typeof mod.encodeBatch === "function" ? mod.encodeBatch(frames) : Buffer.concat(single)
  const chunks = buildChunks(wire, "random", DEFAULT_SEED)

  const d = new mod.ChatNdjsonDecoder()
  if (typeof d.pushEach === "function") {
    for (const c of chunks) d.pushEach(c, () => {})
    d.finishEach(() => {})
  } else {
    for (const c of chunks) for (const _ of d.push(c)) {}
    for (const _ of d.finish()) {}
  }

  const r = mod.reader({ stream: "warm", afterSequence: 0 }, String)
  for (const c of chunks) r.push(c, () => {})
  r.finish(() => {})

  const rb = mod.createReplayBuffer({ stream: "warm", maxFrames: 128 })
  for (let i = 0; i < 200; i++) rb.append(benchMessage(i + 1), i + 1)
  rb.replayAfter(100)

  const mux = mod.createStreamMultiplexer({ parse: String, maxStreams: 16 })
  mux.push(wire, (del) => del.ack())
  mux.finish((del) => del.ack())

  const rs = mod.readResumableFrames(
    async function* () {
      for (const c of chunks) yield c
    },
    { cursor: { stream: "warm", afterSequence: 0 }, parse: String },
  )
  for await (const { ack } of rs) ack()

  const rf = mod.readFrames(
    (async function* () {
      for (const c of chunks) yield c
    })(),
    { cursor: { stream: "warm", afterSequence: 0 }, parse: String },
  )
  for await (const { ack } of rf) ack()
}

async function bench10kReconnects(mod, seed, useBatch) {
  maybeGc()
  const beforeHeap = getHeapMiB()
  let peakHeap = beforeHeap
  let peakAb = getArrayBuffersMiB()

  const rng = createRng(seed)
  const count = 10_000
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
    if (useBatch && typeof mod.encodeBatch === "function") {
      const batch = []
      for (let i = Math.max(1, after); i <= end; i++) batch.push(frameObj(i))
      const mainBytes = mod.encodeBatch(batch)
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
  const recoveries = []
  const t0 = performance.now()

  while (cursor.afterSequence < count) {
    try {
      for await (const { frame, ack } of mod.readFrames(connection(cursor.afterSequence), {
        cursor,
        parse: String,
      })) {
        assert.equal(frame.sequence, ++delivered)
        cursor = ack()
        if (failedAt !== undefined) {
          recoveries.push(performance.now() - failedAt)
          failedAt = undefined
        }
        if (delivered % 250 === 0) {
          const h = getHeapMiB()
          if (h > peakHeap) peakHeap = h
          const ab = getArrayBuffersMiB()
          if (ab > peakAb) peakAb = ab
        }
      }
    } catch (err) {
      if (err !== disconnect) throw err
      failedAt = performance.now()
    }
  }
  const elapsedMs = performance.now() - t0
  const endHeap = getHeapMiB()
  if (endHeap > peakHeap) peakHeap = endHeap
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  assert.equal(delivered, count)

  return {
    frames: count,
    elapsedMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
    reconnects: recoveries.length,
    meanRecoveryMs: recoveries.reduce((a, b) => a + b, 0) / Math.max(1, recoveries.length),
  }
}

function bench200kSuite(mod, seed) {
  const count = 200_000
  let frames = new Array(count)
  for (let i = 0; i < count; i++) {
    frames[i] = { stream: "high", sequence: i + 1, cursor: (i + 1) * 3, data: benchMessage(i + 1) }
  }

  // 2a. encode()
  maybeGc()
  let beforeHeap = getHeapMiB()
  let peakHeap = beforeHeap
  let peakAb = getArrayBuffersMiB()
  let t0 = performance.now()
  let outSingle = new Array(count)
  for (let i = 0; i < count; i++) {
    outSingle[i] = mod.encode(frames[i])
    if ((i & 16383) === 0) {
      peakHeap = Math.max(peakHeap, getHeapMiB())
      peakAb = Math.max(peakAb, getArrayBuffersMiB())
    }
  }
  let wireSingle = Buffer.concat(outSingle)
  const encodeMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const encodeMetric = {
    frames: count,
    elapsedMs: encodeMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }
  outSingle = null
  wireSingle = null

  // 2b. encodeBatch()
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  peakAb = getArrayBuffersMiB()
  t0 = performance.now()
  let wire = mod.encodeBatch(frames)
  const encodeBatchMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const encodeBatchMetric = {
    frames: count,
    elapsedMs: encodeBatchMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  // Release 200k Frame objects before decode/reader benchmarks so their heap is isolated.
  frames = null
  const netChunks = buildChunks(wire, "16kb", seed)
  const randomChunks = buildChunks(wire, "random", seed)

  // 2c. ChatNdjsonDecoder 16k
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  peakAb = getArrayBuffersMiB()
  t0 = performance.now()
  {
    const d = new mod.ChatNdjsonDecoder()
    let lines = 0
    if (typeof d.pushEach === "function") {
      const onLine = () => {
        lines++
      }
      for (let i = 0; i < netChunks.length; i++) d.pushEach(netChunks[i], onLine)
      d.finishEach(onLine)
    } else {
      for (let i = 0; i < netChunks.length; i++) for (const _ of d.push(netChunks[i])) lines++
      for (const _ of d.finish()) lines++
    }
    assert.equal(lines, count)
  }
  const dec16kMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const dec16kMetric = {
    frames: count,
    elapsedMs: dec16kMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  // 2d. ChatNdjsonDecoder random splits
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  peakAb = getArrayBuffersMiB()
  t0 = performance.now()
  {
    const d = new mod.ChatNdjsonDecoder()
    let lines = 0
    if (typeof d.pushEach === "function") {
      const onLine = () => {
        lines++
      }
      for (let i = 0; i < randomChunks.length; i++) {
        d.pushEach(randomChunks[i], onLine)
        if ((i & 16383) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
      }
      d.finishEach(onLine)
    } else {
      for (let i = 0; i < randomChunks.length; i++) for (const _ of d.push(randomChunks[i])) lines++
      for (const _ of d.finish()) lines++
    }
    assert.equal(lines, count)
  }
  const decRandomMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const decRandomMetric = {
    frames: count,
    elapsedMs: decRandomMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  // 2e. reader() 16k
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  peakAb = getArrayBuffersMiB()
  t0 = performance.now()
  {
    const r = mod.reader({ stream: "high", afterSequence: 0 }, String)
    let delivered = 0
    const accept = () => {
      delivered++
    }
    for (let i = 0; i < netChunks.length; i++) {
      r.push(netChunks[i], accept)
      if ((i & 255) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
    }
    r.finish(accept)
    assert.equal(delivered, count)
    assert.equal(r.cursor().afterSequence, count)
  }
  const reader16kMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const reader16kMetric = {
    frames: count,
    elapsedMs: reader16kMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  // 2f. reader() random splits
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  peakAb = getArrayBuffersMiB()
  t0 = performance.now()
  {
    const r = mod.reader({ stream: "high", afterSequence: 0 }, String)
    let delivered = 0
    const accept = () => {
      delivered++
    }
    for (let i = 0; i < randomChunks.length; i++) {
      r.push(randomChunks[i], accept)
      if ((i & 16383) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
    }
    r.finish(accept)
    assert.equal(delivered, count)
    assert.equal(r.cursor().afterSequence, count)
  }
  const readerRandomMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  peakAb = Math.max(peakAb, getArrayBuffersMiB())
  const readerRandomMetric = {
    frames: count,
    elapsedMs: readerRandomMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    peakArrayBuffersMiB: peakAb,
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  wire = null
  return {
    encode_200k: encodeMetric,
    encodeBatch_200k: encodeBatchMetric,
    decoder_16k_200k: dec16kMetric,
    decoder_random_200k: decRandomMetric,
    reader_16k_200k: reader16kMetric,
    reader_random_200k: readerRandomMetric,
  }
}

function benchReplay50k(mod) {
  const count = 50_000
  const payloads = new Array(count)
  for (let i = 0; i < count; i++) payloads[i] = benchMessage(i + 1)

  // 3a. 50k append + eviction
  maybeGc()
  let beforeHeap = getHeapMiB()
  let peakHeap = beforeHeap
  const buf = mod.createReplayBuffer({
    stream: "replay-bench",
    maxFrames: 1024,
    maxBytes: 256 * 1024,
  })
  let t0 = performance.now()
  for (let i = 0; i < count; i++) {
    buf.append(payloads[i], (i + 1) * 2)
    if ((i & 4095) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
  }
  const appendMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  assert.equal(buf.stats().latestSequence, count)
  assert.ok(buf.stats().totalEvicted > 48_000)

  const appendMetric = {
    frames: count,
    elapsedMs: appendMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  // 3b. 50k replayed frames (50 × 1,000 retained frames)
  maybeGc()
  beforeHeap = getHeapMiB()
  peakHeap = beforeHeap
  const replayBatchSize = Math.min(1000, buf.size)
  const iterations = Math.ceil(count / replayBatchSize)
  const startAfter = count - replayBatchSize
  let replayedTotal = 0
  t0 = performance.now()
  for (let i = 0; i < iterations; i++) {
    const res = buf.replayAfter(startAfter)
    assert.equal(res.gap, false)
    replayedTotal += res.frames.length
    if ((i & 7) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
  }
  const replayMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())

  const replayMetric = {
    frames: replayedTotal,
    elapsedMs: replayMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }

  return {
    replay_append_50k: appendMetric,
    replay_read_50k: replayMetric,
  }
}

function benchMultiplex100x1000(mod) {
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
  const chunks = buildChunks(wire, "16kb", DEFAULT_SEED)

  maybeGc()
  const beforeHeap = getHeapMiB()
  let peakHeap = beforeHeap
  let peakAb = getArrayBuffersMiB()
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
    if ((i & 63) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
  }
  mux.finish(onFrame)
  const elapsedMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())
  assert.equal(delivered, total)
  assert.equal(mux.stats().activeStreams, streams)

  return {
    frames: total,
    elapsedMs,
    peakHeapMiB: peakHeap,
    deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
    rssMiB: getRssMiB(),
    maxRssMiB: getMaxRssMiB(),
  }
}

async function benchResumable50k(mod, seed) {
  const totalFrames = 50_000
  const segmentSize = 1_000
  const numReconnects = totalFrames / segmentSize - 1 // 49 reconnects across 50 segments
  const rng = createRng(seed ^ 0xa5a5a5a5)

  // Pre-build all 50 faulted connection segments before timing so protocol time is cleanly isolated.
  const segments = []
  for (let seg = 0; seg <= numReconnects; seg++) {
    const startSeq = seg === 0 ? 1 : seg * segmentSize - 1 // 2 overlap replay frames on reconnect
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
    const parts = [Buffer.from("\n"), mod.encodeBatch(batch)]
    const hasDisconnect = seg < numReconnects
    if (hasDisconnect) {
      const partial = mod.encode({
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

  maybeGc()
  const beforeHeap = getHeapMiB()
  let peakHeap = beforeHeap
  let peakAb = getArrayBuffersMiB()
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
    assert.equal(frame.sequence, ++delivered)
    ack()
    if ((delivered & 4095) === 0) peakHeap = Math.max(peakHeap, getHeapMiB())
  }
  const totalMs = performance.now() - t0
  peakHeap = Math.max(peakHeap, getHeapMiB())

  const st = stream.stats()
  assert.equal(delivered, totalFrames)
  assert.equal(st.reconnects, numReconnects)
  assert.equal(st.bufferedBytes, 0)
  assert.ok(st.duplicatesSuppressed >= numReconnects)

  const protocolMs = Math.max(0.01, totalMs - transportWaitMs)
  return {
    resumable_50k_protocol: {
      frames: totalFrames,
      elapsedMs: protocolMs,
      transportWaitMs,
      totalWallMs: totalMs,
      peakHeapMiB: peakHeap,
      deltaHeapMiB: Math.max(0, peakHeap - beforeHeap),
      rssMiB: getRssMiB(),
      maxRssMiB: getMaxRssMiB(),
    },
  }
}

async function runBenchWorker(targetEntry, seed) {
  const mod = await import(pathToFileURL(targetEntry).href)
  await jitWarmup(mod)

  const r10kSame = await bench10kReconnects(mod, seed, false)
  const r10kBatch = await bench10kReconnects(mod, seed, true)
  const suite200k = bench200kSuite(mod, seed)
  const replay50k = benchReplay50k(mod)
  const mux100k = benchMultiplex100x1000(mod)
  const resumable50k = await benchResumable50k(mod, seed)

  return {
    metrics: {
      reconnects_10k_same_api: r10kSame,
      reconnects_10k_batch: r10kBatch,
      ...suite200k,
      ...replay50k,
      multiplexer_100x1000: mux100k,
      ...resumable50k,
    },
    processMaxRssMiB: getMaxRssMiB(),
    processEndRssMiB: getRssMiB(),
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

  // 1. Wire encode & encodeBatch byte-for-byte parity (incl. special chars, UTF-8, toJSON)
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
  ]
  const encodedSingles = specialFrames.map((f) => {
    const b = mod.encode(f)
    assert.equal(b.byteOffset, 0)
    assert.equal(b.buffer.byteLength, b.byteLength)
    assert.equal(Object.getPrototypeOf(b), Uint8Array.prototype)
    return b
  })
  const encodedBatch = mod.encodeBatch(specialFrames)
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
        parts.push(mod.encode(parityFrames[seq - 1]))
        if (seq % 11 === 0) parts.push(Buffer.from("\r\n\n"))
      }
      if (willDrop) {
        const nextRec = mod.encode(parityFrames[nextCut])
        parts.push(nextRec.subarray(0, 1 + rng.int(nextRec.byteLength - 1)))
        cutPos++
      }
      const wire = Buffer.concat(parts)
      // Split into tiny 1..19 byte chunks so UTF-8 codepoints are repeatedly cut.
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

  // 3. Sequence gap parity
  const gapDelivered = []
  let gapCursor = { stream: "gap", afterSequence: 0 }
  let gapErr = null
  try {
    const wire = Buffer.concat([
      mod.encode({ stream: "gap", sequence: 1, cursor: 2, data: "a" }),
      mod.encode({ stream: "gap", sequence: 2, cursor: 4, data: "b" }),
      mod.encode({ stream: "gap", sequence: 4, cursor: 8, data: "d" }),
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

  // 4. Cursor regression parity
  const regDelivered = []
  let regCursor = { stream: "reg", afterSequence: 0 }
  let regErr = null
  try {
    const wire = Buffer.concat([
      mod.encode({ stream: "reg", sequence: 1, cursor: 10, data: "a" }),
      mod.encode({ stream: "reg", sequence: 2, cursor: 9, data: "b" }),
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

  // 5. Malformed wire parity (invalid UTF-8, bad JSON, wrong stream, oversize, BOM strip)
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
      mod.encode({ stream: "w", sequence: 1, data: "ok" }),
      Buffer.from([0xff, 0xfe, 0x0a]),
    ]),
  )
  const badJson = await runSingleWire(
    Buffer.concat([
      mod.encode({ stream: "w", sequence: 1, data: "ok" }),
      Buffer.from("{bad-json}\n", "utf8"),
    ]),
  )
  const wrongStream = await runSingleWire(
    Buffer.concat([
      mod.encode({ stream: "w", sequence: 1, data: "ok" }),
      mod.encode({ stream: "other", sequence: 2, data: "bad" }),
    ]),
  )
  const oversize = await runSingleWire(
    mod.encode({ stream: "w", sequence: 1, data: "x".repeat(128) }),
    { maxBytes: 64 },
  )
  const bomLine = await runSingleWire(
    Buffer.concat([
      Buffer.from([0xef, 0xbb, 0xbf]),
      mod.encode({ stream: "w", sequence: 1, data: "bom-1" }),
      Buffer.from([0xef, 0xbb, 0xbf]),
      mod.encode({ stream: "w", sequence: 2, data: "bom-2" }),
    ]),
  )

  // 6. Slow async ack + queue limit parity (default backpressure: "error")
  const slowDelivered = []
  let slowCursor = { stream: "slow", afterSequence: 0 }
  {
    const wire = mod.encodeBatch([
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
    const wire = mod.encodeBatch([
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

  // 7. Abort parity
  const abortDelivered = []
  let abortCursor = { stream: "ab", afterSequence: 0 }
  const ac = new AbortController()
  const abortReason = new Error("parity abort")
  let abortErr = null
  const abortStream = mod.readResumableFrames(
    async function* () {
      for (let i = 1; i <= 5; i++) {
        yield mod.encode({ stream: "ab", sequence: i, cursor: i * 2, data: `a-${i}` })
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

  // 8. Replay buffer parity (including mutation isolation)
  const rb = mod.createReplayBuffer({ stream: "par-rb", maxFrames: 8, maxBytes: 1024 })
  for (let i = 1; i <= 25; i++) {
    const obj = { i, tag: `t-${i}` }
    const entry = rb.append(obj, i * 3)
    obj.tag = "mutated-by-host"
    entry.encoded[0] ^= 0xff
  }
  const rbGap = rb.replayAfter(2)
  const rbTail = rb.replayAfter(20)

  // 9. Multiplexer parity
  const muxFrames = []
  for (let seq = 1; seq <= 20; seq++) {
    for (let s = 0; s < 10; s++) {
      muxFrames.push({ stream: `mx-${s}`, sequence: seq, cursor: seq * 2, data: `d-${s}-${seq} 🌍` })
    }
  }
  const muxWire = Buffer.concat([
    Buffer.from("\n"),
    mod.encodeBatch(muxFrames.slice(0, 30)),
    mod.encodeBatch(muxFrames.slice(0, 10)), // duplicate replay
    mod.encodeBatch(muxFrames.slice(30)),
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
// Orchestrator (alternating child processes + stats + parity comparison)
// ============================================================================

function spawnWorker(mode, entryFile, seed) {
  const stdout = execFileSync(
    process.execPath,
    ["--expose-gc", SCRIPT_PATH, "--worker", "--mode", mode, "--target", entryFile, "--seed", String(seed)],
    {
      encoding: "utf8",
      maxBuffer: 64 * 1024 * 1024,
      stdio: ["ignore", "pipe", "inherit"],
    },
  )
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

function summarizeSamples(samples, metricKey) {
  const rows = samples.map((s) => s.metrics[metricKey])
  const frames = rows[0].frames
  const times = rows.map((r) => r.elapsedMs)
  const peakHeaps = rows.map((r) => r.peakHeapMiB)
  const deltaHeaps = rows.map((r) => r.deltaHeapMiB)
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
    ...(rows[0].peakArrayBuffersMiB !== undefined
      ? { medianPeakArrayBuffersMiB: +median(rows.map((r) => r.peakArrayBuffersMiB)).toFixed(2) }
      : {}),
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

function formatTable(report) {
  const lines = []
  lines.push(
    `Bench Compare (node=${report.environment.nodeVersion}, ${report.environment.platform}, warmup=${report.config.warmup}, runs=${report.config.runs}, seed=0x${report.config.seed.toString(16)})`,
  )
  lines.push(`  Baseline:  ${report.targets.baseline}`)
  lines.push(`  Candidate: ${report.targets.candidate}`)
  lines.push(
    `  Parity:    ${report.parity.passed ? "PASSED (100% identical frames, cursors, wire hashes, and error outcomes)" : "FAILED"}`,
  )
  lines.push(
    `  Artifacts: dist ${report.artifacts.baseline.distTotalBytes}B -> ${report.artifacts.candidate.distTotalBytes}B (${report.artifacts.delta.distBytesDeltaPct ?? 0}%) | .tgz ${report.artifacts.baseline.packedTgzBytes}B -> ${report.artifacts.candidate.packedTgzBytes}B (${report.artifacts.delta.packedTgzDeltaPct ?? 0}%)`,
  )
  if (Object.keys(report.benchmarks).length === 0) {
    return lines.join("\n")
  }
  lines.push("")
  lines.push(
    "Metric                    | Base Med | Cand Med | Base P95 | Cand P95 | Base f/s   | Cand f/s   | Thru Δ%  | PeakHeap MiB (Δ%)        | RSS(MiB)",
  )
  lines.push(
    "--------------------------+----------+----------+----------+----------+------------+------------+----------+--------------------------+---------",
  )
  for (const [name, row] of Object.entries(report.benchmarks)) {
    const b = row.baseline
    const c = row.candidate
    const d = row.delta
    const thruStr = d.throughputDeltaPct >= 0 ? `+${d.throughputDeltaPct.toFixed(1)}%` : `${d.throughputDeltaPct.toFixed(1)}%`
    const heapStr = d.peakHeapDeltaPct >= 0 ? `+${d.peakHeapDeltaPct.toFixed(1)}%` : `${d.peakHeapDeltaPct.toFixed(1)}%`
    const heapCol = `${b.medianPeakHeapMiB.toFixed(1)}->${c.medianPeakHeapMiB.toFixed(1)} (${heapStr})`
    lines.push(
      `${name.padEnd(25)} | ${`${b.medianMs.toFixed(1)}ms`.padStart(8)} | ${`${c.medianMs.toFixed(1)}ms`.padStart(8)} | ${`${b.p95Ms.toFixed(1)}ms`.padStart(8)} | ${`${c.p95Ms.toFixed(1)}ms`.padStart(8)} | ${b.medianFps.toLocaleString().padStart(10)} | ${c.medianFps.toLocaleString().padStart(10)} | ${thruStr.padStart(8)} | ${heapCol.padStart(24)} | ${c.medianRssMiB.toFixed(1).padStart(7)}`,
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

  // 1. Identical Event-Log Parity Check in isolated processes
  const baseParity = spawnWorker("parity", baseline.entryFile, seed)
  const candParity = spawnWorker("parity", candidate.entryFile, seed)
  assert.deepStrictEqual(candParity, baseParity, "Baseline vs candidate event-log parity mismatch")

  const paritySummary = {
    passed: true,
    wireHash: candParity.wireHash,
    resumableDelivered: candParity.resumable.delivered.length,
    resumableReconnects: candParity.resumable.reconnects,
    multiplexerDelivered: candParity.multiplexer.deliveredCount,
    checksVerified: [
      "wire_encode_and_encodeBatch_sha256",
      "utf8_cuts_blank_lines_duplicates_reconnects",
      "sequence_gap_error_outcome",
      "cursor_regression_error_outcome",
      "invalid_utf8_bad_json_wrong_stream_oversize_bom",
      "slow_ack_and_queue_limit_error",
      "abort_mid_stream_cursor_and_cleanup",
      "replay_buffer_eviction_and_mutation_isolation",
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
      config: { warmup: 0, runs: 0, seed, parityOnly: true },
      targets: { baseline: baseline.entryFile, candidate: candidate.entryFile },
      artifacts,
      parity: paritySummary,
      benchmarks: {},
    }
  }

  // 3. Alternating independent-process warmup + measured samples
  for (let w = 0; w < warmup; w++) {
    spawnWorker("bench", baseline.entryFile, seed)
    spawnWorker("bench", candidate.entryFile, seed)
  }

  const baseSamples = []
  const candSamples = []
  for (let r = 0; r < runs; r++) {
    baseSamples.push(spawnWorker("bench", baseline.entryFile, seed))
    candSamples.push(spawnWorker("bench", candidate.entryFile, seed))
  }

  const metricKeys = Object.keys(baseSamples[0].metrics)
  const benchmarks = {}
  for (const key of metricKeys) {
    const b = summarizeSamples(baseSamples, key)
    const c = summarizeSamples(candSamples, key)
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
      alternatingOrder: "baseline, candidate, baseline, candidate, ...",
      isolatedChildProcesses: true,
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

function parseArgs(argv) {
  const args = {
    worker: false,
    mode: "bench",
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
    if (a === "--worker") args.worker = true
    else if (a === "--mode") args.mode = argv[++i]
    else if (a === "--target") args.target = argv[++i]
    else if (a === "--baseline") args.baseline = argv[++i]
    else if (a === "--candidate") args.candidate = argv[++i]
    else if (a === "--runs") args.runs = Number.parseInt(argv[++i], 10)
    else if (a === "--warmup") args.warmup = Number.parseInt(argv[++i], 10)
    else if (a === "--seed") {
      const raw = argv[++i]
      args.seed = raw.startsWith("0x") ? Number.parseInt(raw, 16) : Number.parseInt(raw, 10)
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
        "Usage: node bench-compare.mjs --baseline <dir> --candidate <dir> [--runs 11] [--warmup 2] [--seed 0x51eed] [--parity] [--parity-only] [--json <out>]",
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
    const out =
      args.mode === "parity"
        ? await runParityWorker(args.target, args.seed)
        : await runBenchWorker(args.target, args.seed)
    process.stdout.write(JSON.stringify(out))
  } else {
    if (!args.baseline) {
      throw new Error("Missing required --baseline <dir> argument")
    }
    if (!Number.isSafeInteger(args.runs) || args.runs < 1) {
      throw new Error(`Invalid --runs: ${args.runs}`)
    }
    if (!Number.isSafeInteger(args.warmup) || args.warmup < 0) {
      throw new Error(`Invalid --warmup: ${args.warmup}`)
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
