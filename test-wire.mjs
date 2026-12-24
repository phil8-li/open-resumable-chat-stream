import test from "node:test"
import assert from "node:assert/strict"
import { createServer } from "node:http"
import { spawnSync } from "node:child_process"
import { getEventListeners } from "node:events"
import { setFlagsFromString } from "node:v8"
import vm from "node:vm"
import {
  ChatNdjsonDecoder,
  ChatProtocolError,
  ReplayWindowExpiredError,
  StreamInterruptedError,
  classifyStreamError,
  encode,
  encodeBatch,
  longRunning,
  reader,
  readFrames,
  readResumableFrames,
  createStreamMultiplexer,
} from "./dist/index.js"
import { decodeFrameLine, decodeWireLine, isBlankLine, serializeFrameLine } from "./dist/wire.js"
import { FrameScanner } from "./dist/scanner.js"
import { parseEvent, isKnownEvent } from "./dist/events.js"
import {
  fetchFrames,
  fromReadableStream,
  fromMessages,
  fromSse,
  toSse,
  fromFrames,
} from "./dist/adapters.js"

const ENC = new TextEncoder()
const DEC = new TextDecoder("utf-8", { fatal: true })

// Frozen 0.1.0 reference NDJSON decoder kept independent of src/decoder.ts so decoder bugs cannot hide in the oracle.
class Frozen010Decoder {
  constructor(maxFrameBytes = 8 * 1024 * 1024, maxPendingBytes) {
    if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
      throw new ChatProtocolError("The chat frame limit is invalid.", "INVALID_OPTIONS")
    }
    if (maxPendingBytes !== undefined && (!Number.isSafeInteger(maxPendingBytes) || maxPendingBytes < 1)) {
      throw new ChatProtocolError("The pending byte limit is invalid.", "INVALID_OPTIONS")
    }
    this.maxFrameBytes = maxFrameBytes
    this.maxPendingBytes = maxPendingBytes
    this.partial = []
    this.partialBytes = 0
    this.queue = []
    this.pendingBytes = 0
    this.failed = false
    this.decodedBytes = 0
    this.lastLineBytes = 0
  }
  get bufferedBytes() {
    return this.partialBytes + this.pendingBytes
  }
  enqueue(chunk) {
    if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
    if (!(chunk instanceof Uint8Array || (ArrayBuffer.isView(chunk) && chunk.BYTES_PER_ELEMENT === 1))) {
      throw new ChatProtocolError("Expected Uint8Array chunks.", "INVALID_CHUNK")
    }
    if (chunk.byteLength === 0) return
    if (this.queue.length >= 2) {
      throw new ChatProtocolError("Drain pending input before pushing another chunk.", "PENDING_CHUNK_LIMIT")
    }
    if (this.maxPendingBytes !== undefined && chunk.byteLength > this.maxPendingBytes - this.pendingBytes) {
      throw new ChatProtocolError("Pending decoder input exceeds byte limit.", "PENDING_BYTE_LIMIT")
    }
    this.queue.push({ chunk, offset: 0 })
    this.pendingBytes += chunk.byteLength
  }
  _fail(msg, code) {
    this.failed = true
    this.queue = []
    this.partial = []
    this.partialBytes = 0
    this.pendingBytes = 0
    throw new ChatProtocolError(msg, code)
  }
  _decode(bytes) {
    try {
      return DEC.decode(bytes)
    } catch {
      this._fail("The chat stream returned invalid UTF-8.", "INVALID_UTF8")
    }
  }
  nextLine(final = false) {
    if (this.failed) throw new ChatProtocolError("Decoder failed; start a new connection.", "DECODER_FAILED")
    while (this.queue.length > 0) {
      const head = this.queue[0]
      const nl = head.chunk.indexOf(10, head.offset)
      if (nl < 0) {
        const rest = head.chunk.subarray(head.offset)
        this.queue.shift()
        this.pendingBytes -= rest.byteLength
        if (this.partialBytes + rest.byteLength > this.maxFrameBytes) {
          this._fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT")
        }
        this.partial.push(rest)
        this.partialBytes += rest.byteLength
        continue
      }
      const seg = head.chunk.subarray(head.offset, nl)
      const consumed = seg.byteLength + 1
      head.offset = nl + 1
      this.pendingBytes -= consumed
      if (head.offset === head.chunk.byteLength) this.queue.shift()
      const total = this.partialBytes + seg.byteLength
      if (total > this.maxFrameBytes) {
        this._fail("The chat stream returned an oversized frame.", "FRAME_BYTE_LIMIT")
      }
      let raw
      if (this.partial.length === 0) {
        raw = seg
      } else {
        raw = new Uint8Array(total)
        let off = 0
        for (const p of this.partial) { raw.set(p, off); off += p.byteLength }
        raw.set(seg, off)
        this.partial = []
        this.partialBytes = 0
      }
      const line = total === 0 ? "" : this._decode(raw)
      this.lastLineBytes = total
      this.decodedBytes += total + 1
      return line
    }
    if (final && this.partialBytes > 0) {
      const total = this.partialBytes
      const raw = new Uint8Array(total)
      let off = 0
      for (const p of this.partial) { raw.set(p, off); off += p.byteLength }
      this.partial = []
      this.partialBytes = 0
      const line = this._decode(raw)
      this.lastLineBytes = total
      this.decodedBytes += total
      return line
    }
    return undefined
  }
  detach() {}
}

// Reference scanner built on the frozen 0.1.0 decoder + decodeWireLine.
function makeLineScanner(DecoderCtor) {
  return class LineScanner {
    stream = ""
    sequence = 0
    cursor = undefined
    epoch = undefined
    end = undefined
    part = undefined
    parts = undefined
    notice = undefined
    data = undefined
    bytes = 0
    constructor(maxFrameBytes, maxPendingBytes) {
      this.decoder = new DecoderCtor(maxFrameBytes, maxPendingBytes)
    }
    get decodedBytes() { return this.decoder.decodedBytes }
    get bufferedBytes() { return this.decoder.bufferedBytes }
    enqueue(chunk) { this.decoder.enqueue(chunk) }
    next(final = false) {
      let line
      while ((line = this.decoder.nextLine(final)) !== undefined) {
        if (isBlankLine(line)) continue
        let frame
        try {
          frame = decodeWireLine(line)
        } catch (error) {
          const named = error instanceof ChatProtocolError && error.code === "INVALID_FRAME" && JSON.parse(line)
          this.stream = typeof named?.stream === "string" ? named.stream : ""
          throw error
        }
        this.stream = frame.stream
        this.sequence = frame.sequence
        this.cursor = frame.cursor
        this.epoch = frame.epoch
        this.end = frame.end
        this.part = frame.part
        this.parts = frame.parts
        this.notice = frame.notice
        this.data = frame.data
        this.bytes = this.decoder.lastLineBytes
        return true
      }
      this.data = undefined
      return false
    }
    detach() { this.decoder.detach() }
  }
}

const OracleScanner = makeLineScanner(Frozen010Decoder)
const DecoderScanner = makeLineScanner(ChatNdjsonDecoder)

function makePrng(seed) {
  let s = seed >>> 0
  return () => {
    s = (s + 0x6d2b79f5) >>> 0
    let t = Math.imul(s ^ (s >>> 15), 1 | s)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

function snapshot(sc) {
  return {
    stream: sc.stream,
    sequence: sc.sequence,
    cursor: sc.cursor,
    epoch: sc.epoch,
    end: sc.end,
    part: sc.part,
    parts: sc.parts,
    notice: sc.notice,
    data: sc.data,
    bytes: sc.bytes,
    decodedBytes: sc.decodedBytes,
    bufferedBytes: sc.bufferedBytes,
  }
}

function assertSameStep(a, b, label) {
  assert.equal(a.stream, b.stream, `${label}: stream`)
  assert.equal(a.sequence, b.sequence, `${label}: sequence`)
  assert.equal(a.cursor, b.cursor, `${label}: cursor`)
  assert.equal(a.epoch, b.epoch, `${label}: epoch`)
  assert.equal(a.end, b.end, `${label}: end`)
  assert.equal(a.part, b.part, `${label}: part`)
  assert.equal(a.parts, b.parts, `${label}: parts`)
  assert.equal(a.bytes, b.bytes, `${label}: bytes`)
  assert.equal(a.decodedBytes, b.decodedBytes, `${label}: decodedBytes`)
  assert.equal(a.bufferedBytes, b.bufferedBytes, `${label}: bufferedBytes`)
  if (a.notice !== b.notice) assert.deepEqual(a.notice, b.notice, `${label}: notice`)
  if (a.data !== b.data) assert.deepEqual(a.data, b.data, `${label}: data`)
}

/** An array inside `chunks` holds two chunks that both wait before the first read. */
function compareLockstep(chunks, label, maxBytes) {
  const oracle = new OracleScanner(maxBytes)
  const dec = new DecoderScanner(maxBytes)
  const fast = new FrameScanner(maxBytes)
  const stepOne = (sc, final) => {
    try {
      const ok = sc.next(final)
      if (!ok) assert.equal(sc.data, undefined)
      return { ok, err: undefined }
    } catch (err) {
      return { ok: false, err }
    }
  }
  const drain = (final) => {
    while (true) {
      const ro = stepOne(oracle, final)
      const rd = stepOne(dec, final)
      const rf = stepOne(fast, final)
      if (ro.err !== undefined) {
        const expCode = ro.err instanceof ChatProtocolError ? ro.err.code : ro.err.name
        for (const [name, r, sc] of [["decoder", rd, dec], ["scanner", rf, fast]]) {
          assert.ok(r.err !== undefined, `${label} (${name}): expected error ${expCode}`)
          const gotCode = r.err instanceof ChatProtocolError ? r.err.code : r.err.name
          assert.equal(gotCode, expCode, `${label} (${name}): error code`)
          assert.equal(sc.stream, oracle.stream, `${label} (${name}): error stream`)
          assert.equal(sc.decodedBytes, oracle.decodedBytes, `${label} (${name}): error decodedBytes`)
          assert.equal(sc.bufferedBytes, oracle.bufferedBytes, `${label} (${name}): error bufferedBytes`)
        }
        if (expCode === "INVALID_UTF8" || expCode === "FRAME_BYTE_LIMIT" || expCode === "DECODER_FAILED") {
          return true
        }
        continue
      }
      assert.equal(rd.err, undefined, `${label} (decoder): unexpected error ${rd.err}`)
      assert.equal(rf.err, undefined, `${label} (scanner): unexpected error ${rf.err}`)
      assert.equal(rd.ok, ro.ok, `${label} (decoder): next()`)
      assert.equal(rf.ok, ro.ok, `${label} (scanner): next()`)
      if (!ro.ok) {
        assert.equal(dec.decodedBytes, oracle.decodedBytes, `${label} (decoder): wait decodedBytes`)
        assert.equal(dec.bufferedBytes, oracle.bufferedBytes, `${label} (decoder): wait bufferedBytes`)
        assert.equal(fast.decodedBytes, oracle.decodedBytes, `${label} (scanner): wait decodedBytes`)
        assert.equal(fast.bufferedBytes, oracle.bufferedBytes, `${label} (scanner): wait bufferedBytes`)
        return false
      }
      assertSameStep(dec, oracle, `${label} (decoder)`)
      assertSameStep(fast, oracle, `${label} (scanner)`)
    }
  }
  for (const group of chunks) {
    for (const ch of Array.isArray(group) ? group : [group]) {
      oracle.enqueue(ch)
      dec.enqueue(ch)
      fast.enqueue(ch)
    }
    if (drain(false)) return
  }
  drain(true)
}

function runScannerSequence(ScannerCtor, chunks, maxBytes, pairs = false) {
  const sc = new ScannerCtor(maxBytes)
  const out = []
  const drain = (final) => {
    while (true) {
      try {
        if (!sc.next(final)) {
          assert.equal(sc.data, undefined)
          break
        }
        out.push({ ok: true, ...snapshot(sc) })
      } catch (err) {
        out.push({
          ok: false,
          code: err instanceof ChatProtocolError ? err.code : err.name,
          stream: sc.stream,
          decodedBytes: sc.decodedBytes,
          bufferedBytes: sc.bufferedBytes,
        })
        if (
          err instanceof ChatProtocolError &&
          (err.code === "INVALID_UTF8" || err.code === "FRAME_BYTE_LIMIT" || err.code === "DECODER_FAILED")
        ) {
          return true
        }
      }
    }
    return false
  }
  for (const [i, ch] of chunks.entries()) {
    try {
      sc.enqueue(ch)
    } catch (err) {
      out.push({
        ok: false,
        code: err instanceof ChatProtocolError ? err.code : err.name,
        decodedBytes: sc.decodedBytes,
        bufferedBytes: sc.bufferedBytes,
      })
      return out
    }
    if (pairs && i % 2 === 0) continue
    if (drain(false)) return out
  }
  drain(true)
  return out
}

// --- 1. Differential oracle tests for FrameScanner ---

const VALID_CORPUS_LINES = [
  '{"stream":"a","sequence":1,"data":"hello"}',
  '{"stream":"a","sequence":2,"data":""}',
  '{"stream":"b","sequence":1,"cursor":10,"data":"with cursor"}',
  '{"stream":"b","sequence":2,"epoch":"run-1_2:3.4","data":"with epoch"}',
  '{"stream":"b","sequence":3,"cursor":20,"epoch":"run-1_2:3.4","end":"completed","data":"all fields"}',
  '{"stream":"c","sequence":1,"end":"failed","data":"fail end"}',
  '{"stream":"c","sequence":2,"end":"cancelled","data":"cancel end"}',
  '{"stream":"cjk-流","sequence":1,"data":"模型正在读取下一个文件 🚀✨"}',
  '{"stream":"esc","sequence":1,"data":"line1\\nline2\\t\\"quoted\\"\\\\slash\\u0000"}',
  '{"stream":"esc\\"name","sequence":1,"data":"escaped stream name"}',
  '{"stream":"obj","sequence":1,"data":{"type":"progress","id":"p1","done":5,"nested":[1,true,null,"x"]}}',
  '{"stream":"prim","sequence":1,"data":0}',
  '{"stream":"prim","sequence":2,"data":-42.5}',
  '{"stream":"prim","sequence":3,"data":true}',
  '{"stream":"prim","sequence":4,"data":false}',
  '{"stream":"prim","sequence":5,"data":null}',
  '{"stream":"prim","sequence":6,"data":[1,2,3]}',
  '{"stream":"max","sequence":9007199254740991,"cursor":9007199254740991,"data":"max safe int"}',
  '{"sequence":1,"stream":"reorder","data":"reordered keys"}',
  '  { "stream" : "spaced" , "sequence" : 1 , "data" : "with spaces" }  ',
  '{"stream":"extra","sequence":1,"extra":true,"epoch":"invalid epoch!","end":"bogus","data":"ignored unknowns"}',
  '{"stream":"a","sequence":3,"data":{"a":1},"stream":"x"}',
  '{"stream":"a","sequence":4,"data":"hi"},"stream":"x"}',
  '{"stream":"part-s","sequence":1,"part":1,"parts":2,"text":"{\\"k\\":"}',
  '{"stream":"part-s","sequence":1,"cursor":50,"epoch":"r1","end":"completed","part":2,"parts":2,"text":"1}"}',
  '{"stream":"not-s","notice":"expired","reason":"evicted","requested":3,"earliest":10,"latest":20,"epoch":"r2"}',
  '{"stream":"not-s","notice":"refused","reason":"epoch","requested":1,"earliest":1,"latest":5}',
  "",
  "   \t  ",
  '{"stream":"crlf","sequence":1,"data":"carriage"}\r',
  '\uFEFF{"stream":"bom","sequence":1,"data":"after bom"}',
  '{"stream":"long-' + "x".repeat(260) + '","sequence":1,"data":"long stream name"}',
  '{"stream":"trailing-ws","sequence":1,"data":123 }',
  '{"stream":"trailing-ws","sequence":2,"data":"hi" }',
]

// 40 distinct kinds of malformed or protocol-invalid lines.
const BAD_LINES = [
  '{"sequence":1,"data":"x"}',                                     // 1 missing stream
  '{"stream":"","sequence":1,"data":"x"}',                         // 2 empty stream
  '{"stream":123,"sequence":1,"data":"x"}',                        // 3 numeric stream
  '{"stream":null,"sequence":1,"data":"x"}',                       // 4 null stream
  '{"stream":"s","data":"x"}',                                     // 5 missing sequence
  '{"stream":"s","sequence":0,"data":"x"}',                        // 6 sequence 0
  '{"stream":"s","sequence":-1,"data":"x"}',                       // 7 negative sequence
  '{"stream":"s","sequence":1.5,"data":"x"}',                      // 8 float sequence
  '{"stream":"s","sequence":9007199254740992,"data":"x"}',         // 9 unsafe sequence
  '{"stream":"s","sequence":"1","data":"x"}',                      // 10 string sequence
  '{"stream":"s","sequence":01,"data":"x"}',                       // 11 leading zero JSON syntax
  '{"stream":"s","sequence":1}',                                   // 12 missing data
  '{"stream":"s","sequence":1,"cursor":0,"data":"x"}',             // 13 cursor 0
  '{"stream":"s","sequence":1,"cursor":-5,"data":"x"}',            // 14 negative cursor
  '{"stream":"s","sequence":1,"cursor":1.2,"data":"x"}',           // 15 float cursor
  '{"stream":"s","sequence":1,"cursor":9007199254740992,"data":"x"}', // 16 unsafe cursor
  '{"stream":"s","sequence":1,"cursor":"5","data":"x"}',           // 17 string cursor
  '{"stream":"s","sequence":1,"cursor":null,"data":"x"}',          // 18 null cursor
  '{',                                                             // 19 truncated object
  '{"stream":"s","sequence":1,"data":}',                           // 20 missing data value
  '{"stream":"s","sequence":1,"data":"unclosed}',                  // 21 unclosed string
  '{"stream":"s","sequence":1,"data":"bad\tctrl"}',                // 22 raw tab in string
  '{"stream":"s","sequence":1,"data":"bad\x00nul"}',               // 23 raw NUL in string
  '{"stream":"s","sequence":1,"data":"bad\x1fus"}',                // 24 raw US in string
  '{"stream":"s","sequence":1,"data":"x"}trailing',                // 25 trailing garbage
  '{"stream":"s","sequence":1,"data":"x"',                         // 26 missing closing brace
  '[]',                                                            // 27 array root
  'null',                                                          // 28 null root
  '123',                                                           // 29 number root
  '"hello"',                                                       // 30 string root
  'true',                                                          // 31 boolean root
  '{"stream":"s","sequence":1,"part":0,"parts":2,"text":"a"}',     // 32 part 0
  '{"stream":"s","sequence":1,"part":1,"parts":1,"text":"a"}',     // 33 parts 1
  '{"stream":"s","sequence":1,"part":3,"parts":2,"text":"a"}',     // 34 part > parts
  '{"stream":"s","sequence":1,"part":1,"parts":2,"cursor":5,"text":"a"}', // 35 cursor on non-final part
  '{"stream":"s","sequence":1,"part":1,"parts":2,"end":"completed","text":"a"}', // 36 end on non-final part
  '{"stream":"s","sequence":1,"part":1,"parts":2,"text":123}',     // 37 non-string part text
  '{"stream":"s","notice":"unknown","requested":1,"earliest":1,"latest":2}', // 38 unknown notice kind
  '{"stream":"s","notice":"expired","requested":-1,"earliest":0,"latest":0}', // 39 negative notice position
  '\uFEFF\uFEFF{"stream":"s","sequence":1,"data":"double bom"}',   // 40 double BOM fails JSON
  '{"stream":"s","sequence":1,"data":"a"b"}',                      // 41 unescaped quote in string
  '{"stream":"s","sequence":1,"data":undefined}',                  // 42 undefined literal
]

test("scanner oracle: corpus with valid and 42 bad lines matches at every split point and 1-byte chunks", () => {
  // Interleave valid lines before and after every bad line so recovery is tested on each one.
  const mixed = []
  let seq = 1
  for (const line of VALID_CORPUS_LINES) mixed.push(line)
  for (const bad of BAD_LINES) {
    mixed.push(`{"stream":"ok","sequence":${seq++},"data":"before"}`)
    mixed.push(bad)
    mixed.push(`{"stream":"ok","sequence":${seq++},"data":"after"}`)
  }
  const bytes = ENC.encode("\uFEFF" + mixed.join("\n") + "\n")

  // Whole chunk and 1-byte chunks on the full 7.9 KiB corpus
  compareLockstep([bytes], "full corpus whole")
  const oneByteChunks = Array.from(bytes, (b) => Uint8Array.of(b))
  compareLockstep(oneByteChunks, "full corpus 1-byte")

  // Every single byte offset of every valid line and every one of the 42 bad lines (each flanked by valid lines)
  const prevLimit = Error.stackTraceLimit
  Error.stackTraceLimit = 0
  try {
    for (let idx = 0; idx < VALID_CORPUS_LINES.length; idx++) {
      const sample = ENC.encode(
        (idx === 0 ? "\uFEFF" : "") +
          `{"stream":"ok","sequence":1,"data":"before"}\n${VALID_CORPUS_LINES[idx]}\n{"stream":"ok","sequence":2,"data":"after"}\n`,
      )
      for (let cut = 1; cut < sample.byteLength; cut++) {
        compareLockstep([sample.subarray(0, cut), sample.subarray(cut)], `valid[${idx}] split ${cut}`)
      }
    }
    for (let idx = 0; idx < BAD_LINES.length; idx++) {
      const sample = ENC.encode(
        `{"stream":"ok","sequence":1,"data":"before"}\n${BAD_LINES[idx]}\n{"stream":"ok","sequence":2,"data":"after"}\n`,
      )
      for (let cut = 1; cut < sample.byteLength; cut++) {
        compareLockstep([sample.subarray(0, cut), sample.subarray(cut)], `bad[${idx}] split ${cut}`)
      }
    }
    // Also cut the full joined corpus across every line boundary and window boundary
    const fullCuts = new Set([1, 2, 3, bytes.byteLength - 1])
    for (let i = 0; i < bytes.byteLength; i++) {
      if (bytes[i] === 10) {
        if (i > 0) fullCuts.add(i)
        if (i + 1 < bytes.byteLength) fullCuts.add(i + 1)
      }
    }
    for (const cut of fullCuts) {
      compareLockstep([bytes.subarray(0, cut), bytes.subarray(cut)], `full corpus split ${cut}`)
    }
  } finally {
    Error.stackTraceLimit = prevLimit
  }
})

test("scanner oracle: 20,000 seeded mutations match OracleScanner", () => {
  const rand = makePrng(0x5eed4004)
  const templates = [
    '{"stream":"task-0","sequence":1,"data":"hello world"}',
    '{"stream":"task-1","sequence":2,"cursor":10,"data":"abc"}',
    '{"stream":"task-2","sequence":3,"epoch":"ep-1","end":"completed","data":{"k":1}}',
    '{"stream":"task-3","sequence":4,"data":"中文🚀"}',
    '{"stream":"task-4","sequence":5,"part":1,"parts":2,"text":"part"}',
    '{"stream":"task-5","notice":"expired","reason":"evicted","requested":1,"earliest":2,"latest":9}',
    '{"stream":"task-6","sequence":6,"data":{"a":1},"stream":"hijack"}',
  ]
  const chars = ['"', "\\", "{", "}", ",", ":", "0", "9", "\t", "\r", "\x00", " ", "a", "雨", "\n"]

  const batchLines = []
  for (let i = 0; i < 20_000; i++) {
    const base = templates[Math.floor(rand() * templates.length)]
    const mode = Math.floor(rand() * 5)
    let mutated = base
    if (mode === 0) {
      // Single character replacement
      const pos = Math.floor(rand() * base.length)
      const ch = chars[Math.floor(rand() * chars.length)]
      mutated = base.slice(0, pos) + ch + base.slice(pos + 1)
    } else if (mode === 1) {
      // Insertion
      const pos = Math.floor(rand() * (base.length + 1))
      const ch = chars[Math.floor(rand() * chars.length)]
      mutated = base.slice(0, pos) + ch + base.slice(pos)
    } else if (mode === 2) {
      // Deletion of slice
      const a = Math.floor(rand() * base.length)
      const b = Math.min(base.length, a + 1 + Math.floor(rand() * 6))
      mutated = base.slice(0, a) + base.slice(b)
    } else if (mode === 3) {
      // Keep valid to exercise cache hits between mutated lines
      mutated = base
    } else {
      // Append suffix before or after }
      mutated = base + chars[Math.floor(rand() * chars.length)]
    }
    batchLines.push(mutated)
  }

  // Feed in 500-line blocks with random chunk splits (including > 8 KiB chunks to exercise windows)
  const step = 500
  for (let start = 0; start < batchLines.length; start += step) {
    const bytes = ENC.encode(batchLines.slice(start, start + step).join("\n") + "\n")
    const chunks = []
    let off = 0
    while (off < bytes.byteLength) {
      const size = Math.min(bytes.byteLength - off, 1 + Math.floor(rand() * 12_000))
      chunks.push(bytes.subarray(off, off + size))
      off += size
    }
    for (const pairs of [false, true]) {
      const oracleOut = runScannerSequence(OracleScanner, chunks, undefined, pairs)
      const fastOut = runScannerSequence(FrameScanner, chunks, undefined, pairs)
      assert.deepEqual(fastOut, oracleOut, `mutation mismatch in block starting at ${start}, pairs ${pairs}`)
    }
  }
})

test("scanner oracle: > 2,048 unique streams evict name table cleanly and invalid UTF-8 / frame limit match", () => {
  const lines = []
  for (let i = 0; i < 2200; i++) {
    lines.push(`{"stream":"s-${i}","sequence":1,"data":"v-${i}"}`)
  }
  const bytes = ENC.encode(lines.join("\n") + "\n")
  assert.deepEqual(runScannerSequence(DecoderScanner, [bytes]), runScannerSequence(OracleScanner, [bytes]))
  assert.deepEqual(runScannerSequence(FrameScanner, [bytes]), runScannerSequence(OracleScanner, [bytes]))

  // Assert the internal name table actually evicted at 2,048 entries and skips names > 256 chars.
  const sc = new FrameScanner()
  sc.enqueue(bytes)
  let count = 0
  while (sc.next()) count++
  assert.equal(count, 2200)
  assert.ok(sc.names.size <= 2048, `expected name table <= 2048, got ${sc.names.size}`)
  assert.equal(sc.names.size, 2200 - 2048)

  const longName = "long-" + "z".repeat(260)
  sc.enqueue(ENC.encode(`{"stream":"${longName}","sequence":1,"data":"x"}\n`))
  assert.equal(sc.next(), true)
  assert.equal(sc.stream, longName)
  assert.equal(sc.names.has(longName), false)

  // Invalid UTF-8 after valid lines
  const badUtf8 = new Uint8Array(Buffer.concat([ENC.encode('{"stream":"a","sequence":1,"data":"ok"}\n'), Uint8Array.of(0xff, 10)]))
  assert.deepEqual(runScannerSequence(DecoderScanner, [badUtf8]), runScannerSequence(OracleScanner, [badUtf8]))
  assert.deepEqual(runScannerSequence(FrameScanner, [badUtf8]), runScannerSequence(OracleScanner, [badUtf8]))

  // Oversized frame
  const big = ENC.encode('{"stream":"a","sequence":1,"data":"' + "x".repeat(200) + '"}\n')
  assert.deepEqual(runScannerSequence(DecoderScanner, [big], 64), runScannerSequence(OracleScanner, [big], 64))
  assert.deepEqual(runScannerSequence(FrameScanner, [big], 64), runScannerSequence(OracleScanner, [big], 64))
})

// --- 2. encode / encodeBatch / serializeFrameLine with epoch and end ---

test("encode and encodeBatch fast paths for epoch and end match JSON.stringify and reject invalid values", () => {
  const cases = [
    { stream: "a", sequence: 1, data: "plain" },
    { stream: "a", sequence: 2, cursor: 10, data: "with cursor" },
    { stream: "a", sequence: 3, epoch: "run-1_2:3.4", data: "with epoch" },
    { stream: "a", sequence: 4, end: "completed", data: "with end" },
    { stream: "a", sequence: 5, cursor: 15, epoch: "r1", end: "failed", data: "all" },
    { stream: "a", sequence: 6, epoch: "r1", end: "cancelled", data: 0 },
    { stream: "a", sequence: 7, epoch: "r1", data: true },
    { stream: "a", sequence: 8, epoch: "r1", data: false },
    { stream: "a", sequence: 9, epoch: "r1", data: null },
    { stream: "a", sequence: 10, epoch: "r1", end: "completed", data: { k: "中文🚀", n: 42 } },
    { stream: "a", sequence: 11, epoch: "r1", data: "x".repeat(3000) },
    { stream: "a", sequence: 12, epoch: undefined, end: undefined, data: "omitted" },
    { stream: "a", sequence: 13, data: "reordered input", epoch: "r2", cursor: 20, end: "completed" },
  ]

  for (const frame of cases) {
    const wireObj = { stream: frame.stream, sequence: frame.sequence }
    if (frame.cursor !== undefined) wireObj.cursor = frame.cursor
    if (frame.epoch !== undefined) wireObj.epoch = frame.epoch
    if (frame.end !== undefined) wireObj.end = frame.end
    wireObj.data = frame.data
    const expectedLine = JSON.stringify(wireObj)
    const expectedBytes = ENC.encode(expectedLine + "\n")
    assert.equal(serializeFrameLine(frame), expectedLine)
    assert.deepEqual(encode(frame), expectedBytes)
  }

  // encodeBatch matches concatenated encode() byte-for-byte
  const batched = encodeBatch(cases)
  const expectedBatch = new Uint8Array(Buffer.concat(cases.map((f) => encode(f))))
  assert.deepEqual(batched, expectedBatch)

  // Invalid epoch or end throws INVALID_FRAME on both fast path and fallback path
  const badFrames = [
    { stream: "a", sequence: 1, epoch: "", data: "x" },
    { stream: "a", sequence: 1, epoch: "bad space", data: "x" },
    { stream: "a", sequence: 1, epoch: "bad/slash", data: "x" },
    { stream: "a", sequence: 1, epoch: "a".repeat(65), data: "x" },
    { stream: "a", sequence: 1, epoch: 123, data: "x" },
    { stream: "a", sequence: 1, epoch: null, data: "x" },
    { stream: "a", sequence: 1, end: "done", data: "x" },
    { stream: "a", sequence: 1, end: "", data: "x" },
    { stream: "a", sequence: 1, end: null, data: "x" },
    { stream: "a", sequence: 1, epoch: "bad space", extra: 1, data: "x" },
    { stream: "a", sequence: 1, end: "bogus", extra: 1, data: "x" },
  ]
  for (const bad of badFrames) {
    assert.throws(() => encode(bad), { code: "INVALID_FRAME" })
    assert.throws(() => encodeBatch([bad]), { code: "INVALID_FRAME" })
    assert.throws(() => serializeFrameLine(bad), { code: "INVALID_FRAME" })
  }
})

// --- 3. Finding-named tests: R11, R12, R19, R20 ---

test("R11 kept stream names and payloads do not pin 64 KiB chunks", () => {
  const scannerUrl = new URL("./dist/scanner.js", import.meta.url).href
  const script = `
    import { FrameScanner } from ${JSON.stringify(scannerUrl)};
    const enc = new TextEncoder();
    const N = 256, chunkBytes = 65536;
    const measure = (kind) => {
      const sc = new FrameScanner();
      const kept = [];
      let bulk = 0;
      globalThis.gc(); globalThis.gc();
      const before = process.memoryUsage().heapUsed;
      for (let i = 0; i < N; i++) {
        let body = JSON.stringify({ stream: "task-" + String(i).padStart(32, "0"), sequence: 1, data: "note " + i + " for user" }) + "\\n";
        while (body.length < chunkBytes) body += JSON.stringify({ stream: "bulk", sequence: ++bulk, data: "x".repeat(200) }) + "\\n";
        sc.enqueue(enc.encode(body));
        while (sc.next()) {
          if (sc.stream === "bulk") continue;
          kept.push(kind === "stream" ? sc.stream : sc.data);
        }
      }
      globalThis.gc(); globalThis.gc();
      const perItem = (process.memoryUsage().heapUsed - before) / N;
      const chars = kept.reduce((n, s) => n + s.length, 0);
      return { perItem: Math.round(perItem), chars };
    };
    console.log(JSON.stringify({ stream: measure("stream"), payload: measure("payload") }));
  `
  const res = spawnSync(process.execPath, ["--expose-gc", "--input-type=module", "-e", script], {
    encoding: "utf8",
  })
  assert.equal(res.status, 0, res.stderr)
  const measured = JSON.parse(res.stdout.trim())
  assert.ok(measured.stream.perItem < 1024, `expected copied stream name < 1024 B, got ${measured.stream.perItem}`)
  assert.ok(measured.payload.perItem <= 17408, `expected kept payload <= 17408 B, got ${measured.payload.perItem}`)
})

test("R12 invalid UTF-8 at end of large chunk decodes linearly and delivers valid lines before it", () => {
  const original = TextDecoder.prototype.decode
  let decodedBytes = 0
  TextDecoder.prototype.decode = function (view, opts) {
    decodedBytes += view?.byteLength ?? 0
    return original.call(this, view, opts)
  }
  try {
    const lines = 10_000
    const parts = Array.from({ length: lines }, (_, i) =>
      ENC.encode(`{"stream":"s","sequence":${i + 1},"data":"${"y".repeat(50)}"}\n`),
    )
    const badChunk = new Uint8Array(Buffer.concat([...parts, Uint8Array.of(0xff, 10)]))

    // ChatNdjsonDecoder
    decodedBytes = 0
    let seen = 0
    assert.throws(() => new ChatNdjsonDecoder().pushEach(badChunk, () => { seen++ }), { code: "INVALID_UTF8" })
    assert.equal(seen, lines)
    assert.ok(decodedBytes / badChunk.byteLength < 1.2, `decoder passes too high: ${decodedBytes / badChunk.byteLength}`)

    // FrameScanner
    decodedBytes = 0
    let scanned = 0
    const sc = new FrameScanner()
    sc.enqueue(badChunk)
    assert.throws(() => { while (sc.next()) scanned++ }, { code: "INVALID_UTF8" })
    assert.equal(scanned, lines)
    assert.ok(decodedBytes / badChunk.byteLength < 1.2, `scanner passes too high: ${decodedBytes / badChunk.byteLength}`)
  } finally {
    TextDecoder.prototype.decode = original
  }
})

test("R19 wrong chunk types throw fatal INVALID_CHUNK without leaking content; cross-realm Uint8Array works", async () => {
  const secret = "SECRET_PAYLOAD_999"
  const badInputs = [
    [secret, "string"],
    [new ArrayBuffer(8), "ArrayBuffer"],
    [new DataView(new ArrayBuffer(8)), "DataView"],
    [new Uint16Array(4), "Uint16Array"],
    [null, "null"],
    [{ secret }, "object"],
  ]
  for (const [val, label] of badInputs) {
    for (const Target of [ChatNdjsonDecoder, FrameScanner]) {
      const inst = new Target()
      assert.throws(
        () => inst.enqueue(val),
        (err) => {
          assert.ok(err instanceof ChatProtocolError)
          assert.equal(err.code, "INVALID_CHUNK")
          assert.ok(err.message.includes(label), `expected type ${label} in: ${err.message}`)
          assert.ok(!err.message.includes(secret), "error message must never include content")
          assert.equal(classifyStreamError(err).kind, "protocol")
          return true
        },
      )
    }
  }

  // Failed decoder still reports DECODER_FAILED before INVALID_CHUNK
  for (const Target of [ChatNdjsonDecoder, FrameScanner]) {
    const inst = new Target()
    inst.enqueue(Uint8Array.of(0xff, 10))
    assert.throws(() => (Target === ChatNdjsonDecoder ? inst.nextLine() : inst.next()), { code: "INVALID_UTF8" })
    assert.throws(() => inst.enqueue("bad"), { code: "DECODER_FAILED" })
  }

  // Cross-realm Uint8Array works
  const foreign = vm.runInNewContext("new Uint8Array(arr)", {
    arr: Array.from(ENC.encode('{"stream":"s","sequence":1,"data":"ok"}\n')),
  })
  assert.equal(foreign instanceof Uint8Array, false)
  const sc = new FrameScanner()
  sc.enqueue(foreign)
  assert.equal(sc.next(), true)
  assert.equal(sc.data, "ok")

  // SSE bytes directly into readResumableFrames fail once with INVALID_JSON (no reconnect loop)
  let connects = 0
  const sseBytes = ENC.encode('id: 1\ndata: {"stream":"s","sequence":1,"data":"ok"}\n\n')
  await assert.rejects(async () => {
    for await (const { ack } of readResumableFrames(
      async function* () { connects++; yield sseBytes },
      { cursor: { stream: "s", afterSequence: 0 }, parse: String },
    )) ack()
  }, { code: "INVALID_JSON" })
  assert.equal(connects, 1)
})

test("R20 detach() isolates unread bytes when the caller reuses a pooled read buffer", () => {
  const cases = [
    ["ASCII window", "hello world"],
    ["CJK window", "模型正在继续回答"],
  ]
  for (const [label, payload] of cases) {
    const pool = new Uint8Array(4096)
    const lines = Array.from({ length: 12 }, (_, i) =>
      `{"stream":"s","sequence":${i + 1},"data":"${payload}-${i}"}\n`,
    )
    const part1 = ENC.encode(lines.slice(0, 6).join("") + lines[6].slice(0, 14))
    const part2 = ENC.encode(lines[6].slice(14) + lines.slice(7).join(""))

    for (const Target of [ChatNdjsonDecoder, FrameScanner]) {
      const inst = new Target()
      // Empty detach is a no-op
      inst.detach()
      assert.equal(inst.bufferedBytes, 0)

      pool.set(part1)
      inst.enqueue(pool.subarray(0, part1.byteLength))

      const got = []
      // Read 2 items, leaving unread lines inside the active window + trailing partial bytes
      for (let i = 0; i < 2; i++) {
        if (Target === ChatNdjsonDecoder) got.push(JSON.parse(inst.nextLine()).sequence)
        else { assert.equal(inst.next(), true); got.push(inst.sequence) }
      }

      const decodedBefore = inst.decodedBytes
      const bufferedBefore = inst.bufferedBytes
      inst.detach()
      assert.equal(inst.decodedBytes, decodedBefore, `${label} decodedBytes changed on detach`)
      assert.equal(inst.bufferedBytes, bufferedBefore, `${label} bufferedBytes changed on detach`)

      // Overwrite the caller's pooled buffer completely
      pool.fill(0x58)

      // Drain remaining complete lines from detached copy
      while (true) {
        if (Target === ChatNdjsonDecoder) {
          const l = inst.nextLine()
          if (l === undefined) break
          got.push(JSON.parse(l).sequence)
        } else {
          if (!inst.next()) break
          got.push(inst.sequence)
        }
      }

      // Reuse the same pool for part2
      pool.set(part2)
      inst.enqueue(pool.subarray(0, part2.byteLength))
      inst.detach()
      pool.fill(0x59)
      while (true) {
        if (Target === ChatNdjsonDecoder) {
          const l = inst.nextLine()
          if (l === undefined) break
          got.push(JSON.parse(l).sequence)
        } else {
          if (!inst.next()) break
          got.push(inst.sequence)
        }
      }

      assert.deepEqual(got, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], `${label} ${Target.name}`)
    }
  }

  // Multi-window (> 16 KiB) Node Buffer pool reuse: Buffer.prototype.slice returns a view, so detach() must copy into standalone memory.
  const line = (n, d) => `{"stream":"s","sequence":${n},"data":"${d}"}\n`
  const good = Buffer.from(Array.from({ length: 400 }, (_, i) => line(i + 1, "good-" + "g".repeat(45))).join(""))
  const evil = Buffer.from(Array.from({ length: 400 }, (_, i) => line(i + 1, "EVIL-" + "e".repeat(45))).join(""))
  for (const makePool of [(n) => new Uint8Array(n), (n) => Buffer.alloc(n)]) {
    for (const Target of [ChatNdjsonDecoder, FrameScanner]) {
      const pool = makePool(65536)
      pool.set(good)
      const inst = new Target()
      inst.enqueue(pool.subarray(0, good.byteLength))
      const readOne = () => {
        if (Target === FrameScanner) return inst.next() ? inst.data : undefined
        const l = inst.nextLine()
        return l === undefined ? undefined : JSON.parse(l).data
      }
      const got = [readOne()]
      inst.detach()
      pool.set(evil)
      for (let d; (d = readOne()) !== undefined;) got.push(d)
      assert.equal(got.length, 400, `${Target.name} with ${pool.constructor.name}`)
      assert.equal(got.filter((d) => !d.startsWith("good-")).length, 0, `${Target.name} leaked reused ${pool.constructor.name}`)
    }
  }
})

// --- 4. Typed events (src/events.ts) ---

test("scanner: the last line of a window is checked in its own chunk while another chunk waits", () => {
  const object = (sequence) => `{"stream":"s","sequence":${sequence},"data":{"n":${sequence}}}\n`
  // Another name on the last line: a predicted name would check the window one line earlier.
  const text = (sequence, value) => `{"stream":"t","sequence":${sequence},"data":"${value}"}\n`
  const next = [text(4, "short"), text(4, "tab\there"), text(4, "a longer line after it ".repeat(40))]
  for (const last of [text(3, "plain"), text(3, "tab\there"), text(3, "back\\\\slash")]) {
    for (const waiting of next) {
      const first = object(1) + object(2) + last
      compareLockstep([[ENC.encode(first), ENC.encode(waiting)]], JSON.stringify([last, waiting.slice(0, 60)]))
    }
  }
})

test("events: all 12 built-in types validate, reject missing/bad fields without leaking values, and pass unknown types through", () => {
  const validEvents = [
    { type: "text.delta", id: "m1", text: "hello", task: "t1", parent: "p0", at: 1700000000000 },
    { type: "structured.delta", id: "s1", delta: { a: 1 } },
    { type: "structured.delta", id: "s2", delta: null },
    { type: "progress", id: "pr1", done: 3, total: 10, label: "indexing" },
    { type: "tool", id: "tc1", phase: "started", name: "search", value: { q: "x" } },
    { type: "tool", id: "tc2", phase: "input" },
    { type: "tool", id: "tc3", phase: "output", value: [1, 2] },
    { type: "tool", id: "tc4", phase: "finished" },
    { type: "tool", id: "tc5", phase: "failed" },
    { type: "task", id: "tk1", phase: "submitted" },
    { type: "task", id: "tk2", phase: "working", label: "running" },
    { type: "task", id: "tk3", phase: "input-required" },
    { type: "task", id: "tk4", phase: "completed" },
    { type: "task", id: "tk5", phase: "failed" },
    { type: "task", id: "tk6", phase: "cancelled" },
    { type: "result.partial", id: "r1", value: { rows: 10 } },
    { type: "result.final", id: "r2", value: "done" },
    { type: "checkpoint", id: "cp1", through: 42, ref: "snap-1" },
    { type: "attachment", id: "a1", href: "https://example.invalid/f.png", mediaType: "image/png", bytes: 1024, digest: "sha256:abc" },
    { type: "ui.patch", surface: "main", ops: [{ op: "replace", path: "/title", value: "ok" }], baseRevision: 7, author: "agent" },
    { type: "cancel", target: "tk1", reason: "user requested" },
    { type: "error", code: "RATE_LIMIT", message: "try again", retryable: true, retryAfterMs: 5000 },
  ]

  for (const ev of validEvents) {
    const out = parseEvent(ev)
    assert.equal(out, ev, "parseEvent must return the same object reference without copying")
    assert.equal(isKnownEvent(out), true)
  }

  // Extra fields on known event pass through unchanged
  const withExtra = { type: "progress", id: "p1", done: 1, customMeta: { x: 9 } }
  assert.equal(parseEvent(withExtra), withExtra)
  assert.equal(withExtra.customMeta.x, 9)

  // Missing required fields throw TypeError naming the type and field, never the value
  const missingChecks = [
    [{ type: "text.delta", text: "hi" }, "id"],
    [{ type: "text.delta", id: "1" }, "text"],
    [{ type: "structured.delta", delta: 1 }, "id"],
    [{ type: "structured.delta", id: "1" }, "delta"],
    [{ type: "progress", id: "1" }, "done"],
    [{ type: "progress", done: 1 }, "id"],
    [{ type: "tool", id: "1" }, "phase"],
    [{ type: "tool", phase: "started" }, "id"],
    [{ type: "task", id: "1" }, "phase"],
    [{ type: "task", phase: "working" }, "id"],
    [{ type: "result.partial", value: 1 }, "id"],
    [{ type: "result.partial", id: "1" }, "value"],
    [{ type: "result.final", value: 1 }, "id"],
    [{ type: "result.final", id: "1" }, "value"],
    [{ type: "checkpoint", through: 1 }, "id"],
    [{ type: "checkpoint", id: "1" }, "through"],
    [{ type: "attachment", href: "u", mediaType: "m" }, "id"],
    [{ type: "attachment", id: "1", mediaType: "m" }, "href"],
    [{ type: "attachment", id: "1", href: "u" }, "mediaType"],
    [{ type: "ui.patch", ops: [] }, "surface"],
    [{ type: "ui.patch", surface: "s" }, "ops"],
    [{ type: "cancel" }, "target"],
    [{ type: "error", message: "m", retryable: true }, "code"],
    [{ type: "error", code: "c", retryable: true }, "message"],
    [{ type: "error", code: "c", message: "m" }, "retryable"],
  ]
  for (const [bad, field] of missingChecks) {
    assert.throws(
      () => parseEvent(bad),
      (err) => err instanceof TypeError && err.message.includes(`"${bad.type}"`) && err.message.includes(`"${field}"`),
    )
  }

  // Exact error message format & secret non-leakage
  assert.throws(
    () => parseEvent({ type: "progress", id: "p1", done: "SECRET_VALUE" }),
    (err) => {
      assert.ok(err instanceof TypeError)
      assert.equal(err.message, 'Event "progress" needs a number in "done".')
      assert.ok(!err.message.includes("SECRET_VALUE"))
      return true
    },
  )

  // Invalid optional & EventBase fields
  assert.throws(() => parseEvent({ type: "progress", id: "p1", done: 1, total: "bad" }), TypeError)
  assert.throws(() => parseEvent({ type: "progress", id: "p1", done: NaN }), TypeError)
  assert.throws(() => parseEvent({ type: "progress", id: "p1", done: 1, at: Infinity }), TypeError)
  assert.throws(() => parseEvent({ type: "progress", id: "p1", done: 1, task: 42 }), TypeError)
  assert.throws(() => parseEvent({ type: "tool", id: "t1", phase: "invalid-phase" }), TypeError)
  assert.throws(() => parseEvent({ type: "task", id: "t1", phase: "invalid-phase" }), TypeError)
  assert.throws(() => parseEvent({ type: "ui.patch", surface: "s", ops: "not-array" }), TypeError)
  assert.throws(() => parseEvent(null), TypeError)
  assert.throws(() => parseEvent([]), TypeError)
  assert.throws(() => parseEvent({ type: "" }), TypeError)
  assert.throws(() => parseEvent({}), TypeError)

  // Unknown types (including Object.prototype keys) pass through unchanged
  for (const unk of [
    { type: "custom.metric", score: 0.99 },
    { type: "toString", value: 1 },
    { type: "constructor", value: 2 },
  ]) {
    const out = parseEvent(unk)
    assert.equal(out, unk)
    assert.equal(isKnownEvent(out), false)
  }

  // Old consumer with identity parse receives typed event in frame.data
  const bytes = encode({ stream: "s", sequence: 1, data: validEvents[0] })
  const received = []
  const r = reader({ stream: "s", afterSequence: 0 }, (v) => v)
  r.push(bytes, (f) => { received.push(f) })
  assert.deepEqual(received[0].data, validEvents[0])
})

// --- 5. Transport adapters (src/adapters.ts) ---

test("adapters: fetchFrames classifies every HTTP status class over a real loopback server (R16)", async () => {
  let mode = "ndjson"
  let hits = 0
  const server = createServer((req, res) => {
    hits++
    if (mode === "ndjson") {
      res.writeHead(200, { "content-type": "application/x-ndjson" })
      res.end(encode({ stream: "s", sequence: 1, data: "ok" }))
    } else if (mode === "sse") {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8" })
      res.end('id: 1\ndata: {"stream":"s","sequence":1,"data":"from-sse"}\n\n')
    } else if (mode === "204") {
      res.writeHead(204).end()
    } else if (mode === "200-html") {
      res.writeHead(200, { "content-type": "text/html" }).end("<html>SECRET_BODY</html>")
    } else if (mode === "503-then-200") {
      if (hits === 1) {
        res.writeHead(503, { "retry-after": "2" }).end("SECRET_BODY")
      } else {
        res.writeHead(200, { "content-type": "application/x-ndjson" })
        res.end(encode({ stream: "s", sequence: 1, data: "recovered" }))
      }
    } else if (mode === "429-seconds") {
      res.writeHead(429, { "retry-after": "7" }).end("SECRET_BODY")
    } else if (mode === "429-date") {
      const future = new Date(Date.now() + 10_000).toUTCString()
      res.writeHead(429, { "retry-after": future }).end("SECRET_BODY")
    } else if (mode === "408" || mode === "425" || mode === "500") {
      res.writeHead(Number(mode)).end("SECRET_BODY")
    } else if (mode === "410-notice") {
      res.writeHead(410, { "content-type": "application/json" }).end(
        JSON.stringify({ stream: "s", notice: "expired", reason: "evicted", requested: 3, earliest: 10, latest: 20, epoch: "r2" }),
      )
    } else if (mode === "409-empty") {
      res.writeHead(409).end("")
    } else if (mode === "410-huge") {
      res.writeHead(410).end("x".repeat(64_000))
    } else if (mode === "403") {
      res.writeHead(403).end("SECRET_BODY")
    } else if (mode === "404") {
      res.writeHead(404).end("SECRET_BODY")
    }
  })
  await new Promise((r) => server.listen(0, "127.0.0.1", r))
  const base = `http://127.0.0.1:${server.address().port}`
  const connect = fetchFrames({
    request: (cursor) => ({ url: `${base}/stream?after=${cursor.afterSequence}&token=TOPSECRET` }),
  })
  const cur = { stream: "s", afterSequence: 0 }

  try {
    // 200 NDJSON
    mode = "ndjson"
    const got1 = []
    for await (const { frame, ack } of readFrames(await connect(cur), { cursor: cur, parse: String })) {
      got1.push(frame.data)
      ack()
    }
    assert.deepEqual(got1, ["ok"])

    // 200 SSE
    mode = "sse"
    const gotSse = []
    for await (const { frame, ack } of readFrames(await connect(cur), { cursor: cur, parse: String })) {
      gotSse.push(frame.data)
      ack()
    }
    assert.deepEqual(gotSse, ["from-sse"])

    // 204 empty
    mode = "204"
    const got204 = []
    for await (const { frame, ack } of readFrames(await connect(cur), { cursor: cur, parse: String })) {
      got204.push(frame.data)
      ack()
    }
    assert.deepEqual(got204, [])

    // 200 text/html -> StreamInterruptedError HTTP_STATUS
    mode = "200-html"
    await assert.rejects(() => connect(cur), (err) => {
      assert.ok(err instanceof StreamInterruptedError)
      assert.equal(err.code, "HTTP_STATUS")
      assert.ok(err.message.includes("200"))
      assert.ok(!err.message.includes("SECRET_BODY") && !err.message.includes("TOPSECRET"))
      return true
    })

    // 503 then 200 recovers through readResumableFrames
    mode = "503-then-200"
    hits = 0
    const recovered = []
    for await (const { frame, ack } of readResumableFrames(connect, { cursor: cur, parse: String, maxReconnects: 3 })) {
      recovered.push(frame.data)
      ack()
    }
    assert.deepEqual(recovered, ["recovered"])
    assert.equal(hits, 2)

    // 429 Retry-After seconds and HTTP-date
    mode = "429-seconds"
    await assert.rejects(() => connect(cur), (err) => {
      assert.ok(err instanceof StreamInterruptedError)
      assert.equal(err.code, "HTTP_STATUS")
      assert.equal(err.retryAfterMs, 7000)
      assert.ok(!err.message.includes("SECRET_BODY") && !err.message.includes("TOPSECRET"))
      return true
    })

    mode = "429-date"
    await assert.rejects(() => connect(cur), (err) => {
      assert.ok(err instanceof StreamInterruptedError)
      assert.equal(err.code, "HTTP_STATUS")
      assert.ok(typeof err.retryAfterMs === "number" && err.retryAfterMs > 0 && err.retryAfterMs <= 12_000)
      return true
    })

    // 408, 425, 500 -> StreamInterruptedError
    for (const st of ["408", "425", "500"]) {
      mode = st
      await assert.rejects(() => connect(cur), (err) => {
        assert.ok(err instanceof StreamInterruptedError)
        assert.equal(err.code, "HTTP_STATUS")
        assert.ok(err.message.includes(st))
        return true
      })
    }

    // 410 with JSON notice
    mode = "410-notice"
    await assert.rejects(() => connect({ stream: "s", afterSequence: 3 }), (err) => {
      assert.ok(err instanceof ReplayWindowExpiredError)
      assert.equal(err.requestedAfterSequence, 3)
      assert.equal(err.earliestSequence, 10)
      assert.equal(err.latestSequence, 20)
      assert.equal(err.reason, "evicted")
      assert.equal(err.epoch, "r2")
      return true
    })

    // 409 empty body & 410 huge non-JSON body fall back to cursor and zeros
    for (const m of ["409-empty", "410-huge"]) {
      mode = m
      await assert.rejects(() => connect({ stream: "s", afterSequence: 7 }), (err) => {
        assert.ok(err instanceof ReplayWindowExpiredError)
        assert.equal(err.requestedAfterSequence, 7)
        assert.equal(err.earliestSequence, 0)
        assert.equal(err.latestSequence, 0)
        return true
      })
    }

    // 403 / 404 -> fatal REQUEST_REJECTED, never retried
    for (const st of ["403", "404"]) {
      mode = st
      hits = 0
      await assert.rejects(async () => {
        for await (const { ack } of readResumableFrames(connect, { cursor: cur, parse: String, maxReconnects: 3 })) ack()
      }, (err) => {
        assert.ok(err instanceof ChatProtocolError)
        assert.equal(err.code, "REQUEST_REJECTED")
        assert.ok(err.message.includes(st))
        assert.ok(!err.message.includes("SECRET_BODY") && !err.message.includes("TOPSECRET"))
        return true
      })
      assert.equal(hits, 1)
    }
  } finally {
    server.close()
    server.closeAllConnections()
  }
})

test("adapters: fromReadableStream works without Symbol.asyncIterator and cancels on early return", async () => {
  let cancelled = false
  const stream = new ReadableStream({
    start(controller) {
      controller.enqueue(encode({ stream: "s", sequence: 1, data: "one" }))
      controller.enqueue(encode({ stream: "s", sequence: 2, data: "two" }))
    },
    cancel() {
      cancelled = true
    },
  })
  // Simulate an engine without ReadableStream async iteration
  const wrapped = { getReader: () => stream.getReader() }
  const got = []
  for await (const { frame, ack } of readFrames(fromReadableStream(wrapped), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: String,
  })) {
    got.push(frame.data)
    ack()
    break
  }
  assert.deepEqual(got, ["one"])
  assert.equal(cancelled, true)
})

test("adapters: fromMessages works with real MessageChannel across string, ArrayBuffer, view, and Blob", async () => {
  const { port1, port2 } = new MessageChannel()
  const src = fromMessages(port1)
  port2.postMessage('{"stream":"s","sequence":1,"data":"str"}') // no trailing LF
  port2.postMessage(encode({ stream: "s", sequence: 2, data: "ab" }).buffer)
  port2.postMessage(new DataView(encode({ stream: "s", sequence: 3, data: "dv" }).buffer))
  port2.postMessage(new Blob(['{"stream":"s","sequence":4,"data":"blob"}']))
  port2.postMessage('{"stream":"s","sequence":5,"data":"after-blob"}\n')
  port2.close()

  const got = []
  for await (const { frame, ack } of readFrames(src, {
    cursor: { stream: "s", afterSequence: 0 },
    parse: String,
  })) {
    got.push(frame.data)
    ack()
    if (got.length === 5) break
  }
  assert.deepEqual(got, ["str", "ab", "dv", "blob", "after-blob"])
})

test("adapters: fromMessages handles fake WebSocket overflow, close, error, and abort", async () => {
  function fakeWs() {
    const listeners = new Map()
    return {
      closed: false,
      started: false,
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, new Set())
        listeners.get(type).add(fn)
      },
      removeEventListener(type, fn) {
        listeners.get(type)?.delete(fn)
      },
      start() { this.started = true },
      close() { this.closed = true },
      emit(type, event = {}) {
        for (const fn of [...(listeners.get(type) ?? [])]) fn(event)
      },
      listenerCount(type) { return listeners.get(type)?.size ?? 0 },
    }
  }

  // Overflow closes socket and throws StreamInterruptedError
  const ws1 = fakeWs()
  const src1 = fromMessages(ws1, { maxBufferedBytes: 50 })
  assert.equal(ws1.started, true)
  ws1.emit("message", { data: "x".repeat(40) })
  ws1.emit("message", { data: "y".repeat(40) })
  assert.equal(ws1.closed, true)
  await assert.rejects(async () => { for await (const _ of src1) {} }, StreamInterruptedError)
  assert.equal(ws1.listenerCount("message"), 0)

  // Error event throws StreamInterruptedError and closes socket
  const ws2 = fakeWs()
  const src2 = fromMessages(ws2)
  ws2.emit("error")
  assert.equal(ws2.closed, true)
  await assert.rejects(async () => { for await (const _ of src2) {} }, StreamInterruptedError)

  // Clean close drains queued message and ends
  const ws3 = fakeWs()
  const src3 = fromMessages(ws3)
  ws3.emit("message", { data: '{"stream":"s","sequence":1,"data":"ok"}' })
  ws3.emit("close")
  const got3 = []
  for await (const { frame, ack } of readFrames(src3, { cursor: { stream: "s", afterSequence: 0 }, parse: String })) {
    got3.push(frame.data)
    ack()
  }
  assert.deepEqual(got3, ["ok"])

  // AbortSignal interrupts and closes
  const ac = new AbortController()
  const ws4 = fakeWs()
  const src4 = fromMessages(ws4, { signal: ac.signal })
  const p = (async () => { for await (const _ of src4) {} })()
  ac.abort()
  await assert.rejects(p)
  assert.equal(ws4.closed, true)
  assert.equal(ws4.listenerCount("message"), 0)
})

test("adapters: fromSse and toSse round-trip corpus at random splits and handle CR, LF, CRLF, multi-data, BOM, comments", async () => {
  const rand = makePrng(0x55e2026)
  const rawNdjson = new Uint8Array(
    Buffer.concat([
      encode({ stream: "s", sequence: 1, data: "hello" }),
      ENC.encode("\n"), // heartbeat
      encode({ stream: "s", sequence: 2, cursor: 5, epoch: "r1", data: "中文🚀" }),
      encode({ stream: "s", sequence: 3, end: "completed", data: { type: "progress", id: "p1", done: 10 } }),
    ]),
  )

  async function* randomSplit(bytes) {
    let off = 0
    while (off < bytes.byteLength) {
      const n = Math.min(bytes.byteLength - off, 1 + Math.floor(rand() * 17))
      yield bytes.subarray(off, off + n)
      off += n
    }
  }

  // Round-trip: NDJSON -> toSse -> random splits -> fromSse -> compare frames & heartbeats
  const sseChunks = []
  for await (const ch of toSse(randomSplit(rawNdjson))) sseChunks.push(ch)
  const sseBytes = new Uint8Array(Buffer.concat(sseChunks))
  const sseText = DEC.decode(sseBytes)
  assert.ok(sseText.includes("id: 1\n"))
  assert.ok(sseText.includes(":\n\n"))

  const backChunks = []
  for await (const ch of fromSse(randomSplit(sseBytes))) backChunks.push(ch)
  const backBytes = new Uint8Array(Buffer.concat(backChunks))
  assert.deepEqual(backBytes, rawNdjson)

  // CR, CRLF (split across chunks), BOM, multi-line data:, comment lines, mismatched id: ignored
  const exoticSse = ENC.encode(
    "\uFEFF" +
      ": keepalive\r\n\r\n" +
      "id: 999\r" +
      'data: {"stream":"s",\r' +
      'data: "sequence":1,\r\n' +
      'data: "data":"multi"}\r\n' +
      "\r\n" +
      "event: custom\n" +
      'data: {"stream":"s","sequence":2,"data":"second"}\n\n',
  )
  // Feed 1 byte at a time so every CRLF is split between \r and \n!
  async function* oneByOne(bytes) {
    for (const b of bytes) yield Uint8Array.of(b)
  }
  const got = []
  for await (const { frame, ack } of readFrames(fromSse(oneByOne(exoticSse)), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: String,
  })) {
    got.push([frame.sequence, frame.data])
    ack()
  }
  assert.deepEqual(got, [[1, "multi"], [2, "second"]])

  // maxBytes enforced on SSE
  await assert.rejects(async () => {
    for await (const _ of fromSse(oneByOne(exoticSse), { maxBytes: 12 })) {}
  }, { code: "FRAME_BYTE_LIMIT" })
})

test("adapters: fromFrames encodes sync and async iterables and closes generator on early return", async () => {
  let closed = false
  function* gen() {
    try {
      yield { stream: "s", sequence: 1, data: "a" }
      yield { stream: "s", sequence: 2, epoch: "r1", end: "completed", data: "b" }
      yield { stream: "s", sequence: 3, data: "c" }
    } finally {
      closed = true
    }
  }
  const seen = []
  for await (const { frame, ack } of readFrames(fromFrames(gen()), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: String,
  })) {
    seen.push([frame.sequence, frame.data])
    ack()
    if (seen.length === 2) break
  }
  assert.deepEqual(seen, [[1, "a"], [2, "b"]])
  assert.equal(closed, true)

  async function* asyncGen() {
    yield { stream: "s", sequence: 1, data: 10 }
    yield { stream: "s", sequence: 2, data: 20 }
  }
  const asyncSeen = []
  for await (const { frame, ack } of readFrames(fromFrames(asyncGen()), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: Number,
  })) {
    asyncSeen.push(frame.data)
    ack()
  }
  assert.deepEqual(asyncSeen, [10, 20])
})

test("adapters regression: fromMessages treats unclean and abnormal WebSocket close as STREAM_INCOMPLETE after draining queued frames", async () => {
  const opts = { cursor: { stream: "s", afterSequence: 0 }, parse: String }

  // Unclean close (code 1006, wasClean: false) without an error event
  const t1 = new EventTarget()
  t1.close = () => {}
  const src1 = fromMessages(t1)
  t1.dispatchEvent(new MessageEvent("message", { data: '{"stream":"s","sequence":1,"data":"first"}' }))
  t1.dispatchEvent(Object.assign(new Event("close"), { code: 1006, wasClean: false, reason: "" }))
  const got1 = []
  await assert.rejects(async () => {
    for await (const { frame, ack } of readFrames(src1, opts)) {
      got1.push(frame.data)
      ack()
    }
  }, (err) => err instanceof StreamInterruptedError && err.code === "STREAM_INCOMPLETE")
  assert.deepEqual(got1, ["first"])

  // readResumableFrames reconnects on close 1006 wasClean: false
  let connects = 0
  const recovered = []
  for await (const { frame, ack } of readResumableFrames(
    () => {
      connects++
      const t = new EventTarget()
      t.close = () => {}
      const s = fromMessages(t)
      if (connects === 1) {
        t.dispatchEvent(new MessageEvent("message", { data: '{"stream":"s","sequence":1,"data":"part1"}' }))
        t.dispatchEvent(Object.assign(new Event("close"), { code: 1006, wasClean: false }))
      } else {
        t.dispatchEvent(new MessageEvent("message", { data: '{"stream":"s","sequence":2,"data":"part2"}' }))
        t.dispatchEvent(Object.assign(new Event("close"), { code: 1000, wasClean: true }))
      }
      return s
    },
    { cursor: { stream: "s", afterSequence: 0 }, parse: String, maxReconnects: 2 },
  )) {
    recovered.push(frame.data)
    ack()
  }
  assert.equal(connects, 2)
  assert.deepEqual(recovered, ["part1", "part2"])

  // Abnormal clean-flag close codes (1011 internal error, 1012 restart) raise STREAM_INCOMPLETE
  for (const code of [1001, 1011, 1012, 1013]) {
    const t = new EventTarget()
    t.close = () => {}
    const s = fromMessages(t)
    t.dispatchEvent(new MessageEvent("message", { data: '{"stream":"s","sequence":1,"data":"queued"}' }))
    t.dispatchEvent(Object.assign(new Event("close"), { code, wasClean: true }))
    const seen = []
    await assert.rejects(async () => {
      for await (const { frame, ack } of readFrames(s, opts)) {
        seen.push(frame.data)
        ack()
      }
    }, { code: "STREAM_INCOMPLETE" })
    assert.deepEqual(seen, ["queued"])
  }

  // Normal close codes (1000, 1005) end cleanly
  for (const code of [1000, 1005]) {
    const t = new EventTarget()
    t.close = () => {}
    const s = fromMessages(t)
    t.dispatchEvent(new MessageEvent("message", { data: '{"stream":"s","sequence":1,"data":"done"}' }))
    t.dispatchEvent(Object.assign(new Event("close"), { code, wasClean: true }))
    const seen = []
    for await (const { frame, ack } of readFrames(s, opts)) {
      seen.push(frame.data)
      ack()
    }
    assert.deepEqual(seen, ["done"])
  }
})

test("adapters regression: return() closes sources immediately before first read, while waiting, and on readFrames abort", async () => {
  const wait = (ms) => new Promise((r) => setTimeout(r, ms))
  function makePort() {
    const listeners = new Map()
    return {
      closed: false,
      addEventListener(t, f) { listeners.set(t, f) },
      removeEventListener(t) { listeners.delete(t) },
      close() { this.closed = true },
      get count() { return listeners.size },
    }
  }
  function makeStream() {
    const state = { cancelled: false }
    state.stream = new ReadableStream({ cancel() { state.cancelled = true } })
    return state
  }

  const cases = [
    ["fromMessages", () => { const p = makePort(); return [fromMessages(p), () => p.closed && p.count === 0] }],
    ["fromReadableStream", () => { const s = makeStream(); return [fromReadableStream(s.stream), () => s.cancelled] }],
    ["fromSse(fromReadableStream)", () => { const s = makeStream(); return [fromSse(fromReadableStream(s.stream)), () => s.cancelled] }],
    ["fromSse(fromMessages)", () => { const p = makePort(); return [fromSse(fromMessages(p)), () => p.closed && p.count === 0] }],
    ["toSse(fromReadableStream)", () => { const s = makeStream(); return [toSse(fromReadableStream(s.stream)), () => s.cancelled] }],
  ]

  for (const [name, make] of cases) {
    // Before first read
    {
      const [src, isClosed] = make()
      const it = src[Symbol.asyncIterator]()
      const settled = await Promise.race([it.return().then(() => true), wait(250).then(() => false)])
      assert.equal(settled, true, `${name}: return() before first read hung`)
      assert.equal(isClosed(), true, `${name}: return() before first read did not close source`)
    }
    // While next() is waiting
    {
      const [src, isClosed] = make()
      const it = src[Symbol.asyncIterator]()
      const pendingNext = it.next()
      await wait(10)
      const settled = await Promise.race([it.return().then(() => true), wait(250).then(() => false)])
      assert.equal(settled, true, `${name}: return() while waiting hung`)
      assert.equal(isClosed(), true, `${name}: return() while waiting did not close source`)
      const nextStep = await Promise.race([pendingNext, wait(250).then(() => null)])
      assert.deepEqual(nextStep, { value: undefined, done: true }, `${name}: pending next() did not settle`)
    }
    // On readFrames AbortSignal abort
    if (!name.startsWith("toSse")) {
      const [src, isClosed] = make()
      const ac = new AbortController()
      const task = (async () => {
        for await (const _ of readFrames(src, { cursor: { stream: "s", afterSequence: 0 }, parse: (v) => v, signal: ac.signal })) {}
      })().catch(() => {})
      await wait(10)
      ac.abort()
      await task
      await wait(20)
      assert.equal(isClosed(), true, `${name}: readFrames abort did not close source`)
    }
  }
})

test("adapters regression: fromMessages bounds memory under tiny message and Blob floods", async () => {
  // Tiny empty string messages coalesce into slabs and overflow past maxBufferedBytes
  let onMsg
  const port = {
    closed: false,
    addEventListener(t, f) { if (t === "message") onMsg = f },
    removeEventListener() {},
    close() { this.closed = true },
  }
  const limit = 32768
  const src = fromMessages(port, { maxBufferedBytes: limit })
  for (let i = 0; i < limit; i++) onMsg({ data: "" })
  assert.equal(port.closed, false)
  onMsg({ data: "" })
  assert.equal(port.closed, true)
  await assert.rejects(async () => { for await (const _ of src) {} }, { code: "STREAM_INCOMPLETE" })

  // Empty Blob messages charge per-item overhead so they cannot exhaust memory
  let onBlob
  const blobPort = {
    closed: false,
    addEventListener(t, f) { if (t === "message") onBlob = f },
    removeEventListener() {},
    close() { this.closed = true },
  }
  const blobSrc = fromMessages(blobPort, { maxBufferedBytes: 4096 })
  let accepted = 0
  while (!blobPort.closed && accepted < 4096) {
    onBlob({ data: new Blob([""]) })
    accepted++
  }
  assert.equal(blobPort.closed, true)
  assert.ok(accepted < 32, `expected Blob flood to trip limit well under 32 items, got ${accepted}`)
  await assert.rejects(async () => { for await (const _ of blobSrc) {} }, { code: "STREAM_INCOMPLETE" })
})

test("adapters regression: fromSse rejects truncated events at EOF, preserves CRLF across empty chunks, allows prefix on maxBytes, and toSse sanitizes internal CR", async () => {
  async function* one(b) { yield b }

  // 1. Every byte cut of a 3-event SSE body never silently drops an event that started
  const wire = Buffer.concat([1, 2, 3].map((n) => encode({ stream: "s", sequence: n, data: "d" + n })))
  const sseChunks = []
  for await (const ch of toSse(one(wire))) sseChunks.push(ch)
  const sse = Buffer.concat(sseChunks)
  const starts = []
  for (let i = sse.indexOf('{"stream"'); i >= 0; i = sse.indexOf('{"stream"', i + 1)) starts.push(i + 8)
  for (let cut = 1; cut < sse.length; cut++) {
    let n = 0
    let end = "clean"
    try {
      for await (const { ack } of readFrames(fromSse(one(sse.subarray(0, cut))), {
        cursor: { stream: "s", afterSequence: 0 },
        parse: String,
      })) {
        n++
        ack()
      }
    } catch (e) {
      end = e.code ?? e.name
    }
    const begun = starts.filter((s) => s < cut).length
    assert.ok(!(end === "clean" && n < begun), `silent drop at cut ${cut}: got ${n} of ${begun}`)
  }

  // Invalid UTF-8 in a truncated final line still reports INVALID_UTF8
  await assert.rejects(async () => {
    for await (const _ of fromSse(one(Uint8Array.of(0x64, 0x61, 0x74, 0x61, 0x3a, 0xff)))) {}
  }, { code: "INVALID_UTF8" })

  // 2. Empty chunk between CR and LF does not split CRLF into two newlines
  async function* splitWithEmpty() {
    yield ENC.encode('data: {"stream":"s",\r')
    yield new Uint8Array(0)
    yield ENC.encode('\ndata: "sequence":1,"data":"ok"}\r\n\r\n')
  }
  const gotCrLf = []
  for await (const { frame, ack } of readFrames(fromSse(splitWithEmpty()), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: String,
  })) {
    gotCrLf.push(frame.data)
    ack()
  }
  assert.deepEqual(gotCrLf, ["ok"])

  // 3. Frame of exactly maxBytes round-trips through toSse -> fromSse (with and without BOM); maxBytes + 1 fails
  const max = 200
  const baseLen = encode({ stream: "s", sequence: 1, data: "" }).byteLength - 1
  const exactFrame = encode({ stream: "s", sequence: 1, data: "x".repeat(max - baseLen) })
  const overFrame = encode({ stream: "s", sequence: 1, data: "x".repeat(max - baseLen + 1) })
  const readCount = async (src) => {
    let c = 0
    for await (const { ack } of readFrames(src, { cursor: { stream: "s", afterSequence: 0 }, parse: String, maxBytes: max })) {
      c++
      ack()
    }
    return c
  }
  assert.equal(await readCount(fromSse(toSse(one(exactFrame)), { maxBytes: max })), 1)
  const bomExactSse = Buffer.concat([ENC.encode("\uFEFFdata: "), exactFrame, ENC.encode("\n")])
  assert.equal(await readCount(fromSse(one(bomExactSse), { maxBytes: max })), 1)
  await assert.rejects(() => readCount(fromSse(toSse(one(overFrame)), { maxBytes: max })), { code: "FRAME_BYTE_LIMIT" })

  // 4. Legal JSON line with CR between fields survives toSse -> fromSse
  const crJson = ENC.encode('{"stream":"s",\r"sequence":1,"data":1}\n')
  const crGot = []
  for await (const { frame, ack } of readFrames(fromSse(toSse(one(crJson))), {
    cursor: { stream: "s", afterSequence: 0 },
    parse: Number,
  })) {
    crGot.push(frame.data)
    ack()
  }
  assert.deepEqual(crGot, [1])
})

test("adapters regression: a cut at any byte, also inside a character, is an interruption for toSse and fromSse", async () => {
  const wire = Buffer.concat([1, 2].map((n) => encode({ stream: "s", sequence: n, data: `雨🌍${n}` })))
  const first = wire.indexOf(10)
  async function* cutAt(bytes, end) { yield bytes.subarray(0, end) }
  const read = async (source) => {
    const got = []
    try {
      for await (const { frame, ack } of readFrames(source, { cursor: { stream: "s", afterSequence: 0 }, parse: (v) => v })) {
        got.push(frame.sequence)
        ack()
      }
    } catch (error) {
      return { got, code: error.code }
    }
    return { got }
  }
  for (let cut = 0; cut <= wire.length; cut++) {
    // A whole last frame without its LF counts, as it does for the readers.
    const whole = cut === 0 || cut === first || cut === first + 1 || cut >= wire.length - 1
    const expected = { got: cut < first ? [] : cut < wire.length - 1 ? [1] : [1, 2], ...(!whole && { code: "STREAM_INCOMPLETE" }) }
    assert.deepEqual(await read(fromSse(toSse(cutAt(wire, cut)))), expected, `NDJSON cut at ${cut}`)
  }
  const sse = Buffer.concat(await Array.fromAsync(toSse(cutAt(wire, wire.length))))
  const event = sse.indexOf("\n\n") + 2
  for (let cut = 0; cut <= sse.length; cut++) {
    const whole = cut === 0 || cut === event || cut === sse.length
    const expected = { got: cut < event ? [] : cut < sse.length ? [1] : [1, 2], ...(!whole && { code: "STREAM_INCOMPLETE" }) }
    const { got, code } = await read(fromSse(cutAt(sse, cut)))
    // A cut after "id: 1\n" leaves no data, so nothing of the event was there yet.
    const idOnly = sse.subarray(cut < event ? 0 : event, cut).toString().match(/^id: \d\n$/)
    assert.deepEqual({ got, ...(code && { code }) }, idOnly ? { got: expected.got } : expected, `SSE cut at ${cut}`)
  }
  const bad = Buffer.concat([Buffer.from('data: {"a":"'), Buffer.of(0xff)])
  assert.equal((await read(fromSse(cutAt(bad, bad.length)))).code, "INVALID_UTF8")
})

test("adapters regression: bad bytes in a last line without LF are INVALID_UTF8 for toSse, however they are cut", async () => {
  const start = Buffer.from('{"stream":"s","sequence":2,"data":"雨')
  for (const bad of [[0xff, 0xfe], [0xc3, 0x28], [0xed, 0xa0, 0x80], [0xe9, 0x9b, 0x61]]) {
    for (const head of [Buffer.alloc(0), start]) {
      const wire = Buffer.concat([encode({ stream: "s", sequence: 1, data: "🌍" }), head, Buffer.from(bad)])
      for (const size of [1, 3, 7, wire.length]) {
        const source = (async function* () { for (let i = 0; i < wire.length; i += size) yield wire.subarray(i, i + size) })()
        let before = 0
        await assert.rejects(async () => { for await (const _ of toSse(source)) before++ }, { code: "INVALID_UTF8" }, `${bad}, chunks of ${size}`)
        assert.equal(before, 1, "the event before it goes out, also when both share a chunk")
      }
    }
  }
  // The same in the other direction.
  const sse = Buffer.concat([Buffer.from('data: {"stream":"s","sequence":1,"data":1}\n\ndata: "'), Buffer.of(0xff, 10, 10)])
  const iterator = fromSse((async function* () { yield sse })())[Symbol.asyncIterator]()
  assert.equal(DEC.decode((await iterator.next()).value), '{"stream":"s","sequence":1,"data":1}\n')
  await assert.rejects(iterator.next(), { code: "INVALID_UTF8" })
  assert.deepEqual(await iterator.next(), { value: undefined, done: true })
})

test("adapters: no adapter keeps anything of the chunks that it gave away on a long connection", { timeout: 300_000 }, async () => {
  setFlagsFromString("--expose-gc")
  const gc = vm.runInNewContext("gc"), count = 100_000, data = "x".repeat(200)
  const memory = () => { gc(); gc(); const { heapUsed, arrayBuffers } = process.memoryUsage(); return heapUsed + arrayBuffers }
  async function* frames() {
    for (let sequence = 1; sequence <= count; sequence++) {
      // A real source lets other work run.
      if (sequence % 512 === 0) await new Promise((resolve) => setImmediate(resolve))
      yield { stream: "s", sequence, data, ...(sequence === count && { end: "completed" }) }
    }
  }
  const lines = async function* () { for await (const frame of frames()) yield encode(frame) }
  const events = async function* () { for await (const frame of frames()) yield ENC.encode(`data: ${JSON.stringify(frame)}\n\n`) }
  const body = () => {
    const source = lines()
    return new ReadableStream({ async pull(c) { const { done, value } = await source.next(); if (done) c.close(); else c.enqueue(value) } })
  }
  const blobs = async function* () {
    const port = new EventTarget(), source = fromMessages(port)
    const send = () => port.dispatchEvent(Object.assign(new Event("message"), { data: new Blob([data]) }))
    let received = 0
    send()
    for await (const bytes of source) {
      yield bytes
      if (++received === count) return
      send()
    }
  }
  const http = fetchFrames({ request: () => ({ url: "http://host/" }), fetch: async () => new Response(body(), { headers: { "content-type": "application/x-ndjson" } }) })
  const consumer = async function* () {
    for await (const { frame, ack } of readResumableFrames(http, { ...longRunning(), cursor: { stream: "s", afterSequence: 0 }, parse: (v) => v })) { ack(); yield frame }
  }
  const alive = setInterval(() => {}, 1000) // reading a Blob does not keep the process alive
  try {
    for (const [name, open] of Object.entries({
      fromReadableStream: () => fromReadableStream(body()), fetchFrames: consumer, fromSse: () => fromSse(events()), toSse: () => toSse(lines()),
      fromFrames: () => fromFrames(frames()), "fromMessages with Blobs": blobs,
    })) {
      let received = 0, first, last
      for await (const _ of open()) {
        received++
        // The engine takes up to 3 MB once, or takes it and gives it back. So start late and share it by many chunks.
        if (received === count / 5) first = memory()
        if (received === count - 1) last = memory()
      }
      assert.equal(received, count, name)
      const kept = (last - first) / (count * 0.8)
      assert.ok(kept < 100, `${name} keeps ${Math.round(kept)} bytes of each chunk`)
    }
  } finally {
    clearInterval(alive)
  }
})

test("adapters regression: an abort, too many bytes or a bad message end the wait of fromMessages for a Blob that never answers", async () => {
  const cases = {
    abort: [(_, controller) => controller.abort(new Error("stop")), (error) => error.message === "stop"],
    overflow: [(send) => send("x".repeat(200)), { code: "STREAM_INCOMPLETE" }],
    "wrong type": [(send) => send(7), { code: "INVALID_CHUNK" }],
  }
  for (const [name, [act, expected]] of Object.entries(cases)) {
    const port = new EventTarget(), controller = new AbortController()
    const send = (data) => port.dispatchEvent(Object.assign(new Event("message"), { data }))
    const iterator = fromMessages(port, { maxBufferedBytes: 100, signal: controller.signal })[Symbol.asyncIterator]()
    send({ size: 10, arrayBuffer: () => new Promise(() => {}) })
    // The second call waits for a message and must not replace the first one.
    const first = iterator.next(), second = iterator.next()
    await new Promise((resolve) => setImmediate(resolve))
    act(send, controller)
    const late = new Promise((_, reject) => { setTimeout(reject, 5000, new Error(`${name}: next() still waits`)).unref() })
    await assert.rejects(Promise.race([first, late]), expected, name)
    assert.deepEqual(await Promise.race([second, late]), { value: undefined, done: true })
  }
  // The port can end before the abort: what it left behind waits in the queue, or for the bytes of a Blob.
  for (const [type, fields, own] of [["close", { code: 1000, wasClean: true }], ["close", { code: 1006, wasClean: false }, "STREAM_INCOMPLETE"], ["error", {}, "STREAM_INCOMPLETE"]]) {
    for (const waits of [true, false]) {
      const port = new EventTarget(), controller = new AbortController(), name = `${type} ${fields.code}, ${waits ? "Blob" : "queue"}`
      const emit = (type, fields) => port.dispatchEvent(Object.assign(new Event(type), fields))
      const source = fromMessages(port, { signal: controller.signal })[Symbol.asyncIterator]()
      emit("message", { data: "first" })
      emit("message", { data: waits ? { size: 10, arrayBuffer: () => new Promise(() => {}) } : new Uint8Array(9000) })
      emit(type, fields)
      assert.equal(DEC.decode((await source.next()).value), "first\n", "an ending of the port comes after its messages")
      const next = waits ? source.next() : undefined
      await new Promise((resolve) => setImmediate(resolve))
      controller.abort(new Error("stop"))
      const late = new Promise((_, reject) => { setTimeout(reject, 5000, new Error(`${name}: next() still waits`)).unref() })
      await assert.rejects(Promise.race([next ?? source.next(), late]), { message: "stop" }, name)
      assert.deepEqual(await source.next(), { value: undefined, done: true })
      assert.equal(getEventListeners(controller.signal, "abort").length, 0)
    }
    // Without an abort, the port's own ending still comes last, and no listener stays.
    const port = new EventTarget(), controller = new AbortController(), source = fromMessages(port, { signal: controller.signal })[Symbol.asyncIterator]()
    port.dispatchEvent(Object.assign(new Event("message"), { data: "only" }))
    port.dispatchEvent(Object.assign(new Event(type), fields))
    assert.equal(DEC.decode((await source.next()).value), "only\n")
    if (own) await assert.rejects(source.next(), { code: own })
    else assert.deepEqual(await source.next(), { value: undefined, done: true })
    assert.equal(getEventListeners(controller.signal, "abort").length, 0)
  }
  const port = new EventTarget(), iterator = fromMessages(port)[Symbol.asyncIterator]()
  const pulls = [iterator.next(), iterator.next()]
  for (const data of ["a", "b"]) {
    port.dispatchEvent(Object.assign(new Event("message"), { data }))
    await new Promise((resolve) => setImmediate(resolve))
  }
  assert.equal((await Promise.all(pulls)).map(({ value }) => DEC.decode(value)).join(""), "a\nb\n")
})

test("adapters regression: calls of next() that do not wait for each other get their results in the order of the calls", async () => {
  const one = '{"stream":"s","sequence":1,"data":1}\n', two = '{"stream":"s","sequence":2,"data":2}\n'
  const event = (id, line) => `id: ${id}\ndata: ${line}\n`
  const chunks = async function* (...parts) { for (const part of parts) yield ENC.encode(part) }
  // The first result needs more than one chunk, or the bytes of a Blob. The second one is there before it.
  const port = new EventTarget(), messages = fromMessages(port)
  for (const data of [new Blob([one]), two]) port.dispatchEvent(Object.assign(new Event("message"), { data }))
  port.dispatchEvent(Object.assign(new Event("close"), { code: 1000 }))
  for (const [name, source, expected] of [
    ["fromMessages", messages, [one, two]],
    ["fromSse", fromSse(chunks(event(1, one).slice(0, 9), event(1, one).slice(9), event(2, two))), [one, two]],
    ["toSse", toSse(chunks(one.slice(0, 9), one.slice(9), two)), [event(1, one), event(2, two)]],
  ]) {
    const iterator = source[Symbol.asyncIterator]()
    const results = await Promise.all([iterator.next(), iterator.next(), iterator.next()])
    assert.deepEqual(results.map(({ value, done }) => done ? "done" : DEC.decode(value)), [...expected, "done"], name)
  }
})

test("adapters regression: fetchFrames bounds 410 notice reads, forwards abort without AbortSignal.any, and caps Retry-After", async () => {
  const wait = (ms, val) => new Promise((r) => setTimeout(r, ms, val))
  let mode = "410-open"
  const server = createServer((req, res) => {
    if (mode === "410-open") {
      res.writeHead(410, { "content-type": "application/x-ndjson" })
      res.write('{"stream":"s","notice":"expired","requested":0,"earliest":5,"latest":9}\n')
      // Intentionally leave body open.
    } else if (mode === "200-open") {
      res.writeHead(200, { "content-type": "application/x-ndjson" })
      res.write("\n")
    }
  })
  await new Promise((r) => server.listen(0, "127.0.0.1", r))
  const url = `http://127.0.0.1:${server.address().port}`
  const cur = { stream: "s", afterSequence: 0 }
  const origAny = AbortSignal.any

  try {
    // 410 with a complete notice line and open body resolves immediately
    mode = "410-open"
    const res410 = await Promise.race([
      fetchFrames({ request: () => ({ url }) })(cur).then(
        () => "ok",
        (e) => `${e.code}:${e.earliestSequence}:${e.latestSequence}`,
      ),
      wait(1000, "timeout"),
    ])
    assert.equal(res410, "REPLAY_WINDOW_EXPIRED:5:9")

    // Abort reaches response body even when AbortSignal.any is unavailable
    mode = "200-open"
    AbortSignal.any = undefined
    const ac = new AbortController()
    const own = new AbortController()
    const it = (await fetchFrames({ request: () => ({ url, init: { signal: own.signal } }) })(cur, ac.signal))[
      Symbol.asyncIterator
    ]()
    await it.next()
    const bodyRead = it.next().then(
      () => "ended",
      (e) => `aborted:${e.name}`,
    )
    ac.abort()
    const abortOutcome = await Promise.race([bodyRead, wait(1000, "hung")])
    assert.equal(abortOutcome, "aborted:AbortError")

    // Large Retry-After values are capped at 2^31 - 1 ms
    for (const hdr of ["9999999", "9999999999999999999999999999999", "Wed, 01 Jan 2100 00:00:00 GMT"]) {
      const connect = fetchFrames({
        request: () => ({ url }),
        fetch: async () => new Response("", { status: 503, headers: { "retry-after": hdr } }),
      })
      await assert.rejects(() => connect(cur), (err) => {
        assert.ok(err instanceof StreamInterruptedError)
        assert.equal(err.retryAfterMs, 0x7fffffff)
        return true
      })
    }
  } finally {
    AbortSignal.any = origAny
    server.closeAllConnections()
    server.close()
  }
})

// --- 6. Compatibility tests (named with "compat") ---

test("compat: golden 0.1.0 wire lines and cursors work on 0.2.0 scanner, readers, and multiplexer", async () => {
  const golden010Lines = [
    '{"stream":"chat-1","sequence":1,"data":"hello"}',
    '{"stream":"chat-1","sequence":2,"cursor":14,"data":" world"}',
    '{"stream":"chat-1","sequence":3,"cursor":21,"data":{"type":"text.delta","id":"m1","text":"!"}}',
  ]
  const golden010Bytes = ENC.encode(golden010Lines.join("\n") + "\n")
  const golden010Cursor = { stream: "chat-1", afterSequence: 1 }

  // FrameScanner reads golden 0.1.0 lines
  const sc = new FrameScanner()
  sc.enqueue(golden010Bytes)
  const scanned = []
  while (sc.next()) {
    scanned.push({ stream: sc.stream, sequence: sc.sequence, cursor: sc.cursor, data: sc.data })
  }
  assert.deepEqual(scanned, [
    { stream: "chat-1", sequence: 1, cursor: undefined, data: "hello" },
    { stream: "chat-1", sequence: 2, cursor: 14, data: " world" },
    { stream: "chat-1", sequence: 3, cursor: 21, data: { type: "text.delta", id: "m1", text: "!" } },
  ])

  // readFrames resumes from golden 0.1.0 cursor (skipping seq 1 as duplicate)
  const delivered = []
  let lastCursor
  async function* src() { yield golden010Bytes }
  for await (const { frame, ack } of readFrames(src(), { cursor: golden010Cursor, parse: (v) => v })) {
    delivered.push(frame.sequence)
    lastCursor = ack()
  }
  assert.deepEqual(delivered, [2, 3])
  assert.deepEqual(lastCursor, { stream: "chat-1", afterSequence: 3, cursor: 21 })

  // Multiplexer accepts golden 0.1.0 cursor & wire
  const mux = createStreamMultiplexer({ parse: (v) => v, cursors: [golden010Cursor] })
  const muxSeqs = []
  mux.push(golden010Bytes, ({ frame, ack }) => { muxSeqs.push(frame.sequence); ack() })
  assert.deepEqual(muxSeqs, [2, 3])
})

test("compat: 0.2.0 frames with epoch and end decode on 0.1.0-compatible decodeFrameLine and cursors round-trip", () => {
  const bytes020 = encode({
    stream: "chat-1",
    sequence: 4,
    cursor: 30,
    epoch: "run-2026",
    end: "completed",
    data: { type: "text.delta", id: "m1", text: "done" },
  })
  const line020 = DEC.decode(bytes020).trimEnd()

  // 0.1.0 decodeFrameLine accepts the frame without error
  const f = decodeFrameLine(line020)
  assert.equal(f.stream, "chat-1")
  assert.equal(f.sequence, 4)
  assert.equal(f.cursor, 30)
  assert.deepEqual(f.data, { type: "text.delta", id: "m1", text: "done" })

  // Cursor saved as 0.1.0 -> upgraded in 0.2.0 with epoch -> accepted by 0.1.0 reader ignoring epoch
  const cursor010 = { stream: "chat-1", afterSequence: 3, cursor: 21 }
  const cursor020 = { ...cursor010, epoch: "run-2026" }
  const r = reader(cursor020, (v) => v)
  const seen = []
  r.push(bytes020, (frame) => { seen.push(frame.sequence) })
  assert.deepEqual(seen, [4])
  assert.equal(r.cursor().afterSequence, 4)
  assert.equal(r.cursor().cursor, 30)
})
