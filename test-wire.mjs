import test from "node:test"
import assert from "node:assert/strict"
import { createServer } from "node:http"
import { spawnSync } from "node:child_process"
import vm from "node:vm"
import {
  ChatNdjsonDecoder,
  ChatProtocolError,
  ReplayWindowExpiredError,
  StreamInterruptedError,
  classifyStreamError,
  encode,
  encodeBatch,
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

// Exact copy of the seam FrameScanner (ChatNdjsonDecoder + decodeWireLine) kept as the differential oracle.
class OracleScanner {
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
    this.decoder = new ChatNdjsonDecoder(maxFrameBytes, maxPendingBytes)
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

function runScannerSequence(ScannerCtor, chunks, maxBytes) {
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
  for (const ch of chunks) {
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

  // Whole chunk
  const wholeOracle = runScannerSequence(OracleScanner, [bytes])
  const wholeFast = runScannerSequence(FrameScanner, [bytes])
  assert.deepEqual(wholeFast, wholeOracle)

  // 1-byte chunks
  const oneByteChunks = Array.from(bytes, (b) => Uint8Array.of(b))
  assert.deepEqual(runScannerSequence(FrameScanner, oneByteChunks), runScannerSequence(OracleScanner, oneByteChunks))

  // Every single split point on a focused representative slice (keeps runtime fast while covering 100% of offsets)
  const smallCorpus = ENC.encode(
    "\uFEFF" +
      [
        '{"stream":"a","sequence":1,"data":"hi"}',
        '{"stream":"a","sequence":2,"cursor":5,"epoch":"r1","end":"completed","data":{"a":1},"stream":"x"}',
        '{"stream":"cjk","sequence":1,"data":"雨🚀"}',
        '{"stream":"bad","sequence":0,"data":"nope"}',
        '{"stream":"a","sequence":3,"data":"after-bad"}',
        '{"stream":"p","sequence":1,"part":1,"parts":2,"text":"x"}',
        '{"stream":"n","notice":"expired","reason":"ahead","requested":9,"earliest":1,"latest":5}',
        '{"stream":"crlf","sequence":1,"data":"ok"}\r',
        '{"stream":"tail","sequence":1,"data":"no-lf"}',
      ].join("\n"),
  )
  for (let cut = 1; cut < smallCorpus.byteLength; cut++) {
    const chunks = [smallCorpus.subarray(0, cut), smallCorpus.subarray(cut)]
    const got = runScannerSequence(FrameScanner, chunks)
    const exp = runScannerSequence(OracleScanner, chunks)
    assert.deepEqual(got, exp, `mismatch at split point ${cut}`)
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
    const oracleOut = runScannerSequence(OracleScanner, chunks)
    const fastOut = runScannerSequence(FrameScanner, chunks)
    assert.deepEqual(fastOut, oracleOut, `mutation mismatch in block starting at ${start}`)
  }
})

test("scanner oracle: > 2,048 unique streams evict name table cleanly and invalid UTF-8 / frame limit match", () => {
  const lines = []
  for (let i = 0; i < 2200; i++) {
    lines.push(`{"stream":"s-${i}","sequence":1,"data":"v-${i}"}`)
  }
  const bytes = ENC.encode(lines.join("\n") + "\n")
  assert.deepEqual(runScannerSequence(FrameScanner, [bytes]), runScannerSequence(OracleScanner, [bytes]))

  // Invalid UTF-8 after valid lines
  const badUtf8 = new Uint8Array(Buffer.concat([ENC.encode('{"stream":"a","sequence":1,"data":"ok"}\n'), Uint8Array.of(0xff, 10)]))
  assert.deepEqual(runScannerSequence(FrameScanner, [badUtf8]), runScannerSequence(OracleScanner, [badUtf8]))

  // Oversized frame
  const big = ENC.encode('{"stream":"a","sequence":1,"data":"' + "x".repeat(200) + '"}\n')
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
  const script = `
    import { FrameScanner } from "./dist/scanner.js";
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
})

// --- 4. Typed events (src/events.ts) ---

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
