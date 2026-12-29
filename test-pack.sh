#!/bin/sh
set -eu
root=$PWD
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
npm pack --pack-destination "$tmp"
cp example.mjs "$tmp/"
cd "$tmp"
printf '%s\n' '{"private":true,"type":"module"}' > package.json
npm install --offline --ignore-scripts --no-audit --no-fund ./*.tgz
node example.mjs

# The first program of the README, word for word, against the installed package. It must print what the README says.
node - "$root/README.md" <<'JS'
const { readFileSync, writeFileSync } = require('node:fs')
const { execFileSync } = require('node:child_process')
const readme = readFileSync(process.argv[2], 'utf8')
const block = (language, from) => {
  const fence = `\n\`\`\`${language}\n`
  const start = readme.indexOf(fence, from)
  if (start < 0) throw Error(`README.md has no ${language} block`)
  const at = start + fence.length
  return { at, text: readme.slice(at, readme.indexOf('\n```\n', at) + 1) }
}
const program = block('js', 0)
const expected = block('text', program.at).text
writeFileSync('quickstart.mjs', program.text)
const actual = execFileSync(process.execPath, ['quickstart.mjs'], { encoding: 'utf8', timeout: 60000 })
if (actual !== expected) throw Error(`The quick start of the README printed:\n${actual}\nand not:\n${expected}`)
console.log('the quick start of README.md prints what it says')
JS

# Size guard: 116,923 bytes on Node 22/24 (117,341 on Node 26) with display-confirmed advancement, opt-in HTTP error details and durable log recovery, plus 3 %.
# Raise it only together with the reason.
node - <<'JS'
const { readFileSync, readdirSync } = require('node:fs')
const { gzipSync } = require('node:zlib')
const root = 'node_modules/@phil8-li/open-resumable-chat-stream'
const manifest = JSON.parse(readFileSync(`${root}/package.json`, 'utf8'))
if (Object.keys(manifest.dependencies ?? {}).length > 0) throw Error('runtime dependencies')
if (readdirSync('node_modules/@phil8-li').length !== 1 || readdirSync('node_modules').some(name => !name.startsWith('.') && name !== '@phil8-li')) {
  throw Error('installed more than the package')
}
let bytes = 0
for (const name of readdirSync(`${root}/dist`)) bytes += gzipSync(readFileSync(`${root}/dist/${name}`), { level: 9 }).length
console.log(`compiled files: ${bytes} bytes, each compressed alone (limit 120431)`)
if (bytes > 120431) throw Error(`compiled files grew to ${bytes} compressed bytes`)
JS
cat > private.mjs <<'JS'
for (const name of ['scanner', 'lane', 'parts', 'wire', 'protocol', 'http-error']) {
  await import(`@phil8-li/open-resumable-chat-stream/${name}`).then(
    () => { throw Error(`${name} is importable`) },
    error => { if (error.code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') throw error },
  )
}
JS
node private.mjs
cat > consumer.mts <<'TS'
import {
  ChatNdjsonDecoder, ChatProtocolError, applySequence, checkNextSequence, createSequenceState,
  IncompleteChatStreamError, ReplayWindowExpiredError, classifyStreamError,
  isRecoverableStreamError, isResyncRequiredError, createMemoryTransport,
  readFrames, readResumableFrames, encode, encodeBatch, createReplayBuffer, createStreamMultiplexer,
  type Cursor, type SequenceState, type StreamStats, type ReplayBuffer, type StreamMultiplexer,
  type ChatErrorCode, type StreamDiagnosticEvent, type MultiplexerDiagnosticEvent,
} from '@phil8-li/open-resumable-chat-stream'
import { ChatNdjsonDecoder as Decoder } from '@phil8-li/open-resumable-chat-stream/decoder'
import {
  applySequence as apply, IncompleteChatStreamError as Gap,
  ReplayWindowExpiredError as Expired, classifyStreamError as classify,
} from '@phil8-li/open-resumable-chat-stream/sequence'
import { createReplayBuffer as Replay } from '@phil8-li/open-resumable-chat-stream/replay'
import { createStreamMultiplexer as Mux } from '@phil8-li/open-resumable-chat-stream/multiplexer'
import { createMemoryTransport as Transport } from '@phil8-li/open-resumable-chat-stream/transport'

if (
  Decoder !== ChatNdjsonDecoder ||
  apply !== applySequence ||
  Gap !== IncompleteChatStreamError ||
  Expired !== ReplayWindowExpiredError ||
  classify !== classifyStreamError ||
  Replay !== createReplayBuffer ||
  Mux !== createStreamMultiplexer ||
  Transport !== createMemoryTransport
) throw Error('exports')

const state: SequenceState = createSequenceState()
if (!applySequence({ sequence: 1 }, state)) throw Error('sequence')
if (checkNextSequence(2, 5, 1, undefined) !== 5) throw Error('checkNextSequence')

const cursor: Cursor = { stream: 'news', afterSequence: 0 }
const batch = encodeBatch([
  { stream: 'news', sequence: 1, data: 'hello' },
  { stream: 'news', sequence: 2, data: 'world' },
])
async function* chunks() { yield batch }
const diagEvents: StreamDiagnosticEvent[] = []
const stream = readFrames(chunks(), {
  cursor, parse: String, maxQueuedBytes: 1024, backpressure: 'wait',
  highWaterMarkFrames: 1, onDiagnostic: e => diagEvents.push(e),
})
let count = 0
for await (const { frame, ack } of stream) {
  count++
  if (ack().afterSequence !== frame.sequence) throw Error('ack')
}
const st: StreamStats = stream.stats()
if (count !== 2 || st.framesDelivered !== 2 || diagEvents.length < 1) throw Error('readFrames')

const buf: ReplayBuffer<string> = createReplayBuffer({ stream: 'news', maxFrames: 2 })
buf.append('hello', 10)
buf.append('world', 20)
buf.append('again', 30)
const replay = buf.replayOrThrow(1)
if (replay.gap || replay.frames.length !== 2) throw Error('replay')
let expiredCode: ChatErrorCode | undefined
try {
  buf.replayOrThrow(0)
} catch (err) {
  if (!(err instanceof ReplayWindowExpiredError) || !isResyncRequiredError(err) || isRecoverableStreamError(err)) {
    throw Error('resync')
  }
  expiredCode = err.code
}
if (expiredCode !== 'REPLAY_WINDOW_EXPIRED') throw Error('expiredCode')
if (classifyStreamError(new Error('net')).kind !== 'recoverable') throw Error('classify')

const muxEvents: MultiplexerDiagnosticEvent[] = []
const ac = new AbortController()
const mux: StreamMultiplexer<string> = createStreamMultiplexer({
  parse: String, maxStreams: 4, onDiagnostic: e => muxEvents.push(e),
})
mux.register({ stream: 's1', afterSequence: 0 }, { signal: ac.signal })
mux.register({ stream: 's2', afterSequence: 0 })
mux.push(encode({ stream: 's1', sequence: 1, data: 'ok' }), d => { d.ack() })
if (mux.cursor('s1')?.afterSequence !== 1) throw Error('mux')
if (!mux.cancel('s1') || !mux.isCancelled('s1')) throw Error('mux.cancel')
mux.push(encodeBatch([
  { stream: 's1', sequence: 2, data: 'dropped' },
  { stream: 's2', sequence: 1, data: 'alive' },
]), d => { d.ack() })
if (mux.cursor('s2')?.afterSequence !== 1 || mux.stats().cancelledFramesDropped !== 1 || muxEvents.length < 2) {
  throw Error('mux.isolation')
}

const memTransport = createMemoryTransport({
  frames: [
    { stream: 'news', sequence: 1, data: 'hello' },
    { stream: 'news', sequence: 2, data: 'world' },
  ],
  split: 'random',
  seed: 7,
  faults: [{ stream: 'news', sequence: 2, type: 'disconnect' }],
})
const resumable = readResumableFrames(memTransport.connect, { cursor, parse: String, maxReconnects: 2 })
let rCount = 0
for await (const { ack } of resumable) { rCount++; ack() }
if (rCount !== 2 || resumable.stats().reconnects !== 1) throw Error('resumable')

try {
  new ChatNdjsonDecoder(2).push(new TextEncoder().encode('123\n')).next()
  throw Error('expected oversize')
} catch (err) {
  if (!(err instanceof ChatProtocolError) || err.code !== 'FRAME_BYTE_LIMIT') throw Error('code')
}
TS
cat > tasks.mts <<'TS'
// A long task from log to stored state, with every entry point added after the first release.
import * as root from '@phil8-li/open-resumable-chat-stream'
import {
  createReplayBuffer, readResumableFrames, type Checkpoint, type CheckpointStore, type FrameReader,
  type StreamEvent, type UnknownEvent,
} from '@phil8-li/open-resumable-chat-stream'
import {
  consumeDisplayed, consumeDurable, consumeTwoPhase, openDurableLog, settlePending,
  type Acceptance, type DurableLogStore, type FrameDelivery,
} from '@phil8-li/open-resumable-chat-stream/durable'
import { createReplayCheck, type Frame } from '@phil8-li/open-resumable-chat-stream/sequence'
import { createStreamSession } from '@phil8-li/open-resumable-chat-stream/session'
import { createFairSender, parseStreamRequest } from '@phil8-li/open-resumable-chat-stream/sender'
import { isKnownEvent, parseEvent } from '@phil8-li/open-resumable-chat-stream/events'
import {
  fetchFrames, fromFrames, fromMessages, fromReadableStream, fromSse, toSse, type HttpErrorDetails,
} from '@phil8-li/open-resumable-chat-stream/adapters'

const subpaths = {
  consumeDisplayed, consumeDurable, consumeTwoPhase, openDurableLog, settlePending, createReplayCheck,
  createStreamSession, createFairSender, parseStreamRequest, isKnownEvent, parseEvent,
  fetchFrames, fromFrames, fromMessages, fromReadableStream, fromSse, toSse,
}
for (const [name, value] of Object.entries(subpaths)) {
  if (typeof value !== 'function' || Reflect.get(root, name) !== value) throw Error(name)
}

const log = createReplayBuffer<StreamEvent>({ stream: 'task', epoch: 'run-1', maxFrameBytes: 1024 })
log.append({ type: 'progress', id: 'p', done: 1, total: 2 })
log.append({ type: 'result.partial', id: 'r', value: 'x'.repeat(5000) })
log.end({ type: 'result.final', id: 'r', value: 'done' })

const session = createStreamSession<StreamEvent | UnknownEvent>({
  connect(requests, signal) {
    const sender = createFairSender({ resolve: name => (name === 'task' ? log : undefined), signal })
    for (const request of requests) sender.request(parseStreamRequest(JSON.parse(JSON.stringify(request))))
    return { source: sender, send: request => sender.request(request) }
  },
  parse: parseEvent,
  retry: root.createRetry(),
})
const types: string[] = []
for await (const { frame, cursor, ack } of session.open({ stream: 'task', afterSequence: 0 }, { priority: 'interactive' })) {
  if (!isKnownEvent(frame.data)) throw Error('event')
  types.push(frame.data.type)
  if (ack().afterSequence !== cursor.afterSequence) throw Error('cursor')
}
session.close()
if (types.join() !== 'progress,result.partial,result.final') throw Error(types.join())

let saved: Checkpoint<number> | undefined
const store: CheckpointStore<number> = { load: async () => saved, save: async (_, checkpoint) => { saved = checkpoint } }
const connect = fetchFrames({
  request: cursor => ({ url: `https://example.test/task?after=${cursor.afterSequence}` }),
  fetch: async input => {
    const after = Number(new URL(String(input)).searchParams.get('after'))
    return new Response(log.page(after).bytes as Uint8Array<ArrayBuffer>, { headers: { 'content-type': 'application/x-ndjson' } })
  },
})
const done = await consumeDurable({ stream: 'task', connect, store, parse: parseEvent, initial: () => 0, apply: n => n + 1, ...root.longRunning() })
if (done.state !== 3 || done.end !== 'completed' || saved?.cursor.epoch !== 'run-1') throw Error('durable')

const reader: FrameReader<StreamEvent | UnknownEvent> = readResumableFrames(connect, {
  cursor: saved.cursor, parse: parseEvent, ...root.longRunning(),
})
for await (const _ of reader) throw Error('a finished stream repeated an event')
if (reader.ended() !== 'completed') throw Error('ended')

// An existing implementation of FrameReader need not implement committed().
async function* empty(): AsyncGenerator<Required<FrameDelivery<string>>, void, unknown> {}
const fake: FrameReader<string> = Object.assign(empty(), { stats: reader.stats, ended: () => undefined })
const cursor = { stream: 's', afterSequence: 0 }
await consumeTwoPhase(fake, { cursor, apply: () => 'accepted' })
const replay = createReplayCheck({ eventId: (frame: Frame<string>) => frame.data })
const source = root.readFrames((async function* () {
  yield root.encode({ stream: 's', sequence: 1, data: 'a' })
})(), { cursor, parse: String, replay, onReplayMismatch: () => 'stop' })
const stopped = await consumeTwoPhase(source, { apply: async (): Promise<Acceptance> => 'unknown' })
if (stopped.status !== 'unknown' || settlePending(stopped.pending, 'applied').afterSequence !== 1 ||
    source.committed?.().afterSequence !== 0) throw Error('two-phase')

// Display-confirmed consumption on both ordinary events and a FrameReader.
const shownNotes: number[] = []
const displayedList = await consumeDisplayed([{ sequence: 1, text: 'a' }, { sequence: 2, text: 'b' }], {
  cursor: { stream: 'notes', afterSequence: 0 },
  display: note => { shownNotes.push(note.sequence) },
  save: () => {},
})
if (displayedList.cursor.afterSequence !== 2 || shownNotes.join() !== '1,2') throw Error('consumeDisplayed-list')
const displayedReader = await consumeDisplayed(
  readResumableFrames(connect, { cursor: { stream: 'task', afterSequence: 0 }, parse: parseEvent }),
  { display: () => {}, save: () => {} },
)
if (displayedReader.end !== 'completed') throw Error('consumeDisplayed-reader')

// Durable server log with an in-memory store.
let logSaved: Checkpoint<number> | undefined
const logLines: Uint8Array[] = []
const durableStore: DurableLogStore<number> = {
  load: async () => logSaved,
  save: async (_, cp) => { logSaved = cp },
  readLines: async () => {
    const total = logLines.reduce((n, b) => n + b.byteLength, 0)
    const out = new Uint8Array(total)
    let off = 0
    for (const chunk of logLines) { out.set(chunk, off); off += chunk.byteLength }
    return out
  },
  appendLines: async (_, lines) => { logLines.push(lines) },
  forgetLines: async () => {},
}
const durableLog = await openDurableLog<{ rows: number }, number>({
  stream: 'srv', store: durableStore, initial: () => 0, apply: (n, frame) => n + frame.data.rows,
})
await durableLog.append({ rows: 4 })
await durableLog.close()
if (durableLog.checkpoint().state !== 4) throw Error('openDurableLog')

// Opt-in HTTP error body extraction.
const failingConnect = fetchFrames({
  request: () => ({ url: 'https://example.test/fail' }),
  fetch: async () => new Response(JSON.stringify({ error: { message: 'Quota exceeded' } }), {
    status: 429, headers: { 'content-type': 'application/json' },
  }),
  errorDetails: true,
})
let httpDetails: HttpErrorDetails | undefined
try {
  await failingConnect({ stream: 's', afterSequence: 0 })
  throw Error('expected 429')
} catch (err) {
  if (!(err instanceof root.StreamInterruptedError)) throw Error('expected StreamInterruptedError')
  httpDetails = err.http
}
if (httpDetails?.message !== 'Quota exceeded') throw Error('errorDetails')
TS
"$root/node_modules/.bin/tsc" --noEmit --strict --exactOptionalPropertyTypes --noUncheckedIndexedAccess --target es2022 --module nodenext consumer.mts tasks.mts
node --experimental-strip-types consumer.mts
node --experimental-strip-types tasks.mts
