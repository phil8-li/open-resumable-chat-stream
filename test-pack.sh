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
"$root/node_modules/.bin/tsc" --noEmit --strict --exactOptionalPropertyTypes --noUncheckedIndexedAccess --target es2022 --module nodenext consumer.mts
node --experimental-strip-types consumer.mts
