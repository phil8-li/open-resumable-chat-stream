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
  ChatNdjsonDecoder, applySequence, checkNextSequence, createSequenceState, IncompleteChatStreamError,
  readFrames, readResumableFrames, encode, encodeBatch, createReplayBuffer, createStreamMultiplexer,
  type Cursor, type SequenceState, type StreamStats, type ReplayBuffer, type StreamMultiplexer,
} from '@phil8-li/open-resumable-chat-stream'
import { ChatNdjsonDecoder as Decoder } from '@phil8-li/open-resumable-chat-stream/decoder'
import { applySequence as apply, IncompleteChatStreamError as Gap } from '@phil8-li/open-resumable-chat-stream/sequence'
import { createReplayBuffer as Replay } from '@phil8-li/open-resumable-chat-stream/replay'
import { createStreamMultiplexer as Mux } from '@phil8-li/open-resumable-chat-stream/multiplexer'

if (
  Decoder !== ChatNdjsonDecoder ||
  apply !== applySequence ||
  Gap !== IncompleteChatStreamError ||
  Replay !== createReplayBuffer ||
  Mux !== createStreamMultiplexer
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
const stream = readFrames(chunks(), { cursor, parse: String, maxQueuedBytes: 1024 })
let count = 0
for await (const { frame, ack } of stream) {
  count++
  if (ack().afterSequence !== frame.sequence) throw Error('ack')
}
const st: StreamStats = stream.stats()
if (count !== 2 || st.framesDelivered !== 2) throw Error('readFrames')

const buf: ReplayBuffer<string> = createReplayBuffer({ stream: 'news', maxFrames: 4 })
buf.append('hello', 10)
buf.append('world', 20)
const replay = buf.replayAfter(0)
if (replay.gap || replay.frames.length !== 2) throw Error('replay')

const mux: StreamMultiplexer<string> = createStreamMultiplexer({ parse: String, maxStreams: 4 })
mux.push(encode({ stream: 's1', sequence: 1, data: 'ok' }), d => { d.ack() })
if (mux.cursor('s1')?.afterSequence !== 1) throw Error('mux')

const resumable = readResumableFrames(() => chunks(), { cursor, parse: String, maxReconnects: 1 })
let rCount = 0
for await (const { ack } of resumable) { rCount++; ack() }
if (rCount !== 2) throw Error('resumable')
TS
"$root/node_modules/.bin/tsc" --noEmit --strict --target es2022 --module nodenext consumer.mts
node --experimental-strip-types consumer.mts
