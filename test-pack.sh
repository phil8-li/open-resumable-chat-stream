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
  ChatNdjsonDecoder, applySequence, createSequenceState, IncompleteChatStreamError,
  readFrames, encode, type Cursor, type SequenceState,
} from '@phil8-li/open-resumable-chat-stream'
import { ChatNdjsonDecoder as Decoder } from '@phil8-li/open-resumable-chat-stream/decoder'
import { applySequence as apply, IncompleteChatStreamError as Gap } from '@phil8-li/open-resumable-chat-stream/sequence'
if (Decoder !== ChatNdjsonDecoder || apply !== applySequence || Gap !== IncompleteChatStreamError) throw Error('exports')
const state: SequenceState = createSequenceState()
if (!applySequence({ sequence: 1 }, state)) throw Error('sequence')
const cursor: Cursor = { stream: 'news', afterSequence: 0 }
async function* chunks() { yield encode({ stream: 'news', sequence: 1, data: 'hello' }) }
for await (const { frame, ack } of readFrames(chunks(), { cursor, parse: String })) {
  if (frame.data !== 'hello' || ack().afterSequence !== 1) throw Error('ack')
}
TS
"$root/node_modules/.bin/tsc" --noEmit --strict --target es2022 --module nodenext consumer.mts
node --experimental-strip-types consumer.mts
