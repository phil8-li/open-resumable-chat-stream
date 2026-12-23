// One connection carries 100 tasks: 98 that work, one whose consumer is stopped, and one 5.8 MB result.
//   node bench-isolation.mjs                    this checkout
//   node bench-isolation.mjs --target <dir>     another built checkout, also version 0.1.0
// It counts events and bytes, so the result does not depend on the machine or its load.
// A version without createFairSender gets a round robin over encode() lines, as a host writes it without this package.
import { fileURLToPath, pathToFileURL } from "node:url"
import { resolve } from "node:path"

const at = process.argv.indexOf("--target")
const target = at < 0 ? fileURLToPath(new URL(".", import.meta.url)) : resolve(process.argv[at + 1] ?? "")
const lib = await import(pathToFileURL(resolve(target, "dist/index.js")).href)

const EVENTS = 1000, STEP = 8192
const live = [...Array.from({ length: 97 }, (_, i) => `live-${i}`), "chat"]
const text = "some words of an answer that arrive a few at a time" // about 100 bytes with the envelope
const table = Array.from({ length: 60_000 }, (_, i) => ({ id: i, name: `row ${i}`, value: i * 1.5, note: "a cell of a table that the tool returned" }))

/** Counts what arrives. The stopped consumer keeps its acknowledgements until `release()`. */
function receiver() {
  const seen = new Map(), kept = []
  const r = {
    sent: 0, stopped: true, healthy: 0, orderErrors: 0, tableRows: 0, longestWait: 0,
    /** Bytes that were sent when a chat event became ready. */
    readyAt: [],
    onFrame({ stream, frame, ack }) {
      if (stream === "table") { r.tableRows = frame.data.length; ack(); return }
      const { n } = frame.data, last = seen.get(stream) ?? 0
      if (n !== last + 1) r.orderErrors++
      seen.set(stream, Math.max(last, n))
      if (stream === "stopped") { if (r.stopped) kept.push(ack); else ack(); return }
      r.healthy++
      if (stream === "chat") r.longestWait = Math.max(r.longestWait, r.sent - r.readyAt[n])
      ack()
    },
    release() { r.stopped = false; for (const ack of kept.splice(0)) ack() },
    seenByStopped: () => seen.get("stopped") ?? 0,
  }
  return r
}

/** `pump` sends all that it can. The first time one consumer is stopped, the second time it continues. */
function finish(r, mux, pump) {
  pump()
  const healthy = r.healthy
  r.release()
  pump()
  return {
    "events of the 98 working streams that arrive while one consumer is stopped, %": 100 * healthy / (live.length * EVENTS),
    "events of the stopped stream that never arrive after it continues": EVENTS - r.seenByStopped(),
    "most bytes on the wire before a chat event that was ready": r.longestWait,
    "peak of bytes that wait in the receiver": mux.stats().peakQueuedBytes,
    "events out of order or repeated": r.orderErrors,
    "rows of the large result": r.tableRows,
  }
}

function withIsolation() {
  const r = receiver(), requests = []
  const logs = new Map([...live, "stopped", "table"].map(stream =>
    [stream, lib.createReplayBuffer({ stream, epoch: "run-1", maxFrames: 4096, maxFrameBytes: 16_384 })]))
  const sender = lib.createFairSender({ resolve: stream => logs.get(stream) })
  const mux = lib.createStreamMultiplexer({
    parse: value => value, isolate: true,
    onStreamError: (stream, error) => { throw error },
    onRequest: request => requests.push(request),
  })
  for (let n = 1; n < EVENTS; n++) logs.get("stopped").append({ n, text })
  logs.get("stopped").end({ n: EVENTS, text })
  logs.get("table").end(table)
  const priority = { chat: "interactive", table: "background" }
  for (const stream of logs.keys()) mux.register({ stream, afterSequence: 0 }, { priority: priority[stream] ?? "normal" })
  let produced = 0, since = 0
  const produce = () => {
    if (produced === EVENTS) return false
    r.readyAt[++produced] = r.sent
    for (const stream of live) logs.get(stream)[produced === EVENTS ? "end" : "append"]({ n: produced, text })
    return true
  }
  produce()
  return finish(r, mux, () => {
    for (;;) {
      // Requests travel while a page is on the wire, so the sender reads them one page late.
      const arrived = requests.splice(0), page = sender.take()
      for (const request of arrived) sender.request(request)
      if (!page) { if (arrived.length || produce()) continue; return }
      for (let from = 0; from < page.length;) {
        const bytes = page.subarray(from, from + STEP - since)
        from += bytes.length; since += bytes.length; r.sent += bytes.length
        mux.push(bytes, r.onFrame)
        if (since === STEP) { since = 0; produce() }
      }
    }
  })
}

function withoutIsolation(onStreamError) {
  const r = receiver()
  const mux = lib.createStreamMultiplexer({ parse: value => value, maxBytes: 16 * 2 ** 20, ...(onStreamError && { onStreamError }) })
  const lines = new Map([...live, "stopped", "table"].map(stream => [stream, []])), names = [...lines.keys()]
  const add = (stream, sequence, data) => lines.get(stream).push(lib.encode({ stream, sequence, data }))
  for (let n = 1; n <= EVENTS; n++) add("stopped", n, { n, text })
  add("table", 1, table)
  let produced = 0, turn = 0, unsent = new Uint8Array(0), refused
  const produce = () => {
    if (produced === EVENTS) return
    r.readyAt[++produced] = r.sent
    for (const stream of live) add(stream, produced, { n: produced, text })
  }
  const chunk = () => {
    while (unsent.length < STEP) {
      let line
      for (let i = 0; i < names.length && !line; i++) line = lines.get(names[turn++ % names.length]).shift()
      if (!line) break
      const joined = new Uint8Array(unsent.length + line.length)
      joined.set(unsent)
      joined.set(line, unsent.length)
      unsent = joined
    }
    const out = unsent.slice(0, STEP)
    unsent = unsent.subarray(STEP)
    return out
  }
  produce()
  return finish(r, mux, () => {
    for (;;) {
      if (refused) {
        // The host keeps a refused chunk. The multiplexer keeps the line that did not fit.
        try { mux.push(refused, r.onFrame); refused = undefined } catch (error) {
          if (error.code !== "PENDING_CHUNK_LIMIT") refused = new Uint8Array(0)
          if (r.stopped) return
          continue
        }
      }
      const bytes = chunk()
      if (bytes.length === 0) return
      r.sent += bytes.length
      try { mux.push(bytes, r.onFrame) } catch (error) {
        refused = error.code === "PENDING_CHUNK_LIMIT" ? bytes : new Uint8Array(0)
      }
      produce()
    }
  })
}

const results = lib.createFairSender
  ? { "isolate, fair sender": withIsolation() }
  : { "default options": withoutIsolation(), "with onStreamError": withoutIsolation(() => {}) }
console.log(JSON.stringify(results, null, 2))
