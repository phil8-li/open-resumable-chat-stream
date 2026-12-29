// Synthetic multi-task HTTP streaming server using ReplayBuffer and FairSender.
// Loopback only (127.0.0.1) with no authentication; intended as a local reference host.
// Run `node examples/task-server.mjs --self-test` to verify all endpoints end to end.
import { createServer } from "node:http"
import { once } from "node:events"
import { pathToFileURL } from "node:url"
import assert from "node:assert/strict"
import { createReplayBuffer } from "../dist/replay.js"
import { createFairSender, parseStreamRequest } from "../dist/sender.js"
import { decodeWireLine } from "../dist/wire.js"

const MAX_REQUEST_BODY_BYTES = 65_536
const DEC = new TextDecoder("utf-8", { fatal: true })

async function readJsonBody(req) {
  const chunks = []
  let total = 0
  for await (const chunk of req) {
    total += chunk.byteLength
    if (total > MAX_REQUEST_BODY_BYTES) {
      throw new Error("Request body exceeds 64 KiB limit")
    }
    chunks.push(chunk)
  }
  if (total === 0) return {}
  return JSON.parse(Buffer.concat(chunks).toString("utf8"))
}

export function createTaskServer(options = {}) {
  const epoch = options.epoch ?? "run-1"
  const logs = new Map()
  const links = new Map()
  const cancelled = []
  let nextLinkId = 0

  // Synthetic task logs: interactive chat, large multi-part analysis result, and background indexer.
  const chatLog = createReplayBuffer({ stream: "chat", epoch, maxFrames: 256 })
  const analysisLog = createReplayBuffer({
    stream: "analysis",
    epoch,
    maxFrames: 512,
    maxFrameBytes: 16_384,
  })
  const indexerLog = createReplayBuffer({ stream: "indexer", epoch, maxFrames: 256 })
  logs.set("chat", chatLog)
  logs.set("analysis", analysisLog)
  logs.set("indexer", indexerLog)

  const defaultRows = Array.from({ length: 400 }, (_, i) => ({
    row: i,
    label: `synthetic-item-${i}`,
    score: (i * 17) % 100,
  }))

  function seedSyntheticTasks() {
    if (chatLog.stats().totalAppended > 0) return
    chatLog.append({ type: "text.delta", text: "Starting synthetic tasks. " })
    chatLog.append({ type: "text.delta", text: "Streaming live updates." })
    chatLog.end({ type: "final", text: "Chat complete." }, "completed")

    analysisLog.append({ type: "task.progress", step: 1, total: 2 })
    analysisLog.end({ type: "result.table", rows: defaultRows }, "completed")

    for (let i = 1; i <= 5; i++) {
      indexerLog.append({ type: "task.progress", indexed: i * 10 })
    }
  }

  seedSyntheticTasks()

  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", "http://127.0.0.1")

      // GET /stream?stream=chat&after=0&epoch=run-1
      // WARNING: local demo without authentication. Check who may read `streamName` before reading `logs.get(streamName)`,
      // and return 403/404 to refuse unauthorized callers.
      if (req.method === "GET" && url.pathname === "/stream") {
        const streamName = url.searchParams.get("stream") ?? "chat"
        const afterParam = url.searchParams.get("after") ?? "0"
        const epochParam = url.searchParams.get("epoch") ?? undefined
        const after = Number(afterParam)
        const log = logs.get(streamName)

        if (!log) {
          res.writeHead(404, { "content-type": "application/json" }).end(
            JSON.stringify({ stream: streamName, notice: "refused", requested: 0, earliest: 0, latest: 0 }),
          )
          return
        }
        if (!Number.isSafeInteger(after) || after < 0) {
          res.writeHead(400, { "content-type": "application/json" }).end(
            JSON.stringify({ error: "Expected nonnegative integer after parameter" }),
          )
          return
        }

        const cursorArg = epochParam !== undefined ? { stream: streamName, afterSequence: after, epoch: epochParam } : after
        let firstPage
        try {
          firstPage = log.page(cursorArg, { maxBytes: 32_768 })
        } catch {
          res.writeHead(400, { "content-type": "application/json" }).end(
            JSON.stringify({ error: "Invalid cursor or epoch parameter" }),
          )
          return
        }

        if (firstPage.gap) {
          const notice = {
            stream: streamName,
            notice: "expired",
            ...(firstPage.reason !== undefined && { reason: firstPage.reason }),
            requested: after,
            earliest: firstPage.earliestSequence,
            latest: firstPage.latestSequence,
            ...(log.epoch !== undefined && { epoch: log.epoch }),
          }
          res.writeHead(410, { "content-type": "application/json" }).end(JSON.stringify(notice))
          return
        }

        res.writeHead(200, {
          "content-type": "application/x-ndjson",
          "cache-control": "no-store",
        })

        let pos = after
        let sentFinal = false
        let closed = false
        let unsub = null
        let pumping = false
        let dirty = false

        const cleanup = () => {
          if (closed) return
          closed = true
          if (unsub) {
            unsub()
            unsub = null
          }
        }
        res.on("close", cleanup)
        res.on("error", cleanup)

        const pump = async () => {
          if (pumping || closed) {
            dirty = true
            return
          }
          pumping = true
          try {
            do {
              dirty = false
              while (!closed) {
                const p = log.page(pos, { maxBytes: 32_768 })
                if (p.gap) {
                  res.destroy()
                  return
                }
                if (p.frames === 0) break
                pos = p.after
                if (log.ended !== undefined && pos === p.latestSequence) sentFinal = true
                if (!res.write(p.bytes)) await once(res, "drain")
                if (sentFinal) {
                  res.end()
                  cleanup()
                  return
                }
                if (!p.more) break
              }
            } while (dirty && !closed)
          } catch {
            cleanup()
          } finally {
            pumping = false
          }
        }

        unsub = log.subscribe(() => {
          void pump()
        })
        await pump()
        return
      }

      // POST /open -> creates a FairSender link and streams NDJSON pages with backpressure.
      if (req.method === "POST" && url.pathname === "/open") {
        let body
        try {
          body = await readJsonBody(req)
        } catch {
          res.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ error: "Invalid JSON body" }))
          return
        }

        const initialRequests = Array.isArray(body) ? body : Array.isArray(body.requests) ? body.requests : []
        const validated = []
        try {
          for (const item of initialRequests) validated.push(parseStreamRequest(item))
        } catch {
          res.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ error: "Invalid stream request" }))
          return
        }

        const linkId = `link-${++nextLinkId}`
        const closeWhenDone = body && typeof body === "object" && body.closeWhenDone === true
        const sender = createFairSender({
          // WARNING: returning logs.get(name) unchecked lets everyone who reaches this port read any stream.
          // Check who may read `name` from `req` here, and return undefined to refuse.
          resolve: name => logs.get(name),
          onCancel: name => {
            cancelled.push(name)
            const log = logs.get(name)
            if (log && log.ended === undefined) {
              log.end({ type: "cancelled" }, "cancelled")
            }
          },
          closeWhenDone,
          heartbeatMs: options.heartbeatMs ?? 15_000,
        })
        links.set(linkId, sender)

        for (const r of validated) sender.request(r)

        res.writeHead(200, {
          "content-type": "application/x-ndjson",
          "cache-control": "no-store",
          "x-stream-link": linkId,
        })
        res.flushHeaders()

        const cleanup = () => {
          links.delete(linkId)
          sender.close()
        }
        res.on("close", cleanup)
        res.on("error", cleanup)

        try {
          for await (const page of sender) {
            if (res.destroyed || res.writableEnded) break
            if (!res.write(page)) await once(res, "drain")
          }
          if (!res.destroyed && !res.writableEnded) res.end()
        } finally {
          cleanup()
        }
        return
      }

      // POST /request?link=<id> -> delivers one StreamRequest (or array) to an open link.
      if (req.method === "POST" && url.pathname === "/request") {
        const linkId = url.searchParams.get("link") ?? ""
        const sender = links.get(linkId)
        if (!sender) {
          res.writeHead(404, { "content-type": "application/json" }).end(JSON.stringify({ error: "Unknown link" }))
          return
        }
        let body
        try {
          body = await readJsonBody(req)
        } catch {
          res.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ error: "Invalid JSON body" }))
          return
        }
        const items = Array.isArray(body) ? body : [body]
        try {
          for (const item of items) sender.request(parseStreamRequest(item))
        } catch {
          res.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ error: "Invalid stream request" }))
          return
        }
        res.writeHead(202, { "content-type": "application/json" }).end(JSON.stringify({ ok: true }))
        return
      }

      res.writeHead(404, { "content-type": "application/json" }).end(JSON.stringify({ error: "Not found" }))
    } catch {
      if (!res.headersSent) res.writeHead(500).end("Internal error")
      else res.destroy()
    }
  })

  return { server, logs, links, cancelled, epoch, defaultRows }
}

async function runSelfTest() {
  const { server, cancelled, epoch, defaultRows } = createTaskServer({ heartbeatMs: 0 })
  await new Promise(r => server.listen(0, "127.0.0.1", r))
  const base = `http://127.0.0.1:${server.address().port}`

  try {
    // 1. GET /stream with valid epoch streams complete NDJSON including end marker.
    const okRes = await fetch(`${base}/stream?stream=chat&after=0&epoch=${epoch}`)
    assert.equal(okRes.status, 200)
    const okLines = (await okRes.text())
      .trim()
      .split("\n")
      .map(l => decodeWireLine(l))
    assert.equal(okLines.length, 3)
    assert.equal(okLines[2].end, "completed")
    assert.equal(okLines[0].epoch, epoch)

    // 2. GET /stream with stale epoch returns 410 and expired notice JSON.
    const staleRes = await fetch(`${base}/stream?stream=chat&after=1&epoch=old-run`)
    assert.equal(staleRes.status, 410)
    const notice = await staleRes.json()
    assert.equal(notice.notice, "expired")
    assert.equal(notice.reason, "epoch")
    assert.equal(notice.epoch, epoch)
    assert.equal(notice.requested, 1)

    // 3. GET /stream at exact end sequence repeats the last line so a reconnecting reader learns end.
    const atEndRes = await fetch(`${base}/stream?stream=chat&after=3&epoch=${epoch}`)
    assert.equal(atEndRes.status, 200)
    const atEndLines = (await atEndRes.text())
      .trim()
      .split("\n")
      .map(l => decodeWireLine(l))
    assert.equal(atEndLines.length, 1)
    assert.equal(atEndLines[0].sequence, 3)
    assert.equal(atEndLines[0].end, "completed")

    // 4. POST /open + POST /request?link= multiplexes chat, multi-part analysis, and window-gated indexer.
    const openRes = await fetch(`${base}/open`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        closeWhenDone: true,
        requests: [
          { type: "open", stream: "chat", afterSequence: 0, priority: "interactive" },
          { type: "open", stream: "analysis", afterSequence: 0, priority: "normal" },
          { type: "open", stream: "indexer", afterSequence: 0, through: 2, priority: "background" },
        ],
      }),
    })
    assert.equal(openRes.status, 200)
    const linkId = openRes.headers.get("x-stream-link")
    assert.ok(linkId)

    // Expand indexer window, then cancel indexer so closeWhenDone completes cleanly.
    const winRes = await fetch(`${base}/request?link=${encodeURIComponent(linkId)}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ type: "window", stream: "indexer", through: 5 }),
    })
    assert.equal(winRes.status, 202)

    // Read stream until we see indexer seq 5, then send cancel to finish the stream.
    const reader = openRes.body.getReader()
    let buf = ""
    const byStream = new Map()
    let sentCancel = false

    while (true) {
      const { value, done } = await reader.read()
      if (done) break
      buf += DEC.decode(value, { stream: true })
      let nl
      while ((nl = buf.indexOf("\n")) !== -1) {
        const line = buf.slice(0, nl)
        buf = buf.slice(nl + 1)
        if (!line.trim()) continue
        const frame = decodeWireLine(line)
        const list = byStream.get(frame.stream) ?? []
        list.push(frame)
        byStream.set(frame.stream, list)
        if (!sentCancel && frame.stream === "indexer" && frame.sequence >= 5) {
          sentCancel = true
          const cancelRes = await fetch(`${base}/request?link=${encodeURIComponent(linkId)}`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ type: "cancel", stream: "indexer" }),
          })
          assert.equal(cancelRes.status, 202)
        }
      }
    }

    assert.equal(byStream.get("chat")?.length, 3)
    assert.equal(byStream.get("indexer")?.length, 5)
    assert.deepEqual(cancelled, ["indexer"])

    // Verify multi-part analysis result reassembles identically to defaultRows.
    const analysisFrames = byStream.get("analysis")
    assert.ok(analysisFrames && analysisFrames.length >= 3)
    const parts = analysisFrames.filter(f => f.part !== undefined)
    assert.ok(parts.length >= 2)
    const rebuilt = JSON.parse(parts.map(p => p.data).join(""))
    assert.equal(rebuilt.rows.length, defaultRows.length)
    assert.deepEqual(rebuilt.rows[399], defaultRows[399])
    assert.equal(parts[parts.length - 1].end, "completed")

    console.log("task-server self-test passed: GET /stream (200, 410, end repeat), POST /open, POST /request (window, cancel), multi-part reassembly")
  } finally {
    server.close()
    server.closeAllConnections()
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  if (process.argv.includes("--self-test")) {
    await runSelfTest()
  } else {
    const { server, epoch } = createTaskServer()
    server.listen(8081, "127.0.0.1", () => {
      console.log("Synthetic task server listening on http://127.0.0.1:8081 (loopback only, no authentication)")
      console.log(`  GET  http://127.0.0.1:8081/stream?stream=chat&after=0&epoch=${epoch}`)
      console.log("  POST http://127.0.0.1:8081/open")
      console.log("  POST http://127.0.0.1:8081/request?link=<id>")
    })
  }
}
