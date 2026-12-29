// Demonstrates opt-in `errorDetails: true` on `fetchFrames`:
// reads up to 16 KiB of refused HTTP responses, respects header-vs-body precedence,
// extracts structured messages/codes/retry hints, and never surfaces HTML pages.
//
// Boilerplate this replaces (about 45 lines you delete from your own `connect` wrapper):
//   - manually checking `response.ok` and reading a bounded 16 KiB slice with a timeout
//   - strict UTF-8 decoding across chunk boundaries and at the 16 KiB cut
//   - sniffing HTML pages disguised as `text/plain` or `application/json`
//   - extracting RFC 9457 `problem+json`, nested `{ error: { message, code } }`, and plain text
//   - preferring a valid `Retry-After` header over JSON body retry hints
import assert from "node:assert/strict"
import { createServer } from "node:http"
import {
  ChatProtocolError,
  StreamInterruptedError,
  fetchFrames,
} from "../dist/index.js"

const routes = {
  "/problem": {
    status: 400,
    headers: { "content-type": "application/problem+json; charset=utf-8" },
    body: JSON.stringify({
      type: "https://example.test/problems/invalid-filter",
      title: "Invalid filter",
      detail: "The reading list filter must be 1 to 64 characters.",
      code: "INVALID_FILTER",
    }),
  },
  "/rate-limit": {
    status: 429,
    headers: {
      "content-type": "application/json",
      "retry-after": "2",
    },
    body: JSON.stringify({
      error: {
        message: "Too many sync requests for this account.",
        code: "RATE_LIMITED",
        retry_after: 30, // Retry-After header (2s) beats the body hint (30s)
      },
    }),
  },
  "/unavailable": {
    status: 503,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      message: "Primary notes replica is restarting.",
      retry_after_ms: 1500, // Applied because no Retry-After header is present
    }),
  },
  "/plain": {
    status: 503,
    headers: { "content-type": "text/plain; charset=utf-8" },
    body: "Queue depth must be < 500 before new streams open.",
  },
  "/html-gateway": {
    status: 502,
    headers: { "content-type": "text/plain" },
    body: "<!DOCTYPE html><html><head><title>502 Bad Gateway</title></head><body><h1>502 Bad Gateway</h1></body></html>",
  },
}

const server = createServer((req, res) => {
  const path = new URL(req.url ?? "/", "http://127.0.0.1").pathname
  const route = routes[path]
  if (!route) {
    res.writeHead(404, { "content-type": "text/plain" })
    res.end("Not found")
    return
  }
  res.writeHead(route.status, route.headers)
  res.end(route.body)
})

await new Promise((ready) => server.listen(0, "127.0.0.1", ready))
const base = `http://127.0.0.1:${server.address().port}`
const cursor = { stream: "notes-1", afterSequence: 0 }

async function probe(path) {
  const connect = fetchFrames({
    request: () => ({ url: `${base}${path}` }),
    errorDetails: true,
  })
  try {
    await connect(cursor)
    assert.fail(`Expected ${path} to throw`)
  } catch (error) {
    return error
  }
}

try {
  // 1. 400 RFC 9457 problem+json -> rejected (fatal)
  const problem = await probe("/problem")
  assert.ok(problem instanceof ChatProtocolError)
  assert.equal(problem.code, "REQUEST_REJECTED")
  assert.equal(problem.message, "HTTP 400 request rejected.")
  assert.deepEqual(problem.http, {
    status: 400,
    body: "json",
    message: "The reading list filter must be 1 to 64 characters.",
    code: "INVALID_FILTER",
    type: "https://example.test/problems/invalid-filter",
  })

  // 2. 429 nested error with Retry-After header winning over body hint
  const rateLimit = await probe("/rate-limit")
  assert.ok(rateLimit instanceof StreamInterruptedError)
  assert.equal(rateLimit.code, "HTTP_STATUS")
  assert.equal(rateLimit.retryAfterMs, 2000)
  assert.equal(rateLimit.http?.message, "Too many sync requests for this account.")
  assert.equal(rateLimit.http?.code, "RATE_LIMITED")

  // 3. 503 with body retry hint (no Retry-After header)
  const unavailable = await probe("/unavailable")
  assert.ok(unavailable instanceof StreamInterruptedError)
  assert.equal(unavailable.code, "HTTP_STATUS")
  assert.equal(unavailable.retryAfterMs, 1500)
  assert.equal(unavailable.http?.message, "Primary notes replica is restarting.")

  // 4. 503 safe plain text with harmless '<'
  const plain = await probe("/plain")
  assert.ok(plain instanceof StreamInterruptedError)
  assert.deepEqual(plain.http, {
    status: 503,
    body: "text",
    message: "Queue depth must be < 500 before new streams open.",
  })

  // 5. 502 HTML page disguised as text/plain -> rejected as HTML, zero message surfaced
  const gateway = await probe("/html-gateway")
  assert.ok(gateway instanceof StreamInterruptedError)
  assert.deepEqual(gateway.http, { status: 502, body: "html" })
  assert.equal(gateway.http?.message, undefined)

  for (const [label, err] of [
    ["400 problem+json", problem],
    ["429 nested JSON", rateLimit],
    ["503 body retry hint", unavailable],
    ["503 plain text", plain],
    ["502 disguised HTML", gateway],
  ]) {
    const shown = err.http?.message ?? "(no safe server message)"
    const wait = err instanceof StreamInterruptedError && err.retryAfterMs !== undefined ? `, retryAfterMs=${err.retryAfterMs}` : ""
    console.log(`${label}: body=${err.http?.body}${wait}, shown=${shown}`)
  }
} finally {
  server.close()
}
