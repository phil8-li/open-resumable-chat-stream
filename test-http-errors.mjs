import test from "node:test"
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { fileURLToPath } from "node:url"
import { join } from "node:path"
import {
  ChatProtocolError,
  ReplayWindowExpiredError,
  StreamInterruptedError,
  fetchFrames,
  readResumableFrames,
} from "./dist/index.js"

const ROOT = fileURLToPath(new URL(".", import.meta.url))
const CURSOR = { stream: "chat-1", afterSequence: 0 }
const ENCODER = new TextEncoder()

function makeTrackedResponse(bodyChunks, { status = 503, headers = {}, hang = false, hangCancel = false, errorAfter = false } = {}) {
  let pulls = 0
  let cancels = 0
  let index = 0
  const stream = new ReadableStream({
    pull(controller) {
      pulls++
      if (index < bodyChunks.length) {
        const chunk = bodyChunks[index++]
        controller.enqueue(typeof chunk === "string" ? ENCODER.encode(chunk) : chunk)
        return
      }
      if (errorAfter) {
        controller.error(new Error("connection reset"))
        return
      }
      if (hang) {
        return new Promise(() => {})
      }
      controller.close()
    },
    cancel() {
      cancels++
      if (hangCancel) return new Promise(() => {})
    },
  }, { highWaterMark: 0 })
  const response = new Response(stream, { status, headers })
  return { response, stats: () => ({ pulls, cancels }) }
}

async function callFetch(response, options = {}) {
  const connect = fetchFrames({
    request: () => ({ url: "https://example.test/stream?token=secret-query" }),
    fetch: async () => response,
    ...options,
  })
  try {
    await connect(CURSOR, options.signal)
    return undefined
  } catch (error) {
    return error
  }
}

function hasLoneSurrogate(text) {
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i)
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = text.charCodeAt(i + 1)
      if (!(next >= 0xdc00 && next <= 0xdfff)) return true
      i++
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return true
    }
  }
  return false
}

test("errorDetails option validation throws INVALID_OPTIONS naming errorDetails", () => {
  for (const bad of [1, 0, "true", "false", null, {}, []]) {
    assert.throws(
      () => fetchFrames({ request: () => ({ url: "/s" }), errorDetails: bad }),
      (error) => error instanceof ChatProtocolError && error.code === "INVALID_OPTIONS" && error.message.includes("errorDetails"),
    )
  }
  assert.doesNotThrow(() => fetchFrames({ request: () => ({ url: "/s" }) }))
  assert.doesNotThrow(() => fetchFrames({ request: () => ({ url: "/s" }), errorDetails: false }))
  assert.doesNotThrow(() => fetchFrames({ request: () => ({ url: "/s" }), errorDetails: true }))
})

test("off by default: exact 0.2.1 parity, zero body pulls, immediate cancel, no own http property", async () => {
  const retryStatuses = [408, 425, 429, 500, 502, 503, 504]
  const rejectStatuses = [400, 401, 403, 404, 422]

  for (const mode of [undefined, false]) {
    for (const status of retryStatuses) {
      const { response, stats } = makeTrackedResponse(
        [JSON.stringify({ message: "Overloaded", retry_after: 12 })],
        { status, headers: { "content-type": "application/json" } },
      )
      const error = await callFetch(response, mode === undefined ? {} : { errorDetails: mode })
      assert.ok(error instanceof StreamInterruptedError)
      assert.equal(error.code, "HTTP_STATUS")
      assert.equal(error.message, `HTTP ${status} response.`)
      assert.equal(error.retryAfterMs, undefined)
      assert.equal(Object.hasOwn(error, "http"), false)
      assert.equal("http" in error, false)
      assert.deepEqual(stats(), { pulls: 0, cancels: 1 })
    }

    for (const status of rejectStatuses) {
      const { response, stats } = makeTrackedResponse(
        [JSON.stringify({ error: { message: "Denied", code: "DENIED" } })],
        { status, headers: { "content-type": "application/json" } },
      )
      const error = await callFetch(response, mode === undefined ? {} : { errorDetails: mode })
      assert.ok(error instanceof ChatProtocolError)
      assert.equal(error.code, "REQUEST_REJECTED")
      assert.equal(error.message, `HTTP ${status} request rejected.`)
      assert.equal(Object.hasOwn(error, "http"), false)
      assert.equal("http" in error, false)
      assert.deepEqual(stats(), { pulls: 0, cancels: 1 })
    }

    // 200 text/html off by default
    const html200 = makeTrackedResponse(["<html><body>Login</body></html>"], {
      status: 200,
      headers: { "content-type": "text/html; charset=utf-8" },
    })
    const err200 = await callFetch(html200.response, mode === undefined ? {} : { errorDetails: mode })
    assert.ok(err200 instanceof StreamInterruptedError)
    assert.equal(err200.code, "HTTP_STATUS")
    assert.equal(err200.message, "HTTP 200 returned text/html.")
    assert.equal(Object.hasOwn(err200, "http"), false)
    assert.deepEqual(html200.stats(), { pulls: 0, cancels: 1 })

    // 410 off by default parses notice but does not set error.http
    const res410 = new Response(
      JSON.stringify({ notice: "expired", reason: "evicted", requested: 2, earliest: 5, latest: 9, message: "Gone" }),
      { status: 410, headers: { "content-type": "application/json" } },
    )
    const err410 = await callFetch(res410, mode === undefined ? {} : { errorDetails: mode })
    assert.ok(err410 instanceof ReplayWindowExpiredError)
    assert.equal(err410.earliestSequence, 5)
    assert.equal(err410.reason, "evicted")
    assert.equal(Object.hasOwn(err410, "http"), false)
  }
})

test("opt-in errorDetails across all retryable, rejected, replay-gone, and 200 text/html statuses", async () => {
  for (const status of [408, 425, 429, 500, 502, 503, 504]) {
    const res = new Response(JSON.stringify({ message: `Retryable ${status}`, code: `E_${status}` }), {
      status,
      headers: { "content-type": "application/json" },
    })
    const error = await callFetch(res, { errorDetails: true })
    assert.ok(error instanceof StreamInterruptedError)
    assert.equal(error.code, "HTTP_STATUS")
    assert.equal(error.message, `HTTP ${status} response.`)
    assert.deepEqual(error.http, { status, body: "json", message: `Retryable ${status}`, code: `E_${status}` })
  }

  for (const status of [400, 401, 403, 404, 422]) {
    const res = new Response(JSON.stringify({ error: { message: `Rejected ${status}`, code: status, type: "invalid_request" } }), {
      status,
      headers: { "content-type": "application/json" },
    })
    const error = await callFetch(res, { errorDetails: true })
    assert.ok(error instanceof ChatProtocolError)
    assert.equal(error.code, "REQUEST_REJECTED")
    assert.equal(error.message, `HTTP ${status} request rejected.`)
    assert.deepEqual(error.http, { status, body: "json", message: `Rejected ${status}`, code: status, type: "invalid_request" })
  }

  // 200 text/html with errorDetails: true
  const html200 = makeTrackedResponse(["<html><body>Captive portal</body></html>"], {
    status: 200,
    headers: { "content-type": "text/html" },
  })
  const err200 = await callFetch(html200.response, { errorDetails: true })
  assert.ok(err200 instanceof StreamInterruptedError)
  assert.equal(err200.code, "HTTP_STATUS")
  assert.equal(err200.message, "HTTP 200 returned text/html.")
  assert.deepEqual(err200.http, { status: 200, body: "html" })
  assert.equal(err200.http.message, undefined)

  // 409 and 410 with errorDetails: true preserve notice AND attach error.http
  for (const status of [409, 410]) {
    const res = new Response(
      JSON.stringify({
        notice: "expired",
        reason: "epoch",
        requested: 3,
        earliest: 1,
        latest: 12,
        epoch: "run-2",
        message: "History belongs to a new run",
      }),
      { status, headers: { "content-type": "application/json" } },
    )
    const error = await callFetch(res, { errorDetails: true })
    assert.ok(error instanceof ReplayWindowExpiredError)
    assert.equal(error.reason, "epoch")
    assert.equal(error.epoch, "run-2")
    assert.equal(error.latestSequence, 12)
    assert.deepEqual(error.http, { status, body: "json", message: "History belongs to a new run" })
  }
})

test("JSON formats, field precedence, code/type rules, and safe plain text fixtures", async () => {
  const fixtures = [
    // RFC 9457 problem+json: detail > title > message; about:blank omitted
    {
      name: "problem+json detail beats title and message",
      status: 422,
      contentType: "application/problem+json; charset=utf-8",
      body: JSON.stringify({ type: "https://example.test/probs/limit", title: "Limit hit", detail: "Too many items", message: "Fallback", code: "LIMIT" }),
      expected: { status: 422, body: "json", message: "Too many items", code: "LIMIT", type: "https://example.test/probs/limit" },
    },
    {
      name: "problem+json title beats message when detail absent; about:blank ignored",
      status: 400,
      contentType: "application/problem+json",
      body: JSON.stringify({ type: "about:blank", title: "Bad Request", message: "Lower priority" }),
      expected: { status: 400, body: "json", message: "Bad Request" },
    },
    {
      name: "problem+json falls back to message when detail and title absent",
      status: 503,
      contentType: "application/problem+json",
      body: JSON.stringify({ message: "Maintenance window" }),
      expected: { status: 503, body: "json", message: "Maintenance window" },
    },
    // Standard JSON: message > detail > error_description > error > title
    {
      name: "nested error object wins over top-level",
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({ message: "Top", code: "TOP", error: { message: "Token expired", code: "EXPIRED", type: "auth" } }),
      expected: { status: 401, body: "json", message: "Token expired", code: "EXPIRED", type: "auth" },
    },
    {
      name: "nested error object falls back to top-level code",
      status: 403,
      contentType: "application/json",
      body: JSON.stringify({ code: "FORBIDDEN_SCOPE", error: { message: "Missing read scope" } }),
      expected: { status: 403, body: "json", message: "Missing read scope", code: "FORBIDDEN_SCOPE" },
    },
    {
      name: "errors array first object",
      status: 422,
      contentType: "application/vnd.api+json",
      body: JSON.stringify({ errors: [{ detail: "Name is required", code: "REQUIRED" }, { detail: "Other" }] }),
      expected: { status: 422, body: "json", message: "Name is required", code: "REQUIRED" },
    },
    {
      name: "OAuth2 error_description + error becomes message + code",
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({ error: "invalid_token", error_description: "Access token expired" }),
      expected: { status: 401, body: "json", message: "Access token expired", code: "invalid_token" },
    },
    {
      name: "flat error string",
      status: 500,
      contentType: "text/json",
      body: JSON.stringify({ error: "Worker crashed" }),
      expected: { status: 500, body: "json", message: "Worker crashed" },
    },
    {
      name: "flat title fallback",
      status: 404,
      contentType: "application/json",
      body: JSON.stringify({ title: "Stream not found" }),
      expected: { status: 404, body: "json", message: "Stream not found" },
    },
    {
      name: "top-level JSON array yields json with no message (non-actionable shape)",
      status: 400,
      contentType: "application/json",
      body: JSON.stringify([{ message: "First problem", code: 1001 }]),
      expected: { status: 400, body: "json" },
    },
    {
      name: "top-level JSON string array yields json with no message",
      status: 500,
      contentType: "application/json",
      body: JSON.stringify(["weather", "notes"]),
      expected: { status: 500, body: "json" },
    },
    {
      name: "top-level JSON string yields json with no message",
      status: 503,
      contentType: "application/json",
      body: JSON.stringify("Upstream restarting"),
      expected: { status: 503, body: "json" },
    },
    {
      name: "top-level JSON primitive yields json with no message",
      status: 500,
      contentType: "application/json",
      body: "42",
      expected: { status: 500, body: "json" },
    },
    {
      name: "empty JSON object yields json with no message",
      status: 500,
      contentType: "application/json",
      body: "{}",
      expected: { status: 500, body: "json" },
    },
    {
      name: "code and type over 256 chars are ignored",
      status: 400,
      contentType: "application/json",
      body: JSON.stringify({ message: "Ok", code: "c".repeat(257), type: "t".repeat(257) }),
      expected: { status: 400, body: "json", message: "Ok" },
    },
    {
      name: "code and type at exactly 256 chars are kept",
      status: 400,
      contentType: "application/json",
      body: JSON.stringify({ message: "Ok", code: "c".repeat(256), type: "t".repeat(256) }),
      expected: { status: 400, body: "json", message: "Ok", code: "c".repeat(256), type: "t".repeat(256) },
    },
    {
      name: "JSON disguised as text/plain is parsed as json",
      status: 429,
      contentType: "text/plain",
      body: JSON.stringify({ message: "Slow down", code: "RATE_LIMIT" }),
      expected: { status: 429, body: "json", message: "Slow down", code: "RATE_LIMIT" },
    },
    {
      name: "JSON with missing content-type is parsed as json",
      status: 503,
      contentType: null,
      body: "  " + JSON.stringify({ detail: "Draining node" }),
      expected: { status: 503, body: "json", message: "Draining node" },
    },
    // Even comparisons and type names can hide markup
    {
      name: "a less-than sign before a space stays text",
      status: 400,
      contentType: "text/plain",
      body: "value must be < 10 and > 0",
      expected: { status: 400, body: "text", message: "value must be < 10 and > 0" },
    },
    {
      name: "refuse a generic type name",
      status: 422,
      contentType: "text/plain; charset=utf-8",
      body: "Missing <id> in List<string>",
      expected: { status: 422, body: "html" },
    },
    {
      name: "plain text with tabs and newlines collapses whitespace runs",
      status: 503,
      contentType: "text/plain",
      body: "  Line 1\n\tLine 2\r\n  ",
      expected: { status: 503, body: "text", message: "Line 1 Line 2" },
    },
    {
      name: "plain text with stray control chars strips them and keeps readable text",
      status: 429,
      contentType: "text/plain",
      body: "  Queue \u0007rebuilding.\r\n\tTry again.\b  ",
      expected: { status: 429, body: "text", message: "Queue rebuilding. Try again." },
    },
    {
      name: "plain text with missing content-type",
      status: 502,
      contentType: null,
      body: "Upstream pool empty",
      expected: { status: 502, body: "text", message: "Upstream pool empty" },
    },
    // Empty bodies
    {
      name: "empty string body -> empty",
      status: 503,
      contentType: "application/json",
      body: "",
      expected: { status: 503, body: "empty" },
    },
    {
      name: "whitespace-only body -> empty",
      status: 503,
      contentType: "text/plain",
      body: "  \n\t\r\n ",
      expected: { status: 503, body: "empty" },
    },
    // Broken JSON & control chars -> unusable
    {
      name: "broken application/json -> unusable",
      status: 500,
      contentType: "application/json",
      body: '{"message":"unterminated',
      expected: { status: 500, body: "unusable" },
    },
    {
      name: "broken JSON disguised as text/plain -> unusable (never shown as raw text)",
      status: 500,
      contentType: "text/plain",
      body: '{"message":"broken json',
      expected: { status: 500, body: "unusable" },
    },
    {
      name: "control-only text/plain -> unusable",
      status: 400,
      contentType: "text/plain",
      body: "\u0001\u0002\u0007\u001b\u001f\u007f",
      expected: { status: 400, body: "unusable" },
    },
    {
      name: "NUL byte in text/plain -> unusable",
      status: 400,
      contentType: "text/plain",
      body: "Bad\u0000input",
      expected: { status: 400, body: "unusable" },
    },
    {
      name: "NUL byte in JSON message -> message dropped",
      status: 400,
      contentType: "application/json",
      body: JSON.stringify({ message: "Bad\u0000input", detail: "Clean detail" }),
      expected: { status: 400, body: "json", message: "Clean detail" },
    },
  ]

  for (const fx of fixtures) {
    const headers = fx.contentType === null ? {} : { "content-type": fx.contentType }
    const res = new Response(fx.body, { status: fx.status, headers })
    const error = await callFetch(res, { errorDetails: true })
    assert.deepEqual(error.http, fx.expected, fx.name)
  }

  // response.body === null -> empty
  const nullBodyRes = new Response(null, { status: 503, headers: { "content-type": "text/plain" } })
  const nullErr = await callFetch(nullBodyRes, { errorDetails: true })
  assert.deepEqual(nullErr.http, { status: 503, body: "empty" })

  // Unsupported media types are not read at all
  for (const ct of ["text/event-stream", "application/x-ndjson", "image/png", "text/css"]) {
    const { response, stats } = makeTrackedResponse(["some body"], { status: 503, headers: { "content-type": ct } })
    const error = await callFetch(response, { errorDetails: true })
    assert.deepEqual(error.http, { status: 503, body: "unusable" }, ct)
    assert.deepEqual(stats(), { pulls: 0, cancels: 1 }, ct)
  }

  // application/octet-stream, application/xml, text/xml: never surface text, sniff markup as html
  for (const ct of ["application/octet-stream", "application/xml", "text/xml"]) {
    const plainRes = new Response("plain non-markup text", { status: 503, headers: { "content-type": ct } })
    const plainErr = await callFetch(plainRes, { errorDetails: true })
    assert.deepEqual(plainErr.http, { status: 503, body: "unusable" }, `${ct} non-markup`)

    const markupRes = new Response("<html><body>503</body></html>", { status: 503, headers: { "content-type": ct } })
    const markupErr = await callFetch(markupRes, { errorDetails: true })
    assert.deepEqual(markupErr.http, { status: 503, body: "html" }, `${ct} markup`)
  }
})

test("header vs body precedence: status, Retry-After, and HTML", async () => {
  // 1. Status alone decides retry vs reject
  const err503 = await callFetch(
    new Response(JSON.stringify({ retryable: false, status: 400, message: "Backend busy" }), {
      status: 503,
      headers: { "content-type": "application/json" },
    }),
    { errorDetails: true },
  )
  assert.ok(err503 instanceof StreamInterruptedError)
  assert.equal(err503.code, "HTTP_STATUS")
  assert.equal(err503.http.status, 503)
  assert.equal(err503.http.message, "Backend busy")

  const err400 = await callFetch(
    new Response(JSON.stringify({ retryable: true, status: 503, retry_after: 5, message: "Invalid field" }), {
      status: 400,
      headers: { "content-type": "application/json" },
    }),
    { errorDetails: true },
  )
  assert.ok(err400 instanceof ChatProtocolError)
  assert.equal(err400.code, "REQUEST_REJECTED")
  assert.equal(err400.http.status, 400)
  assert.equal(err400.http.message, "Invalid field")
  assert.equal("retryAfterMs" in err400, false)

  // 2. Valid Retry-After header ALWAYS beats body retry hint (even when shorter or 0)
  const errHeaderWinsShort = await callFetch(
    new Response(JSON.stringify({ message: "Slow down", retry_after: 60 }), {
      status: 429,
      headers: { "content-type": "application/json", "retry-after": "2" },
    }),
    { errorDetails: true },
  )
  assert.equal(errHeaderWinsShort.retryAfterMs, 2000)

  const errHeaderWinsZero = await callFetch(
    new Response(JSON.stringify({ message: "Slow down", retry_after_ms: 9000 }), {
      status: 429,
      headers: { "content-type": "application/json", "retry-after": "0" },
    }),
    { errorDetails: true },
  )
  assert.equal(errHeaderWinsZero.retryAfterMs, 0)

  const futureDate = new Date(Date.now() + 5000).toUTCString()
  const errDateHeaderWins = await callFetch(
    new Response(JSON.stringify({ message: "Wait", retry_after_ms: 90_000 }), {
      status: 503,
      headers: { "content-type": "application/json", "retry-after": futureDate },
    }),
    { errorDetails: true },
  )
  assert.ok(errDateHeaderWins.retryAfterMs >= 0 && errDateHeaderWins.retryAfterMs <= 7000)

  // Body retry hints apply when Retry-After header is absent or unparseable (including negative "-1")
  const hintCases = [
    { body: { retry_after_ms: 1500 }, header: null, expected: 1500 },
    { body: { retryAfterMs: 2500.2 }, header: "not-a-date", expected: 2501 },
    { body: { retryAfterMs: 3750 }, header: "-1", expected: 3750 },
    { body: { retry_after: 4 }, header: "-5", expected: 4000 },
    { body: { retryAfter: 1.5 }, header: "", expected: 1500 },
    { body: { error: { retry_after: 3 }, retry_after: 99 }, header: null, expected: 3000 },
    { body: { retry_after_ms: 0 }, header: null, expected: 0 },
    { body: { retry_after: 99_999_999 }, header: null, expected: 0x7fffffff },
    { body: { retry_after: -5 }, header: null, expected: undefined },
    { body: { retry_after: "30" }, header: null, expected: undefined },
    { body: { retryAfterMs: "5000" }, header: null, expected: undefined },
    { body: { retry_after: "soon" }, header: null, expected: undefined },
  ]
  for (const hc of hintCases) {
    const headers = { "content-type": "application/json" }
    if (hc.header !== null) headers["retry-after"] = hc.header
    const err = await callFetch(new Response(JSON.stringify(hc.body), { status: 503, headers }), { errorDetails: true })
    assert.equal(err.retryAfterMs, hc.expected, JSON.stringify(hc))
  }

  // 3. HTML / XHTML / SVG Content-Type ALWAYS wins
  for (const ct of ["text/html", "text/html; charset=utf-8", "application/xhtml+xml", "image/svg+xml"]) {
    const res = new Response(JSON.stringify({ message: "Looks like JSON but header says markup" }), {
      status: 502,
      headers: { "content-type": ct },
    })
    const error = await callFetch(res, { errorDetails: true })
    assert.deepEqual(error.http, { status: 502, body: "html" }, ct)
    assert.equal(error.http.message, undefined)
  }

  // 4. HTML markup sniffed in body ALWAYS wins regardless of Content-Type
  const htmlBodies = [
    ["text/plain", "<!DOCTYPE html><html><body><h1>502 Bad Gateway</h1></body></html>"],
    ["application/json", "<html><head><title>503</title></head><body>Busy</body></html>"],
    [null, "<!-- nginx --><div>Service Unavailable</div>"],
    ["text/plain", "<p>503 Service Temporarily Unavailable"],
    ["text/plain", "<h1>Gateway Timeout"],
    ["text/plain", "<div class='err'>Overloaded"],
    ["text/plain", "<?xml version=\"1.0\"?><error>bad</error>"],
    ["text/plain", "<![CDATA[error]]>"],
    ["text/plain", "&lt;html&gt;&lt;body&gt;502 Bad Gateway&lt;/body&gt;&lt;/html&gt;"],
    ["text/plain", "&#60;script&#62;alert(1)&#60;/script&#62;"],
    ["text/plain", "&#x3c;div&#x3e;Maintenance&#x3c;/div&#x3e;"],
    ["text/plain", "\uFEFF   <html><body>BOM HTML</body></html>"],
    ["application/json", JSON.stringify("<html><body>502 Bad Gateway</body></html>")],
  ]
  for (const [ct, body] of htmlBodies) {
    const headers = ct === null ? {} : { "content-type": ct }
    const error = await callFetch(new Response(body, { status: 502, headers }), { errorDetails: true })
    assert.equal(error.http.body, "html", `${ct}: ${body.slice(0, 40)}`)
    assert.equal(error.http.message, undefined, `${ct}: ${body.slice(0, 40)}`)
  }

  // HTML inside JSON fields is never surfaced as message
  const htmlInJson = await callFetch(
    new Response(JSON.stringify({ error: { message: "<html><body>502</body></html>", code: "UPSTREAM" } }), {
      status: 502,
      headers: { "content-type": "application/json" },
    }),
    { errorDetails: true },
  )
  assert.equal(htmlInJson.http.message, undefined)
  assert.equal(htmlInJson.http.code, "UPSTREAM")

  // HTML in first JSON field falls back to clean second field
  const htmlFallback = await callFetch(
    new Response(JSON.stringify({ message: "<b>Bad Gateway</b>", detail: "Upstream gateway timed out" }), {
      status: 502,
      headers: { "content-type": "application/json" },
    }),
    { errorDetails: true },
  )
  assert.equal(htmlFallback.http.message, "Upstream gateway timed out")
})

test("oversized bodies: exact 16,384 vs 16,385 bytes, 64 KiB, 1 MiB stop reading and cancel", async () => {
  // Exact 16,384 bytes -> NOT truncated
  const exact = "a".repeat(16_384)
  const errExact = await callFetch(new Response(exact, { status: 503, headers: { "content-type": "text/plain" } }), {
    errorDetails: true,
  })
  assert.equal(errExact.http.body, "text")
  assert.equal(errExact.http.message.length, 16_384)
  assert.equal(errExact.http.truncated, undefined)

  // 16,384 bytes + trailing empty chunk + EOF -> NOT truncated
  const exactWithEmpty = makeTrackedResponse([exact, new Uint8Array(0)], {
    status: 503,
    headers: { "content-type": "text/plain" },
  })
  const errExactEmpty = await callFetch(exactWithEmpty.response, { errorDetails: true })
  assert.equal(errExactEmpty.http.body, "text")
  assert.equal(errExactEmpty.http.message.length, 16_384)
  assert.equal(errExactEmpty.http.truncated, undefined)

  // Exact 16,385 bytes in 1 chunk -> truncated: true
  const err16385One = await callFetch(
    new Response("b".repeat(16_385), { status: 503, headers: { "content-type": "text/plain" } }),
    { errorDetails: true },
  )
  assert.equal(err16385One.http.body, "text")
  assert.equal(err16385One.http.message.length, 16_384)
  assert.equal(err16385One.http.truncated, true)

  // Exact 16,385 bytes in 2 chunks (16,384 + 1) -> truncated: true
  const split16385 = makeTrackedResponse(["c".repeat(16_384), "d"], {
    status: 503,
    headers: { "content-type": "text/plain" },
  })
  const err16385Two = await callFetch(split16385.response, { errorDetails: true })
  assert.equal(err16385Two.http.body, "text")
  assert.equal(err16385Two.http.message, "c".repeat(16_384))
  assert.equal(err16385Two.http.truncated, true)
  assert.equal(split16385.stats().cancels, 1)

  // 64 KiB and 1 MiB bodies in 4 KiB chunks: stops at 5 pulls (20 KiB max), cancels stream
  for (const totalBytes of [65_536, 1_048_576]) {
    const chunkSize = 4096
    const totalChunks = totalBytes / chunkSize
    let pulls = 0
    let cancels = 0
    const stream = new ReadableStream({
      pull(controller) {
        pulls++
        if (pulls <= totalChunks) {
          controller.enqueue(new Uint8Array(chunkSize).fill(65))
        } else {
          controller.close()
        }
      },
      cancel() {
        cancels++
      },
    })
    const res = new Response(stream, { status: 503, headers: { "content-type": "text/plain" } })
    const err = await callFetch(res, { errorDetails: true })
    assert.equal(err.http.body, "text")
    assert.equal(err.http.message.length, 16_384)
    assert.equal(err.http.truncated, true)
    assert.equal(cancels, 1)
    // 4 chunks fill 16,384 bytes; 5th chunk triggers byteLength > room (0) and breaks!
    assert.ok(pulls <= 6, `expected <= 6 pulls for ${totalBytes}B body, got ${pulls}`)
  }

  // Oversized JSON (> 16 KiB) -> unusable + truncated: true, never surfaces broken JSON text
  const bigJson = makeTrackedResponse([`{"message":"${"x".repeat(20_000)}"}`], {
    status: 500,
    headers: { "content-type": "application/json" },
  })
  const errBigJson = await callFetch(bigJson.response, { errorDetails: true })
  assert.equal(errBigJson.http.body, "unusable")
  assert.equal(errBigJson.http.truncated, true)
  assert.equal(errBigJson.http.message, undefined)
  assert.equal(bigJson.stats().cancels, 1)

  // Oversized HTML (> 16 KiB) -> html + truncated: true, zero message
  const bigHtml = makeTrackedResponse([`<html><body>${"h".repeat(20_000)}</body></html>`], {
    status: 502,
    headers: { "content-type": "text/html" },
  })
  const errBigHtml = await callFetch(bigHtml.response, { errorDetails: true })
  assert.deepEqual(errBigHtml.http, { status: 502, body: "html", truncated: true })
  assert.equal(bigHtml.stats().cancels, 1)
})

test("multi-byte UTF-8 split across chunks and cut right across byte 16,383..16,385", async () => {
  // 1. Every single 1-byte split of text containing 2-, 3-, and 4-byte UTF-8 characters
  const sample = "Café 中 🌍 naïve 日本語 🚀"
  const raw = ENCODER.encode(sample)
  for (let cut = 1; cut < raw.byteLength; cut++) {
    const { response } = makeTrackedResponse([raw.subarray(0, cut), raw.subarray(cut)], {
      status: 503,
      headers: { "content-type": "text/plain" },
    })
    const err = await callFetch(response, { errorDetails: true })
    assert.equal(err.http.body, "text")
    assert.equal(err.http.message, sample)
    assert.equal(err.http.truncated, undefined)
  }

  // 2. 2-byte, 3-byte, and 4-byte characters cut across the 16,384-byte limit
  const chars = [
    { name: "2-byte é", ch: "é", bytes: 2 },
    { name: "3-byte 中", ch: "中", bytes: 3 },
    { name: "4-byte 🌍", ch: "🌍", bytes: 4 },
  ]
  for (const { name, ch, bytes } of chars) {
    for (let keepBytes = 1; keepBytes < bytes; keepBytes++) {
      const prefixLen = 16_384 - keepBytes
      const body = "a".repeat(prefixLen) + ch + "tail"
      const encoded = ENCODER.encode(body)
      assert.ok(encoded.byteLength > 16_384)
      // Also split the chunk right inside the character
      const res = new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(encoded.subarray(0, 16_384))
            controller.enqueue(encoded.subarray(16_384))
            controller.close()
          },
        }),
        { status: 503, headers: { "content-type": "text/plain" } },
      )
      const err = await callFetch(res, { errorDetails: true })
      assert.equal(err.http.body, "text", `${name} keep=${keepBytes}`)
      assert.equal(err.http.truncated, true, `${name} keep=${keepBytes}`)
      assert.equal(err.http.message, "a".repeat(prefixLen), `${name} keep=${keepBytes}`)
      assert.equal(err.http.message.includes("\uFFFD"), false, `${name} keep=${keepBytes}`)
      assert.equal(hasLoneSurrogate(err.http.message), false, `${name} keep=${keepBytes}`)
    }
  }

  // 3. Leading UTF-8 BOM before JSON, plain text, and HTML
  const bom = Uint8Array.of(0xef, 0xbb, 0xbf)
  const bomJson = new Uint8Array([...bom, ...ENCODER.encode(JSON.stringify({ message: "With BOM" }))])
  const errBomJson = await callFetch(new Response(bomJson, { status: 400, headers: { "content-type": "application/json" } }), {
    errorDetails: true,
  })
  assert.deepEqual(errBomJson.http, { status: 400, body: "json", message: "With BOM" })

  const bomHtml = new Uint8Array([...bom, ...ENCODER.encode("<!doctype html><html><body>502</body></html>")])
  const errBomHtml = await callFetch(new Response(bomHtml, { status: 502, headers: { "content-type": "text/plain" } }), {
    errorDetails: true,
  })
  assert.deepEqual(errBomHtml.http, { status: 502, body: "html" })
})

test("invalid UTF-8 and binary bodies are handled safely as unusable", async () => {
  const badPayloads = [
    ["lone 0xFF", Uint8Array.of(0xff)],
    ["lone continuation 0x80", Uint8Array.of(0x41, 0x80, 0x42)],
    ["overlong slash", Uint8Array.of(0xc0, 0xaf)],
    ["UTF-16 surrogate in UTF-8", Uint8Array.of(0xed, 0xa0, 0x80)],
    ["truncated 4-byte char at clean EOF", Uint8Array.of(0x48, 0x69, 0xf0, 0x9f)],
    ["PNG magic bytes", Uint8Array.of(0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)],
    ["gzip magic bytes", Uint8Array.of(0x1f, 0x8b, 0x08, 0x00, 0xff, 0xfe)],
    ["invalid byte at 16,384 limit", new Uint8Array([...new Uint8Array(16_383).fill(65), 0xff, 66])],
  ]
  for (const [name, bytes] of badPayloads) {
    for (const ct of ["text/plain", "application/json", null]) {
      const headers = ct === null ? {} : { "content-type": ct }
      const err = await callFetch(new Response(bytes, { status: 500, headers }), { errorDetails: true })
      assert.equal(err.http.body, "unusable", `${name} (${ct})`)
      assert.equal(err.http.message, undefined, `${name} (${ct})`)
    }
  }
})

test("slow/hanging body timeout, empty-chunk flood, never-settling cancel, broken connection, and AbortSignal", async () => {
  // 1. Hanging body times out around 1,000 ms and cancels reader
  {
    const { response, stats } = makeTrackedResponse([], {
      status: 503,
      headers: { "content-type": "text/plain" },
      hang: true,
    })
    const start = performance.now()
    const err = await callFetch(response, { errorDetails: true })
    const elapsed = performance.now() - start
    assert.ok(err instanceof StreamInterruptedError)
    assert.deepEqual(err.http, { status: 503, body: "unusable" })
    assert.equal(stats().cancels, 1)
    assert.ok(elapsed >= 900 && elapsed < 3000, `expected ~1000ms timeout, got ${elapsed}ms`)
  }

  // 2. Partial plain text then hang -> unusable (half text never shown)
  {
    const { response, stats } = makeTrackedResponse(["Halfway message"], {
      status: 503,
      headers: { "content-type": "text/plain" },
      hang: true,
    })
    const err = await callFetch(response, { errorDetails: true })
    assert.deepEqual(err.http, { status: 503, body: "unusable" })
    assert.equal(stats().cancels, 1)
  }

  // 3. Complete JSON then hang -> complete JSON IS used after timeout
  {
    const { response, stats } = makeTrackedResponse([JSON.stringify({ message: "Complete before hang", code: "BUSY" })], {
      status: 503,
      headers: { "content-type": "application/json" },
      hang: true,
    })
    const err = await callFetch(response, { errorDetails: true })
    assert.deepEqual(err.http, { status: 503, body: "json", message: "Complete before hang", code: "BUSY" })
    assert.equal(stats().cancels, 1)
  }

  // 4. Endless empty chunks -> exits on deadline without spinning forever
  {
    let cancels = 0
    const stream = new ReadableStream({
      async pull(controller) {
        await new Promise((r) => setTimeout(r, 10))
        controller.enqueue(new Uint8Array(0))
      },
      cancel() {
        cancels++
      },
    })
    const start = performance.now()
    const err = await callFetch(new Response(stream, { status: 503, headers: { "content-type": "text/plain" } }), {
      errorDetails: true,
    })
    const elapsed = performance.now() - start
    assert.deepEqual(err.http, { status: 503, body: "unusable" })
    assert.equal(cancels, 1)
    assert.ok(elapsed < 3000, `expected bounded deadline exit, got ${elapsed}ms`)
  }

  // 5. Never-settling cancel() does not hang fetchFrames
  {
    const { response, stats } = makeTrackedResponse(["x".repeat(20_000)], {
      status: 503,
      headers: { "content-type": "text/plain" },
      hangCancel: true,
    })
    const start = performance.now()
    const err = await callFetch(response, { errorDetails: true })
    const elapsed = performance.now() - start
    assert.equal(err.http.body, "text")
    assert.equal(err.http.truncated, true)
    assert.equal(stats().cancels, 1)
    assert.ok(elapsed < 500, `never-settling cancel should not block, took ${elapsed}ms`)
  }

  // 6. Connection error mid-body: partial plain text -> unusable; complete JSON -> kept
  {
    const brokenText = makeTrackedResponse(["Partial text"], {
      status: 502,
      headers: { "content-type": "text/plain" },
      errorAfter: true,
    })
    const errText = await callFetch(brokenText.response, { errorDetails: true })
    assert.deepEqual(errText.http, { status: 502, body: "unusable" })

    const brokenJson = makeTrackedResponse([JSON.stringify({ message: "Sent before reset" })], {
      status: 502,
      headers: { "content-type": "application/json" },
      errorAfter: true,
    })
    const errJson = await callFetch(brokenJson.response, { errorDetails: true })
    assert.deepEqual(errJson.http, { status: 502, body: "json", message: "Sent before reset" })
  }

  // 7. AbortSignal mid-body-read cancels promptly, throws exact signal.reason, cleans up listener
  {
    const controller = new AbortController()
    const reason = new Error("caller cancelled mid-body")
    let added = 0
    let removed = 0
    const origAdd = controller.signal.addEventListener.bind(controller.signal)
    const origRemove = controller.signal.removeEventListener.bind(controller.signal)
    controller.signal.addEventListener = (...args) => {
      added++
      return origAdd(...args)
    }
    controller.signal.removeEventListener = (...args) => {
      removed++
      return origRemove(...args)
    }

    const { response, stats } = makeTrackedResponse(["start"], {
      status: 503,
      headers: { "content-type": "text/plain" },
      hang: true,
    })
    setTimeout(() => controller.abort(reason), 40)
    const start = performance.now()
    const err = await callFetch(response, { errorDetails: true, signal: controller.signal })
    const elapsed = performance.now() - start
    assert.equal(err, reason)
    assert.equal(stats().cancels, 1)
    assert.ok(elapsed < 500, `abort should reject promptly, took ${elapsed}ms`)
    assert.equal(added, removed, "abort listener must be cleaned up with zero leaks")
  }

  // 8. Already-aborted signal before body read rejects immediately without reading
  {
    const controller = new AbortController()
    const reason = new Error("already aborted")
    controller.abort(reason)
    const { response, stats } = makeTrackedResponse(["should not read"], {
      status: 503,
      headers: { "content-type": "text/plain" },
    })
    const err = await callFetch(response, { errorDetails: true, signal: controller.signal })
    assert.equal(err, reason)
    assert.equal(stats().pulls, 0)
    assert.equal(stats().cancels, 1)
  }
})

test("Invariant 9: stream event payloads never appear in errors, stats, or diagnostics", async () => {
  // 1. Single NDJSON stream frame in error body -> unusable
  const frameErr = await callFetch(
    new Response(JSON.stringify({ stream: "notes-1", sequence: 7, data: { text: "PRIVATE_PAYLOAD" } }), {
      status: 500,
      headers: { "content-type": "application/json" },
    }),
    { errorDetails: true },
  )
  assert.deepEqual(frameErr.http, { status: 500, body: "unusable" })
  assert.equal(frameErr.message.includes("PRIVATE_PAYLOAD"), false)

  // 2. Multi-line NDJSON stream frames in error body -> unusable
  const ndjsonErr = await callFetch(
    new Response(
      '{"stream":"notes-1","sequence":1,"data":"SECRET_1"}\n{"stream":"notes-1","sequence":2,"data":"SECRET_2"}\n',
      { status: 500, headers: { "content-type": "text/plain" } },
    ),
    { errorDetails: true },
  )
  assert.deepEqual(ndjsonErr.http, { status: 500, body: "unusable" })

  // 3. SSE stream lines in error body -> unusable
  const sseErr = await callFetch(
    new Response("event: message\ndata: {\"text\":\"SECRET_SSE\"}\n\n", {
      status: 502,
      headers: { "content-type": "text/plain" },
    }),
    { errorDetails: true },
  )
  assert.deepEqual(sseErr.http, { status: 502, body: "unusable" })

  // 4. End-to-end with readResumableFrames: error.message, stats(), and diagnostics contain zero body/URL text
  const diagnostics = []
  const connect = fetchFrames({
    request: () => ({ url: "https://example.test/stream?secret=TOP_SECRET_URL" }),
    fetch: async () =>
      new Response(JSON.stringify({ message: "BODY_TEXT_ONLY_IN_HTTP" }), {
        status: 401,
        headers: { "content-type": "application/json" },
      }),
    errorDetails: true,
  })
  const stream = readResumableFrames(connect, {
    cursor: CURSOR,
    parse: (v) => v,
    onDiagnostic: (ev) => diagnostics.push(ev),
  })
  let caught
  try {
    await stream.next()
  } catch (error) {
    caught = error
  }
  assert.ok(caught instanceof ChatProtocolError)
  assert.equal(caught.message, "HTTP 401 request rejected.")
  assert.equal(caught.http.message, "BODY_TEXT_ONLY_IN_HTTP")
  const diagJson = JSON.stringify(diagnostics)
  const statsJson = JSON.stringify(stream.stats())
  assert.equal(diagJson.includes("BODY_TEXT_ONLY_IN_HTTP"), false)
  assert.equal(diagJson.includes("TOP_SECRET_URL"), false)
  assert.equal(diagJson.includes("http"), false)
  assert.equal(statsJson.includes("BODY_TEXT_ONLY_IN_HTTP"), false)
  assert.equal(statsJson.includes("TOP_SECRET_URL"), false)
})

test("self-contained 1,000-response labeled HTTP error classification suite (0 FP, 0 FN, 0 HTML-as-text)", async () => {
  const cases = []
  const add = (spec) => cases.push(spec)

  const retryStatuses = [408, 425, 429, 500, 502, 503, 504]
  const rejectStatuses = [400, 401, 403, 404, 422]

  // 150 RFC 9457 problem+json cases
  for (let i = 0; i < 150; i++) {
    const status = i % 2 === 0 ? retryStatuses[i % retryStatuses.length] : rejectStatuses[i % rejectStatuses.length]
    const action = retryStatuses.includes(status) ? "retry" : "reject"
    const hasDetail = i % 3 !== 0
    const hasTitle = i % 5 !== 0
    const type = i % 4 === 0 ? "about:blank" : `https://example.test/e/${i}`
    const payload = {
      type,
      ...(hasTitle ? { title: `Problem title ${i}` } : {}),
      ...(hasDetail ? { detail: `Problem detail ${i}` } : {}),
      message: `Problem message ${i}`,
      code: i % 2 === 0 ? `P_${i}` : 2000 + i,
    }
    add({
      status,
      headers: { "content-type": "application/problem+json; charset=utf-8" },
      body: JSON.stringify(payload),
      action,
      expectedBody: "json",
      expectMessage: true,
      expectedMessage: hasDetail ? `Problem detail ${i}` : hasTitle ? `Problem title ${i}` : `Problem message ${i}`,
      isHtml: false,
    })
  }

  // 150 nested/flat JSON error cases with Retry-After vs body precedence
  for (let i = 0; i < 150; i++) {
    const status = i < 90 ? retryStatuses[i % retryStatuses.length] : rejectStatuses[i % rejectStatuses.length]
    const action = retryStatuses.includes(status) ? "retry" : "reject"
    const headerRetry = i % 3 === 0 ? "3" : i % 3 === 1 ? "invalid-date" : null
    const bodyRetry = (i % 7) + 1
    const payload =
      i % 4 === 0
        ? { error: { message: `Nested msg ${i}`, code: `N_${i}`, retry_after: bodyRetry } }
        : i % 4 === 1
          ? { errors: [{ message: `Array msg ${i}`, retryAfterMs: bodyRetry * 100 }] }
          : i % 4 === 2
            ? { error: `oauth_err_${i}`, error_description: `OAuth desc ${i}`, retry_after: bodyRetry }
            : { message: `Flat msg ${i}`, retryable: action === "reject", status: action === "retry" ? 400 : 503 }
    const headers = { "content-type": i % 5 === 0 ? "text/plain" : "application/json" }
    if (headerRetry !== null) headers["retry-after"] = headerRetry
    let expectedRetryMs = undefined
    if (action === "retry") {
      if (headerRetry === "3") expectedRetryMs = 3000
      else if (i % 4 === 0 || i % 4 === 2) expectedRetryMs = bodyRetry * 1000
      else if (i % 4 === 1) expectedRetryMs = bodyRetry * 100
    }
    const expectedMessage =
      i % 4 === 0 ? `Nested msg ${i}` : i % 4 === 1 ? `Array msg ${i}` : i % 4 === 2 ? `OAuth desc ${i}` : `Flat msg ${i}`
    add({
      status,
      headers,
      body: JSON.stringify(payload),
      action,
      expectedBody: "json",
      expectMessage: true,
      expectedMessage,
      expectedRetryMs,
      isHtml: false,
    })
  }

  // 150 plain text cases (including refused angle brackets, UTF-8, and > 16 KiB truncation)
  for (let i = 0; i < 150; i++) {
    const status = i % 2 === 0 ? retryStatuses[i % retryStatuses.length] : rejectStatuses[i % rejectStatuses.length]
    const action = retryStatuses.includes(status) ? "retry" : "reject"
    const oversized = i % 10 === 0
    const text = oversized
      ? `Long error ${i}: ${"x".repeat(17_000)}`
      : i % 3 === 0
        ? `Parameter count must be < ${i + 10}`
        : i % 3 === 1
          ? `Missing <key_${i}> in Map<string, number>`
          : `Service notice ${i} café 中 🌍`
    add({
      status,
      headers: i % 4 === 0 ? {} : { "content-type": "text/plain; charset=utf-8" },
      body: text,
      action,
      expectedBody: /<\S/.test(text) ? "html" : "text",
      expectMessage: !/<\S/.test(text),
      expectedMessage: /<\S/.test(text) ? undefined : oversized ? text.slice(0, 16_384) : text,
      expectedTruncated: oversized ? true : undefined,
      isHtml: /<\S/.test(text),
    })
  }

  // 250 HTML cases (declared HTML, disguised HTML, entity-escaped HTML, HTML inside JSON, 200 text/html)
  for (let i = 0; i < 250; i++) {
    const variant = i % 10
    if (variant === 0) {
      add({
        status: 200,
        headers: { "content-type": "text/html" },
        body: `<html><body>Sign in ${i}</body></html>`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 1) {
      add({
        status: 502,
        headers: { "content-type": "text/html; charset=utf-8" },
        body: JSON.stringify({ message: `Fake JSON under HTML header ${i}` }),
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 2) {
      add({
        status: 503,
        headers: { "content-type": "application/xhtml+xml" },
        body: `<html xmlns="http://www.w3.org/1999/xhtml"><body>Busy ${i}</body></html>`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 3) {
      add({
        status: 502,
        headers: { "content-type": "text/plain" },
        body: `<!DOCTYPE html><html><body><h1>502 Bad Gateway ${i}</h1></body></html>`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 4) {
      add({
        status: 503,
        headers: { "content-type": "application/json" },
        body: `<html><head><title>503</title></head><body>Proxy ${i}</body></html>`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 5) {
      add({
        status: 504,
        headers: {},
        body: `<!-- gateway ${i} --><div>Timeout</div>`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 6) {
      add({
        status: 403,
        headers: { "content-type": "text/plain" },
        body: `&lt;html&gt;&lt;body&gt;Blocked ${i}&lt;/body&gt;&lt;/html&gt;`,
        action: "reject",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 7) {
      add({
        status: 502,
        headers: { "content-type": "text/plain" },
        body: `<p>Truncated gateway page ${i}`,
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    } else if (variant === 8) {
      add({
        status: 502,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ error: { message: `<div>Bad gateway ${i}</div>` } }),
        action: "retry",
        expectedBody: "json",
        expectMessage: false,
        isHtml: true,
      })
    } else {
      add({
        status: 503,
        headers: { "content-type": "application/json" },
        body: JSON.stringify(`<html><body>Maintenance ${i}</body></html>`),
        action: "retry",
        expectedBody: "html",
        expectMessage: false,
        isHtml: true,
      })
    }
  }

  // 200 unusable / empty / stream-event / binary / unsupported CT cases
  for (let i = 0; i < 200; i++) {
    const status = i % 2 === 0 ? retryStatuses[i % retryStatuses.length] : rejectStatuses[i % rejectStatuses.length]
    const action = retryStatuses.includes(status) ? "retry" : "reject"
    const variant = i % 8
    if (variant === 0) {
      add({ status, headers: { "content-type": "application/json" }, body: "", action, expectedBody: "empty", expectMessage: false, isHtml: false })
    } else if (variant === 1) {
      add({ status, headers: { "content-type": "application/json" }, body: `{"message":"cut ${i}`, action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else if (variant === 2) {
      add({ status, headers: { "content-type": "text/plain" }, body: Uint8Array.of(0x41, 0xff, 0xfe, i & 0x7f), action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else if (variant === 3) {
      add({ status, headers: { "content-type": "text/plain" }, body: `\u0001\u0002\u0007\u001b\u001f\u007f`, action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else if (variant === 4) {
      add({ status, headers: { "content-type": "application/json" }, body: JSON.stringify({ stream: "s", sequence: i + 1, data: "secret" }), action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else if (variant === 5) {
      add({ status, headers: { "content-type": "text/plain" }, body: `data: {"stream":"s","sequence":${i}}\n\n`, action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else if (variant === 6) {
      add({ status, headers: { "content-type": "application/octet-stream" }, body: Uint8Array.of(0x89, 0x50, 0x4e, 0x47, i & 0xff), action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    } else {
      add({ status, headers: { "content-type": "image/png" }, body: `png ${i}`, action, expectedBody: "unusable", expectMessage: false, isHtml: false })
    }
  }

  // 100 replay window expired (409/410) cases
  for (let i = 0; i < 100; i++) {
    const status = i % 2 === 0 ? 409 : 410
    const withMsg = i % 2 === 0
    const payload = {
      notice: "expired",
      reason: i % 3 === 0 ? "evicted" : i % 3 === 1 ? "epoch" : "ahead",
      requested: i,
      earliest: i + 10,
      latest: i + 50,
      ...(withMsg ? { message: `Replay expired ${i}` } : {}),
    }
    add({
      status,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
      action: "resync",
      expectedBody: "json",
      expectMessage: withMsg,
      expectedMessage: withMsg ? `Replay expired ${i}` : undefined,
      isHtml: false,
    })
  }

  assert.equal(cases.length, 1000)

  let correct = 0
  let falsePositives = 0
  let falseNegatives = 0
  let htmlAsText = 0

  for (const fx of cases) {
    const err = await callFetch(new Response(fx.body, { status: fx.status, headers: fx.headers }), { errorDetails: true })
    const actualAction =
      err instanceof ReplayWindowExpiredError
        ? "resync"
        : err instanceof StreamInterruptedError && err.code === "HTTP_STATUS"
          ? "retry"
          : err instanceof ChatProtocolError && err.code === "REQUEST_REJECTED"
            ? "reject"
            : "other"
    const hasMessage = err.http?.message !== undefined
    if (hasMessage && !fx.expectMessage) falsePositives++
    if (!hasMessage && fx.expectMessage) falseNegatives++
    if (fx.isHtml && hasMessage) htmlAsText++

    const ok =
      actualAction === fx.action &&
      err.http?.status === fx.status &&
      err.http?.body === fx.expectedBody &&
      hasMessage === fx.expectMessage &&
      (fx.expectedMessage === undefined || err.http?.message === fx.expectedMessage) &&
      (fx.expectedTruncated === undefined || err.http?.truncated === fx.expectedTruncated) &&
      (fx.expectedRetryMs === undefined || err.retryAfterMs === fx.expectedRetryMs)
    if (ok) correct++
  }

  assert.equal(falsePositives, 0)
  assert.equal(falseNegatives, 0)
  assert.equal(htmlAsText, 0)
  assert.equal(correct, 1000)
})

test("examples/http-errors.mjs runs cleanly as a child process", async () => {
  const stdout = await new Promise((resolve, reject) => {
    execFile(process.execPath, [join(ROOT, "examples/http-errors.mjs")], { cwd: ROOT, timeout: 30_000 }, (error, out, err) => {
      if (error) reject(new Error(`${err || error}\n${out}`))
      else resolve(out)
    })
  })
  assert.match(stdout, /503/)
  assert.match(stdout, /429/)
  assert.match(stdout, /400/)
  assert.match(stdout, /html/i)
})

test("errorDetails off keeps exact baseline Retry-After parsing for numeric-only non-integer headers", async () => {
  for (const [header, expectZero] of [["-1", true], ["-5", true], ["5.5", true], ["2030-01-01", false]]) {
    for (const status of [429, 503]) {
      const errOff = await callFetch(new Response("busy", { status, headers: { "retry-after": header } }))
      assert.equal(errOff.http, undefined)
      if (expectZero) {
        assert.equal(errOff.retryAfterMs, 0, `off ${status} Retry-After: ${header}`)
      } else {
        assert.ok(typeof errOff.retryAfterMs === "number" && errOff.retryAfterMs > 0, `off ${status} Retry-After: ${header}`)
      }
      const errOn = await callFetch(
        new Response(JSON.stringify({ retry_after: 7, message: "slow down" }), {
          status,
          headers: { "content-type": "application/json", "retry-after": header },
        }),
        { errorDetails: true },
      )
      assert.equal(errOn.retryAfterMs, 7000, `on ${status} Retry-After: ${header} falls back to body`)
    }
  }
})

test("markup fragments anywhere in text or JSON fields are never surfaced as error.http.message", async () => {
  const htmlFragments = [
    "503 Service Unavailable\n<p>The server is busy",
    "<strong>503 Service Unavailable",
    'Error <a href="https://e.test/login">sign in',
    "<input autofocus onfocus=alert(1)>",
    "<details open ontoggle=alert(1)>",
    "Oops <img src=x onerror=alert(1)",
    "<button>Retry",
    "<em>Temporarily unavailable",
    "<blockquote>Proxy notice",
    "<dl><dt>Error",
    "<select><option>503",
    "<video src=x>",
    "<object data=x>",
    "<embed src=x>",
    "<frameset>",
  ]
  for (const fragment of htmlFragments) {
    const textErr = await callFetch(new Response(fragment, { status: 503, headers: { "content-type": "text/plain" } }), { errorDetails: true })
    assert.equal(textErr.http?.body, "html", `text/plain: ${fragment}`)
    assert.equal(textErr.http?.message, undefined, `text/plain message: ${fragment}`)
    const jsonErr = await callFetch(
      new Response(JSON.stringify({ error: { message: fragment } }), { status: 503, headers: { "content-type": "application/json" } }),
      { errorDetails: true },
    )
    assert.equal(jsonErr.http?.message, undefined, `json message: ${fragment}`)
  }
  for (const text of ["Missing <id> in List<string>", "a<b and b>c"]) {
    const err = await callFetch(new Response(text, { status: 400, headers: { "content-type": "text/plain" } }), { errorDetails: true })
    assert.equal(err.http?.body, "html", `body: ${text}`)
    assert.equal(err.http?.message, undefined, `message: ${text}`)
  }
})

test("stream payloads after line 1, with leading spaces, or nested in JSON error are unusable", async () => {
  const cases = [
    new Response('noise\n{"stream":"s","sequence":2,"data":"SECRET"}', { status: 503, headers: { "content-type": "text/plain" } }),
    new Response("  data: SECRET", { status: 503, headers: { "content-type": "text/plain" } }),
    new Response(JSON.stringify({ error: { stream: "s", sequence: 2, data: "SECRET" } }), {
      status: 503,
      headers: { "content-type": "application/json" },
    }),
  ]
  for (const resp of cases) {
    const err = await callFetch(resp, { errorDetails: true })
    assert.equal(err.http?.body, "unusable")
    assert.equal(err.http?.message, undefined)
  }
})

test("409/410 with errorDetails stops on complete replay notice line and tolerates trailing bad UTF-8", async () => {
  const notice = '{"requested":10,"earliest":5,"latest":9,"reason":"evicted"}\n'
  const enc = new TextEncoder()
  const openStream = new ReadableStream({
    start(controller) {
      controller.enqueue(enc.encode(notice))
      // Keep stream open to prove we do not stall for 1000 ms.
    },
  })
  const t0 = performance.now()
  const openErr = await callFetch(
    new Response(openStream, { status: 410, headers: { "content-type": "application/json" } }),
    { errorDetails: true },
  )
  assert.ok(performance.now() - t0 < 600, "410 open connection returned promptly")
  assert.ok(openErr instanceof ReplayWindowExpiredError)
  assert.equal(openErr.earliestSequence, 5)
  assert.equal(openErr.latestSequence, 9)
  assert.equal(openErr.reason, "evicted")

  const noticeBytes = enc.encode(notice)
  const trailingBad = new Uint8Array(noticeBytes.byteLength + 2)
  trailingBad.set(noticeBytes, 0)
  trailingBad[noticeBytes.byteLength] = 0xff
  trailingBad[noticeBytes.byteLength + 1] = 0xfe
  const badErr = await callFetch(
    new Response(trailingBad, { status: 409, headers: { "content-type": "application/json" } }),
    { errorDetails: true },
  )
  assert.ok(badErr instanceof ReplayWindowExpiredError)
  assert.equal(badErr.earliestSequence, 5)
  assert.equal(badErr.latestSequence, 9)
  assert.equal(badErr.reason, "evicted")
})

test("markup fragments with optional attributes", async () => {
  for (const text of ["<p hidden>busy", "<code>busy", "&lt;data hidden&gt;busy"]) {
    const error = await callFetch(new Response(text, { status: 503 }), { errorDetails: true })
    assert.deepEqual(error.http, { status: 503, body: "html" })
  }
})

test("payload lines in error fields", async () => {
  for (const text of ["error\rdata: private", JSON.stringify({ message: "data: private" })]) {
    const error = await callFetch(new Response(text, { status: 503 }), { errorDetails: true })
    assert.doesNotMatch(JSON.stringify(error.http), /private/)
  }
  const labels = { code: "event: private", type: "data: private" }
  const error = await refused({ message: "data: private", ...labels })
  assert.deepEqual(error.http, { status: 503, body: "json", ...labels })
  assert.doesNotMatch(error.message, /private/)
})

test("partial retry date", async () => {
  const response = new Response('{"retry_after":12}', { status: 503, headers: { "Retry-After": "Jan 1" } })
  assert.equal((await callFetch(response, { errorDetails: true })).retryAfterMs, 12000)
})

test("preview boundary reads", async () => {
  const limit = 16_384
  for (const prefix of ["\0", "<html>", "data: private", '{"message":"', " ", "busy"]) {
    for (const extra of [0, 1, 80, 9000, 1 << 20]) {
      const preview = prefix === "busy"
      const chunks = [prefix.padEnd(limit, prefix === " " ? " " : "x")]
      if (extra) chunks.push(new Uint8Array(extra))
      const { response, stats } = makeTrackedResponse(chunks)
      const { http } = await callFetch(response, { errorDetails: true })
      assert.equal(stats().pulls, preview ? 2 : 1, JSON.stringify({ prefix, extra }))
      assert.equal(stats().cancels, preview && !extra ? 0 : 1)
      assert.equal(http.message, preview ? chunks[0] : undefined)
      if (preview) assert.equal(http.truncated, extra ? true : undefined)
    }
  }
})

test("inline markup refusal", async () => {
  for (const tag of ["a hidden", "b hidden", "A disabled", "B inert", "custom-item", "custom", "x:tag", "foo checked",
    "a href=x", "svg", "script", "i", "input disabled", "/b", "!DOCTYPE html"]) {
    for (const message of [`Oops<${tag}>denied`, `Oops&lt;${tag}&gt;denied`]) {
      for (const body of [message, JSON.stringify({ error: { message } })]) {
        const { http } = await callFetch(new Response(body, { status: 503 }), { errorDetails: true })
        assert.equal(http.message, undefined, message)
      }
    }
  }
})

test("embedded payload refusal", async () => {
  const frame = { stream: "x", sequence: 17, data: "private" }
  for (const message of [JSON.stringify(frame, null, 2), JSON.stringify(frame), JSON.stringify({ nested: frame }),
    '[{"value":"private"}]', '{"value":"private"}', 'warning: {"private":1}', 'reason: ["private"]',
    'failed: data: private', 'warning event: private', 'failed:\ndata: private', 'warning\nevent: private',
    "data: private", "event: private", '"private"', "null", "true", "123"]) {
    const inline = message === "failed: data: private" || message === "warning event: private"
    for (const body of [message, JSON.stringify({ message }), JSON.stringify({ error: { message } }),
      JSON.stringify({ errors: [{ detail: message }] })]) {
      const { http } = await callFetch(new Response(body, { status: 503 }), { errorDetails: true })
      assert.equal(http.message, inline ? message : undefined, body)
    }
  }
})

test("Retry-After calendar", async () => {
  for (const [day, valid] of [["31 Feb 2023", false], ["29 Feb 2023", false], ["29 Feb 1900", false],
    ["30 Feb 2000", false], ["31 Apr 2022", false], ["31 Jun 2021", false], ["31 Sep 2020", false],
    ["31 Nov 2019", false], ["29 Feb 2000", true], ["29 Feb 2024", true], ["30 Apr 2022", true], ["31 Dec 2023", true]]) {
    const [d, m, y] = day.split(" ")
    const weekday = new Date(`${day} 12:00:00 GMT`).toUTCString().slice(0, 3)
    const full = { Sun: "Sunday", Mon: "Monday", Tue: "Tuesday", Wed: "Wednesday", Thu: "Thursday", Fri: "Friday", Sat: "Saturday" }
    const headers = [`${weekday}, ${day} 12:00:00 GMT`, `${weekday} ${m} ${d} 12:00:00 ${y}`]
    if (y !== "1900") headers.push(`${full[weekday]}, ${d}-${m}-${y.slice(-2)} 12:00:00 GMT`)
    for (const header of headers) {
      const response = new Response('{"retry_after":12}', { status: 503, headers: { "Retry-After": header } })
      assert.equal((await callFetch(response, { errorDetails: true })).retryAfterMs, valid && !header.includes("-") ? 0 : 12000, header)
    }
  }
})

test("nested events invalidate the enclosing error", async () => {
  const event = { stream: "x", sequence: 2, data: "private" }
  for (const nested of [{ context: [event] }, { error: { cause: event } }, { errors: [{}, event] }]) {
    const body = JSON.stringify({ message: "private", ...nested })
    const { http } = await callFetch(new Response(body, { status: 503 }), { errorDetails: true })
    assert.equal(http.message, undefined)
  }
})

test("comparisons and type references follow the same rule as tags", async () => {
  for (const message of ["x<y", "a<b and b>c", "x<y or y>z", "count < 12", "Expected List<string>",
    "Missing <field> in Set<number>", "Missing <id> in List<string>", "Try later", "Quota exceeded", "Error 503"]) {
    const { http } = await callFetch(new Response(message, { status: 503 }), { errorDetails: true })
    assert.equal(http.message, /<\S/.test(message) ? undefined : message)
  }
  for (const message of ["Oops<script> in Set<number>", "Error <a> in List<string>", "List<script>", "Oops<b hidden>"]) {
    const { http } = await callFetch(new Response(message, { status: 503 }), { errorDetails: true })
    assert.equal(http.message, undefined)
  }
})

test("a less-than sign that no space follows suppresses the message", async () => {
  for (const text of ["E<p and hidden0>service offline", "X<b or disabled>busy", "a<b", "count <10",
    "List<string>", "Error<", "<div>busy", "x<y and y>z", "a<0", "A<i and hidden>offline", "Try <again>"]) {
    for (const body of [text, JSON.stringify({ message: text })]) {
      const { http } = await callFetch(new Response(body, { status: 503 }), { errorDetails: true })
      assert.equal(http.message, undefined, text)
    }
  }
})

test("error messages require a letter and reject each JSON line", async () => {
  for (const text of ["92001\n80012\n", "503 !!!", "🌍", "0.1\r-1", "busy\n0", "true\r\nretry",
    "later\rnull", "offline\n 1e-3 \nretry", 'error\n"private"', "false\nend", "busy\n-0.1", "wait\n[1]",
    "wait\n{}", "retry\ndata: 1", "event: failed"]) {
    for (const body of [text, JSON.stringify({ message: text })]) {
      const { http } = await callFetch(new Response(body, { status: 503 }), { errorDetails: true })
      assert.equal(http.message, undefined, text)
    }
  }
  for (const text of ["busy", "503 unavailable", "offline\nretry", "Échec", "中", "Δ", "Try again!", "Error 42",
    "timeout", "503 > limit"]) {
    const { http } = await callFetch(new Response(text, { status: 503 }), { errorDetails: true })
    assert.equal(http.message, text.replace("\n", " "))
  }
})

test("two-digit Retry-After years yield to body hints", async () => {
  for (const year of [2000, 2001, 2010, 2020, 2024, 2030, 2049, 2050, 2055, 2099]) {
    const day = new Date(Date.UTC(year, 3, 1)).toLocaleString("en-US", { weekday: "long", timeZone: "UTC" })
    const header = `${day}, 01-Apr-${String(year).slice(-2)} 00:00:00 GMT`
    const response = new Response('{"retry_after":12}', { status: 503, headers: { "Retry-After": header } })
    assert.equal((await callFetch(response, { errorDetails: true })).retryAfterMs, 12000, header)
  }
})

async function refused(body) {
  return callFetch(new Response(typeof body === "string" ? body : JSON.stringify(body), { status: 503 }), { errorDetails: true })
}

test("cut previews refuse possible JSON lines", async () => {
  const failures = []
  for (const prefix of ["", " ", "maintenance\n", "busy\r", "later\r\n ", "a\nb\n", "offline\n\t", "é\r ", "retry\n  ", "wait\r\n"]) {
    for (const start of ['"', "{", "[", "ordinary"]) {
      const body = prefix + start + "x".repeat(16400) + '"'
      const { http } = await refused(body)
      assert.equal(http.truncated, true)
      if ((http.message !== undefined) !== (start === "ordinary")) failures.push({ prefix, start })
    }
  }
  assert.deepEqual(failures, [])
})

test("structured labels retain numeric strings", async () => {
  const actual = [], expected = []
  for (const code of ["429", "0", "001", "-1", "1.5", "1e3", "1002", "500", "99999999999999999999", "42", "busy"]) {
    const type = code === "busy" ? "quota" : "1002"
    const fields = { code, type, message: "Quota hit" }
    for (const body of [fields, { error: fields }, { errors: [fields] }]) {
      const { http } = await refused(body)
      actual.push([http.code, http.type, http.message])
      expected.push([code, type, fields.message])
    }
  }
  assert.deepEqual(actual, expected)
})

test("nested events preserve independent retry hints and labels", async () => {
  const actual = [], expected = []
  const event = { stream: "s", sequence: 1, data: "private" }
  for (const [key, factor] of [["retry_after", 1000], ["retryAfter", 1000], ["retry_after_ms", 1], ["retryAfterMs", 1]]) {
    for (const value of [12, 0, 1.25]) {
      for (const context of [undefined, event, [event], { cause: event }]) {
        const { http, retryAfterMs } = await refused({ [key]: value, context, code: "busy", type: "quota" })
        actual.push([retryAfterMs, http.code, http.type])
        expected.push([Math.ceil(value * factor), "busy", "quota"])
      }
    }
  }
  assert.deepEqual(actual, expected)
})

test("event prefixes count only at line starts", async () => {
  const actual = [], expected = []
  for (const key of ["data", "event", "id"]) {
    for (const prefix of ["", " ", "bad\n", "bad\r", "bad\r\n  ", "Invalid meta", "Unknown ", "Missing ", "Failed ", "Check ", "Invalid "]) {
      const text = prefix + key + ": field 7 is required"
      for (const body of [text, { message: text }]) {
        actual.push((await refused(body)).http.message)
        expected.push(prefix.trim() && !/[\r\n]/.test(prefix) ? text : undefined)
      }
    }
  }
  assert.deepEqual(actual, expected)
})

test("preview lookahead skips empty chunks until bytes or EOF", async () => {
  const failures = []
  for (const prefix of ["", " ", "service unavailable\n", "busy\r", "later\r\n ", "a\nb\n", "offline\n\t", "retry\r ", "wait\n  ", "wait\r\n"]) {
    for (const quoted of [false, true]) {
      const preview = (prefix + (quoted ? '"confidential' : "offline")).padEnd(16_384, "x")
      for (const tail of [[], ['more"']]) {
        const { response } = makeTrackedResponse([preview, ...Array(1 + prefix.length % 4).fill(""), ...tail])
        const { http } = await callFetch(response, { errorDetails: true })
        const cut = tail.length > 0
        const expected = cut && quoted ? undefined : preview.trim().replace(/\s+/g, " ")
        if (http.message !== expected || Boolean(http.truncated) !== cut) failures.push({ prefix, quoted, cut })
      }
    }
  }
  assert.deepEqual(failures, [])
})

test("structured labels retain comparisons and event prefixes but reject markup", async () => {
  const failures = []
  for (const label of ["QUOTA<60", "id:limit-0", "event:busy", "data:503", "a<b", "count < 3", "List<string>",
    "429", "x&lt;5", "[quota]", "true", "retry", "<script>", "&lt;div&gt;", "<a href=x>", "</custom>"]) {
    const expected = label.startsWith("<") || label.startsWith("&lt;") ? undefined : label
    const fields = { code: label, type: label }
    for (const body of [fields, { error: fields }, { errors: [fields] }]) {
      const { http } = await refused(body)
      if (http.code !== expected || http.type !== expected) failures.push({ label, code: http.code, type: http.type })
    }
  }
  assert.deepEqual(failures, [])
})
