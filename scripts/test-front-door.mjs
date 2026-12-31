// Exercise what a reader installs, not the package self-reference in this checkout.
import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join, sep } from "node:path"
import { fileURLToPath } from "node:url"

const root = fileURLToPath(new URL("../", import.meta.url))
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^npm_/i.test(key)))
const run = (command, args, cwd = root) => execFileSync(command, args, {
  cwd, env, encoding: "utf8", timeout: 60_000, stdio: ["ignore", "pipe", "pipe"],
})
const git = (...args) => run("git", args).trim()
const manifest = dir => JSON.parse(readFileSync(join(dir, "package.json"), "utf8"))
let passed = 0
const failures = []
// Report independent gaps together: even an obsolete package can print the right sentence.
async function check(name, test) {
  try {
    await test()
    passed++
  } catch (error) {
    const detail = error.operator === "strictEqual"
      ? `expected ${JSON.stringify(error.expected)}, got ${JSON.stringify(error.actual)}` : error.message
    failures.push(`${name}: ${detail}`)
  }
}

function checkHistory(readme, pin) {
  if (!existsSync(join(root, ".git"))) {
    console.log("No Git metadata; skipping commit and example comparisons")
    return
  }
  try {
    git("cat-file", "-e", `${pin}^{commit}`)
  } catch {
    throw Error(`Missing pinned commit ${pin}; fetch the full history before checking the pin`)
  }
  try {
    git("merge-base", "--is-ancestor", pin, "HEAD")
  } catch {
    throw Error(`Pinned commit ${pin} is not an ancestor of HEAD; set the pin after merging`)
  }
  const paths = new Set([...readme.matchAll(/\bnode (?:--[\w-]+ )*([\w/.-]+\.mjs)\b/g)].map(match => match[1]))
  paths.delete("quickstart.mjs") // written by the reader
  const missing = []
  for (const path of paths) {
    try { git("cat-file", "-e", `${pin}:${path}`) } catch { missing.push(path) }
  }
  const range = `${pin}..HEAD`, files = ["--", "src/", "dist/", "package.json", "examples/"]
  const changed = git("diff", "--name-only", range, ...files)
  if (!missing.length && !changed) return
  const gaps = []
  if (missing.length) gaps.push(`README commands missing at the pin: ${missing.join(", ")}`)
  if (changed) {
    const commits = git("log", "--format=%h", range, ...files).split("\n")
    gaps.push(`${changed.split("\n").length} changed files in ${files.slice(1).join(", ")} since the pin (commits: ${commits.join(", ")})`)
  }
  throw Error(`${gaps.join("\n")}\nAfter committing the changes, run: node site/set-install-pin.mjs $(git rev-parse HEAD)`)
}

function installPackage(temp, project, mode, address, pin) {
  let source = address
  if (mode === "--offline-pin") {
    source = join(temp, "pin.tgz")
    git("archive", "--format=tar.gz", "--prefix=pkg/", `--output=${source}`, pin)
  } else if (mode === "--local") {
    // npm pack runs the same prepack build as test-pack.sh.
    const [pack] = JSON.parse(run("npm", ["pack", "--json", "--pack-destination", temp, "--cache", join(temp, "cache")]))
    source = join(temp, pack.filename)
  }
  // Keep even the tarball outside the new project. No package.json or dependencies yet.
  mkdirSync(project)
  // Explicit prefix prevents npm from installing into a project above the temporary directory.
  run("npm", ["install", source, "--prefix", project, "--cache", join(temp, "cache"),
    "--no-audit", "--no-fund", ...(mode ? ["--offline"] : [])], project)
  console.log(`Installed ${mode ?? address} in an empty directory`)
}

async function probe({ consumeDisplayed, createReplayBuffer, encode, fetchFrames, openDurableLog, readFrames, readResumableFrames }) {
  const stream = "notes", epoch = "run"
  const at = afterSequence => ({ stream, afterSequence })
  const cursor = at(0), parse = String
  const display = { display() {}, save() {} }
  await check("consumeDisplayed: mismatched reader start must reject with INVALID_CURSOR", async () => {
    const reader = readFrames((async function* () {})(), { cursor, parse })
    await assert.rejects(consumeDisplayed(reader, { ...display, cursor: at(1) }), { code: "INVALID_CURSOR" })
  })
  const log = createReplayBuffer({ stream, maxFrameBytes: 1024 })
  log.end("x".repeat(3000))
  const reader = readFrames((async function* () { yield log.page(0).bytes })(), { cursor, parse })
  const { value: delivery } = await reader.next()
  const { frame } = delivery
  await check("consumeDisplayed: joined frame.parts", async () => {
    assert.ok(frame.sequence > 1)
    assert.equal(frame.parts, frame.sequence)
    const result = await consumeDisplayed([{ frame: { ...frame }, cursor: delivery.cursor, ack: delivery.ack }], { ...display, cursor })
    assert.deepEqual(result.cursor, log.latestCursor())
  })
  await check("consumeDisplayed: multipart checkpoint beyond the last part must reject with SEQUENCE_GAP", async () => {
    const calls = []
    const invalid = { frame, cursor: at(frame.sequence + 1), ack: () => calls.push("ack") }
    await assert.rejects(consumeDisplayed([invalid], {
      cursor, display: () => calls.push("display"), save: () => calls.push("save"),
    }), { code: "SEQUENCE_GAP" })
    assert.deepEqual(calls, [])
  })
  await check("consumeDisplayed: same-epoch onResync can replace the cursor", async () => {
    const connect = fetchFrames({
      request: from => ({ url: `https://example.test/${from.afterSequence}` }),
      fetch: async url => url.endsWith("/7") ? Response.json({ reason: "ahead" }, { status: 410 })
        : new Response(encode({ stream, epoch, sequence: 2, data: "done", end: "completed" })),
    })
    const reader = readResumableFrames(connect, {
      cursor: { ...at(7), epoch }, parse, onResync: () => ({ ...at(1), epoch }),
    })
    assert.deepEqual(await consumeDisplayed(reader, display), { cursor: { ...at(2), epoch }, end: "completed" })
  })
  await check("consumeDisplayed: rollback without a snapshot must reject with INVALID_CURSOR", async () => {
    let position = at(7)
    const source = { committed: () => position, *[Symbol.iterator]() { position = at(1) } }
    await assert.rejects(consumeDisplayed(source, display), { code: "INVALID_CURSOR" })
  })

  async function refused(body, headers) {
    const connect = fetchFrames({
      errorDetails: true, request: () => ({ url: "https://example.test/" }),
      fetch: async () => typeof body === "string" ? new Response(body, { status: 503, headers })
        : Response.json(body, { status: 503, headers }),
    })
    const error = await connect(cursor).catch(error => error)
    assert.equal(error.http.status, 503)
    return error
  }
  for (const message of ["Map<string>", "Oops<script>", "busy\ntrue", "data: text", "event: text", "id: text", "503 !!!"]) {
    await check(`fetchFrames: suppress ${JSON.stringify(message)}`, async () => {
      for (const body of [message, { message }]) assert.equal((await refused(body)).http.message, undefined)
    })
  }
  await check("fetchFrames: suppress a message enclosing a JSON event", async () => {
    const body = { message: "busy", context: [{ stream, sequence: 1, data: "text" }] }
    assert.equal((await refused(body)).http.message, undefined)
  })
  await check("fetchFrames: preserve comparisons and filter labels independently", async () => {
    const message = "must be < 500"
    assert.equal((await refused(message)).http.message, message)
    for (const label of ["Map<string>", "event: busy", "429", "<script>"]) {
      const { http } = await refused({ message, code: label, type: label })
      const expected = label === "<script>" ? undefined : label
      assert.deepEqual([http.message, http.code, http.type], [message, expected, expected])
    }
  })
  for (const date of ["Monday, 01-Apr-24 00:00:00 GMT", "Wed, 30 Feb 2000 12:00:00 GMT"]) {
    await check(`fetchFrames: ignore invalid Retry-After ${date}`, async () => {
      assert.equal((await refused({ retry_after: 12 }, { "Retry-After": date })).retryAfterMs, 12000)
    })
  }
  await check("openDurableLog: missing checkpoint cursor must reject with INVALID_CURSOR", async () => {
    const store = {
      load: async () => ({ state: 0 }), readLines: async () => new Uint8Array(),
      async save() {}, async appendLines() {}, async forgetLines() {},
    }
    await assert.rejects(openDurableLog({ stream, store, initial: () => 0, apply: n => n + 1 }), { code: "INVALID_CURSOR" })
  })
}

// Imported by the temporary consumer. Its bare import and resolution both happen there.
export async function installedChecks(lib, resolved) {
  const pkg = manifest(root), project = realpathSync(process.cwd())
  const directory = join(project, "node_modules", pkg.name)
  assert.ok(realpathSync(fileURLToPath(resolved)).startsWith(directory + sep), "Package resolved outside the new project")
  const installed = manifest(directory)
  await check("package manifest and exports", async () => {
    for (const key of ["name", "version", "type", "exports", "dependencies"]) assert.deepEqual(installed[key], pkg[key], key)
    assert.deepEqual(Object.keys(lib), Object.keys(await import("../dist/index.js")))
  })
  await probe(lib)
  return { passed, failures, version: installed.version, entries: Object.keys(installed.exports).length, exports: Object.keys(lib).length }
}

async function main() {
  const [mode, extra] = process.argv.slice(2)
  if (extra !== undefined || ![undefined, "--offline-pin", "--local"].includes(mode)) {
    console.error("Usage: node scripts/test-front-door.mjs [--offline-pin | --local]")
    process.exit(2)
  }

  const readme = readFileSync(join(root, "README.md"), "utf8").replaceAll("\r\n", "\n")
  // Never execute shell text from Markdown. Accept only the documented repository and a full commit ID.
  const installs = [...readme.matchAll(/^npm install (https:\/\/codeload\.github\.com\/phil8-li\/open-resumable-chat-stream\/tar\.gz\/([0-9a-f]{40}))$/gm)]
  assert.equal(installs.length, 1, "README.md needs one pinned npm install command")
  const [, address, pin] = installs[0]
  const blocks = [...readme.matchAll(/^```(\w*)\n([\s\S]*?)^```$/gm)]
  const first = blocks.findIndex(([, language]) => language === "js")
  assert.ok(first >= 0 && blocks[first + 1]?.[1] === "text", "Expected a JavaScript example followed by its text output in README.md")
  const program = blocks[first][2], expected = blocks[first + 1][2]
  console.log(run(process.execPath, ["site/set-install-pin.mjs", "--check"]).trim())

  if (mode !== "--local") await check("install pin", () => checkHistory(readme, pin))
  const temp = mkdtempSync(join(tmpdir(), "front-door-")), project = join(temp, "consumer")
  try {
    installPackage(temp, project, mode, address, pin)
    await check("README quick start output", () => {
      writeFileSync(join(project, "quickstart.mjs"), program)
      assert.equal(run(process.execPath, ["quickstart.mjs"], project), expected)
      console.log("README quick start stdout matches exactly")
    })
    const name = JSON.stringify(manifest(root).name)
    writeFileSync(join(project, "consumer.mjs"), `
      import * as lib from ${name}
      import { installedChecks } from ${JSON.stringify(import.meta.url)}
      console.log(JSON.stringify(await installedChecks(lib, import.meta.resolve(${name}))))
    `)
    const results = JSON.parse(run(process.execPath, ["consumer.mjs"], project))
    console.log(`Installed v${results.version}: ${results.entries} entry points, ${results.exports} runtime exports`)
    passed += results.passed
    failures.push(...results.failures)
  } catch (error) {
    failures.push(`installed package: ${error.message}`)
  } finally {
    rmSync(temp, { recursive: true, force: true })
  }
  for (const failure of failures) console.error(`FAIL ${failure}`)
  console.log(`Front door: ${passed} passed, ${failures.length} failed`)
  if (failures.length) process.exitCode = 1
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main()
