// A server that dies at any point and continues the same run from plain files, with Node.js built-ins only:
// - Each event is on the disk before a client can get it
// - The state is saved from time to time, so a restart applies only the last lines
// - You give the state function and a folder. `openDurableLog` does the rest
// Copy the two stores into your project. The package itself has no Node.js import.
//
//   node examples/file-durable-recovery.mjs      kills a real process five times and checks the result
import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import * as nodeFiles from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath, pathToFileURL } from "node:url"
import { createReplayBuffer, openDurableLog, reader } from "../dist/index.js"

/** Makes new names in a folder durable. Windows cannot open a folder. NTFS keeps names in its own journal. */
async function syncFolder(fs, dir) {
  if (process.platform === "win32") return
  const folder = await fs.open(dir, "r")
  try {
    await folder.sync()
  } finally {
    await folder.close()
  }
}

/**
 * A CheckpointStore on plain files. `rename` replaces the old checkpoint in one step, so a crash leaves
 * either the old or the new one. The fsync of the file makes the new content durable before the rename,
 * and the fsync of the folder makes the rename durable. The options exist for crash tests.
 */
export function createFileStore(dir, { beforeRename, onStep, fs = nodeFiles } = {}) {
  const path = stream => join(dir, `${encodeURIComponent(stream)}.checkpoint.json`)
  return {
    async load(stream) {
      const target = path(stream)
      try {
        // A crash during `save` leaves a temporary file.
        for (const name of await fs.readdir(dir)) {
          const file = join(dir, name)
          if (file.startsWith(target) && /^\.\d+\.tmp$/.test(file.slice(target.length))) await fs.rm(file, { force: true })
        }
        return JSON.parse(await fs.readFile(target, "utf8"))
      } catch (error) {
        // Only a missing file means "start at the beginning". A damaged file must not lose data in silence.
        if (error.code === "ENOENT") return undefined
        throw error
      }
    },
    async save(stream, checkpoint) {
      const target = path(stream)
      const temporary = `${target}.${process.pid}.tmp`
      const file = await fs.open(temporary, "w")
      try {
        await file.writeFile(JSON.stringify(checkpoint), "utf8")
        await onStep?.("snapshot-written")
        await file.sync()
      } finally {
        await file.close()
      }
      await onStep?.("snapshot-synced")
      await beforeRename?.(checkpoint)
      await fs.rename(temporary, target)
      await onStep?.("snapshot-renamed")
      await syncFolder(fs, dir)
      await onStep?.("snapshot-saved")
    },
  }
}

/**
 * A DurableLogStore: the checkpoint file above, and the lines in segments next to it. Each append ends with an empty
 * line, which a reader ignores. An append without it was cut by a crash and never confirmed, so `readLines` removes
 * it. A segment is named after the last sequence of its first append, and deleted whole when it is no longer needed.
 * The folder must exist. One process owns a stream. On a disk that ignores upper and lower case, stream names must
 * differ in more than that.
 */
export function createFileLogStore(dir, options = {}) {
  const { onStep, fs = nodeFiles } = options
  /** The segment that grows, for each stream. */
  const growing = new Map()

  async function segments(stream) {
    const prefix = `${encodeURIComponent(stream)}.`
    const names = (await fs.readdir(dir)).filter(name => name.startsWith(prefix) && /^\d{16}\.lines$/.test(name.slice(prefix.length)))
    return names.sort().map(name => ({ path: join(dir, name), first: Number(name.slice(prefix.length, -6)) }))
  }

  return {
    ...createFileStore(dir, options),
    async readLines(stream) {
      const found = await segments(stream), pieces = []
      let newest
      for (const [i, { path }] of found.entries()) {
        const bytes = await fs.readFile(path)
        const last = bytes.lastIndexOf("\n\n")
        const whole = last === -1 ? 0 : last + 2
        // Nothing is added after a failed append, so only the newest segment can have a cut end.
        if (whole < bytes.length && i < found.length - 1) throw new Error("A stored segment is damaged")
        if (whole === 0) {
          // Its name comes from an append that never happened. A smaller name could follow it.
          await fs.rm(path)
          continue
        }
        if (i === found.length - 1) {
          // The process before could die between a write and its fsync. From here on these lines count as stored.
          const file = await fs.open(path, "r+")
          try {
            if (whole < bytes.length) await file.truncate(whole)
            await file.sync()
          } finally {
            await file.close()
          }
        }
        pieces.push(bytes.subarray(0, whole))
        newest = path
      }
      await syncFolder(fs, dir) // the same for new names, and for a checkpoint that was renamed
      growing.set(stream, newest)
      return Buffer.concat(pieces)
    },
    async appendLines(stream, lines, through) {
      const created = growing.get(stream) === undefined
      if (created) growing.set(stream, join(dir, `${encodeURIComponent(stream)}.${String(through).padStart(16, "0")}.lines`))
      const file = await fs.open(growing.get(stream), "a")
      try {
        await file.appendFile(lines)
        await onStep?.("lines-written")
        await file.appendFile("\n")
        await onStep?.("lines-closed")
        await file.sync()
      } finally {
        await file.close()
      }
      if (created) await syncFolder(fs, dir)
      await onStep?.("lines-synced")
    },
    async forgetLines(stream, through) {
      growing.delete(stream) // the next append starts a segment
      const found = await segments(stream)
      for (const [i, { path }] of found.entries()) {
        // Everything in a segment is older than the first append of the next one.
        if (!(found[i + 1]?.first <= through)) break
        await onStep?.("segment-removing")
        await fs.rm(path)
        await onStep?.("segment-removed")
      }
      await syncFolder(fs, dir)
      await onStep?.("segments-forgotten")
    },
  }
}

// ---------------------------------------------------------------------------
// What you write
// ---------------------------------------------------------------------------

const stream = "import-1"
const initial = () => ({ files: 0, rows: 0 })
const apply = (state, { data }) => ({ files: state.files + 1, rows: state.rows + data.rows })

const openTask = dir => openDurableLog({ stream, store: createFileLogStore(dir), initial, apply, snapshotEveryFrames: 100 })

// ---------------------------------------------------------------------------
// What you delete: the start alone, by hand. The order of the writes, the plan for the saves, the deletion of old
// lines, groups of appends, and the answer to a failed write come on top of it.
// ---------------------------------------------------------------------------

async function startByHand(store) {
  const stored = await store.load(stream)
  const lines = await store.readLines(stream)
  let state = stored?.state ?? initial()
  const input = reader(stored?.cursor ?? { stream, afterSequence: 0 }, value => value)
  input.push(lines, frame => { state = apply(state, frame) })
  const cursor = input.cursor(), epoch = cursor.epoch ?? crypto.randomUUID()
  const staged = createReplayBuffer({ stream, epoch, after: { ...cursor, epoch } })
  const log = createReplayBuffer({ stream, epoch, ...(lines.length === 0 && { after: { ...cursor, epoch } }) })
  log.restore(lines)
  return { state, cursor, staged, log }
}

// ---------------------------------------------------------------------------
// The check: a process that works, and is killed
// ---------------------------------------------------------------------------

const FILES = 600
const rowsOf = file => (file * 37) % 101
const stateAfter = files => {
  let state = initial()
  for (let file = 1; file <= files; file++) state = apply(state, { data: { rows: rowsOf(file) } })
  return state
}

/** Imports the files that the state does not have yet. It has no code for a restart. */
async function work(dir) {
  const task = await openTask(dir)
  console.log(JSON.stringify({ found: task.checkpoint(), ...task.stats(), linesInMemory: task.log.size }))
  for (let file = task.checkpoint().state.files + 1; file <= FILES; file++) {
    await task.append({ file: `day-${file}.csv`, rows: rowsOf(file) })
    console.log(JSON.stringify({ confirmed: file }))
  }
  await task.close()
}

/** Starts this file as the worker, and kills it after `confirmed` files. */
function runWorker(dir, killAfter = Infinity) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url), "--work", dir], { stdio: ["ignore", "pipe", "inherit"] })
    const said = []
    let text = ""
    child.stdout.setEncoding("utf8").on("data", chunk => {
      text += chunk
      const lines = text.split("\n")
      text = lines.pop()
      said.push(...lines.map(line => JSON.parse(line)))
      if (said.at(-1)?.confirmed >= killAfter) child.kill("SIGKILL")
    })
    child.on("error", reject).on("close", (status, signal) => resolve({ status, signal, start: said[0], confirmed: said.at(-1)?.confirmed ?? 0 }))
  })
}

export async function runFileRecoveryExample() {
  const dir = await nodeFiles.mkdtemp(join(tmpdir(), "orcs-file-recovery-"))
  try {
    const starts = []
    let confirmed = 0, stateErrors = 0
    for (const killAfter of [20, 130, 260, 350, 480, Infinity]) {
      const run = await runWorker(dir, killAfter)
      if (killAfter === Infinity) assert.equal(run.status, 0)
      else assert.equal(run.signal, "SIGKILL")
      const { found, replayedFrames, linesInMemory } = run.start
      assert.ok(found.state.files >= confirmed, "a confirmed event is missing")
      assert.ok(replayedFrames <= 100)
      if (JSON.stringify(found.state) !== JSON.stringify(stateAfter(found.state.files))) stateErrors++
      starts.push({ continuedAfter: found.cursor.afterSequence, replayedFrames, linesInMemory })
      confirmed = Math.max(confirmed, run.confirmed)
    }
    const task = await openTask(dir)
    if (JSON.stringify(task.checkpoint().state) !== JSON.stringify(stateAfter(FILES))) stateErrors++
    await task.close()
    const { state, cursor, log } = await startByHand(createFileLogStore(dir))
    assert.deepEqual({ state, cursor }, task.checkpoint())
    assert.deepEqual(log.latestCursor(), cursor)
    assert.equal(stateErrors, 0)
    return { example: "file-durable-recovery", kills: 5, starts, stateErrors, state: task.checkpoint().state, files: (await nodeFiles.readdir(dir)).length }
  } finally {
    await nodeFiles.rm(dir, { recursive: true, force: true })
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  if (process.argv[2] === "--work") await work(process.argv[3])
  else console.log(JSON.stringify(await runFileRecoveryExample(), null, 2))
}
