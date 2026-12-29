// A page shows reading notes as they arrive. The connection breaks after note 2, the page fails to show note 3, and the
// storage is full after note 4 was shown. This program follows the notes twice, with a loop written by hand and with
// consumeDisplayed, through the same faults. Both must show the same, and it checks itself.
//   node examples/display-confirmed.mjs
import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import { setTimeout as delay } from "node:timers/promises"

// --- What the application has already: a stream, a page, and the storage of a browser ---

const notes = ["Chapter 1: the harbor", "Chapter 1: two maps", "Chapter 2: the storm", "Chapter 2: a letter", "Chapter 3: home"]
  .map((text, i) => ({ sequence: i + 1, id: `note-${i + 1}`, text }))
let faults, calls, page, stored
const storage = {
  getItem: key => stored.get(key) ?? null,
  setItem(key, text) {
    if (JSON.parse(text).afterSequence === 4 && faults.delete("storage")) throw new Error("the storage is full")
    stored.set(key, text)
  },
}

async function* openNotes({ afterSequence }) {
  for (const note of notes.slice(afterSequence)) {
    yield note
    if (note.sequence === 2 && faults.delete("connection")) throw new TypeError("the connection broke")
  }
}

async function showNote(note) {
  await delay(1)
  if (note.sequence === 3 && faults.delete("page")) throw new Error("the page could not show the note")
  calls.push(note.sequence)
  // One row for each id. A note that comes again replaces its own row, so nobody sees it twice.
  page.set(note.id, note.text)
}

// --- By hand: read the position, skip repeats, find a gap, save after the display and not before it, tell a broken
// connection from a broken page, and connect again after a delay. You delete all of this: ---

// what you delete
async function followByHand() {
  const saved = storage.getItem("notes-1")
  let position = saved === null ? 0 : JSON.parse(saved).afterSequence
  let attempt = 0
  while (true) {
    let ownError = false
    try {
      for await (const note of openNotes({ stream: "notes-1", afterSequence: position })) {
        if (note.sequence <= position) continue
        ownError = true
        if (note.sequence !== position + 1) throw new Error("a note is missing")
        await showNote(note)
        storage.setItem("notes-1", JSON.stringify({ stream: "notes-1", afterSequence: note.sequence }))
        ownError = false
        position = note.sequence
        attempt = 0
      }
      return
    } catch (error) {
      if (ownError || attempt === 5) throw error
      attempt++
      await delay(Math.random() * 10 * 2 ** attempt)
    }
  }
}
// end of what you delete

// --- With the package. This is all that you write, with the import: ---

// wiring
import { consumeDisplayed, createRetry } from "../dist/index.js"

const follow = () => consumeDisplayed(openNotes, {
  cursor: JSON.parse(storage.getItem("notes-1")) ?? { stream: "notes-1", afterSequence: 0 },
  display: showNote,
  save: cursor => storage.setItem("notes-1", JSON.stringify(cursor)),
  retry: createRetry(),
})
// end of wiring

// --- The same faults for both ---

async function check(name, run) {
  faults = new Set(["connection", "page", "storage"])
  calls = []
  page = new Map()
  stored = new Map()
  const stops = []
  console.log(`\n${name}`)
  for (let done = false; !done;) {
    // A new start, as after a reload: only the storage and the page know what happened.
    await run().then(() => { done = true }, error => {
      const { afterSequence } = JSON.parse(storage.getItem("notes-1"))
      stops.push([error.message, afterSequence])
      console.log(`  stopped: ${error.message}. Saved position: ${afterSequence}`)
    })
  }
  console.log(`  shown: ${calls.join(", ")}. Rows on the page: ${page.size}`)
  // Nobody showed note 3 again without a new start, and the broken connection never reached this loop.
  assert.deepEqual(stops, [["the page could not show the note", 2], ["the storage is full", 3]])
  // Note 4 was shown and not saved, so it comes again: at least once. Its id kept the page right.
  assert.deepEqual(calls, [1, 2, 3, 4, 4, 5])
  assert.deepEqual([...page], notes.map(({ id, text }) => [id, text]))
}

await check("By hand", followByHand)
await check("With consumeDisplayed", follow)

const source = readFileSync(new URL(import.meta.url), "utf8")
const lines = name => source.split(`// ${name}\n`)[1].split(`// end of ${name}\n`)[0].trimEnd().split("\n").length
console.log(`\n${lines("what you delete")} lines by hand, ${lines("wiring")} with consumeDisplayed. Both show the same.`)
