import { initFamily } from "./family-motion.js";

initFamily();
const footerRun = document.getElementById("footer-run");
if (footerRun) footerRun.disabled = false;

const track = () => import("./track.js").then(m => m.initTracking()).catch(() => {});
if (document.readyState === "complete") track();
else addEventListener("load", track, { once: true });

const byId = id => document.getElementById(id);
const hero = byId("hero-stage");
const run = byId("hero-run");
const stage = hero?.querySelector(".stream-stage");
const prefixEl = hero?.querySelector("[data-prefix]");
const restEl = hero?.querySelector("[data-rest]");
const heroStatus = byId("hero-status");
const cut = 4;
const parts = ["Your ", "mess", "age ", "con", "tin", "ues ", "right ", "here."];

function encodeFixture(encode, text) {
  return text.map((data, i) => encode({
    stream: "chat",
    epoch: "a",
    sequence: i + 1,
    data,
    end: i === text.length - 1 ? "completed" : undefined,
  }));
}

function formatBytes(chunks) {
  return chunks.map(bytes => Array.from(bytes, byte =>
    byte >= 32 && byte < 127 ? String.fromCharCode(byte) : `\\x${byte.toString(16).padStart(2, "0")}`
  ).join("")).join("\n");
}

function formatCursor(cursor) {
  return JSON.stringify(cursor);
}

function formatEventRange(from, to) {
  if (from === to) return `Event ${from}`;
  const list = [];
  for (let n = from; n <= to; n++) list.push(String(n));
  if (list.length === 2) return `Events ${list[0]} and ${list[1]}`;
  return `Events ${list.slice(0, -1).join(", ")} and ${list.at(-1)}`;
}

// Read the initial dropped phase using the real reader with no reconnect.
async function readDropped({ encode, readResumableFrames }) {
  const lines = encodeFixture(encode, parts);
  async function* connect() {
    for (let i = 0; i < cut; i++) yield lines[i];
  }
  const stream = readResumableFrames(connect, {
    cursor: { stream: "chat", afterSequence: 0 },
    parse: String,
    completion: "end",
    maxReconnects: 0,
  });
  const decoded = [];
  try {
    for await (const { frame, ack } of stream) {
      decoded.push(frame.data);
      ack();
    }
  } catch (error) {
    if (error.code !== "STREAM_INCOMPLETE") throw error;
  }
  return { text: decoded.join(""), cursor: stream.committed() };
}

// Resume from the real saved cursor, with an overlapping replay of event 4.
async function readResumed({ encode, readResumableFrames }, cursor) {
  const lines = encodeFixture(encode, parts);
  async function* connect({ afterSequence }) {
    const start = Math.max(0, afterSequence - 1);
    for (let i = start; i < lines.length; i++) yield lines[i];
  }
  const stream = readResumableFrames(connect, {
    cursor,
    parse: String,
    completion: "end",
    maxReconnects: 0,
  });
  const added = [];
  for await (const { frame, ack } of stream) {
    added.push(frame.data);
    ack();
  }
  return {
    added: added.join(""),
    skipped: stream.stats().duplicatesSuppressed,
    cursor: stream.committed(),
  };
}

// Only the connection is simulated. The package encodes, retries, checks order
// and acknowledges the same bytes that appear in the #wire disclosure.
async function sample({ encode, readResumableFrames }, mode) {
  const text = mode === "emoji" ? [...parts, " 🌍"] : parts;
  const lines = encodeFixture(encode, text);
  const chunks = [];
  let resumed;
  let lastSentSequence = 0;
  let emojiChunks = [];
  async function* connect({ afterSequence }) {
    if (afterSequence) resumed = afterSequence;
    // An overlapping replay starts one event early on purpose.
    const start = Math.max(0, afterSequence - 1);
    for (let i = start; i < lines.length; i++) {
      if (i === cut && mode === "drop" && !afterSequence) return;
      if (i === cut && mode === "gap") continue;
      const line = lines[i];
      const slices = [line];
      if (mode === "emoji" && i === lines.length - 1) {
        const split = line.indexOf(0xf0) + 2; // Halfway through the four-byte globe.
        slices[0] = line.slice(0, split);
        slices.push(line.slice(split));
      }
      if (i === cut - 1 && mode === "repeat") slices.push(line);
      lastSentSequence = i + 1;
      for (const bytes of slices) {
        chunks.push(bytes);
        if (mode === "emoji" && i === lines.length - 1) emojiChunks.push(chunks.length);
        yield bytes;
      }
    }
  }
  const stream = readResumableFrames(connect, {
    cursor: { stream: "chat", afterSequence: 0 },
    parse: String,
    completion: "end",
    maxReconnects: 1,
  });
  const decoded = [];
  let status;
  let note;
  try {
    for await (const { frame, ack } of stream) {
      decoded.push(frame.data);
      ack();
    }
    const skipped = stream.stats().duplicatesSuppressed;
    if (mode === "emoji") {
      status = "One emoji decoded across two chunks";
      note = `The four-byte globe was cut in half across chunks ${emojiChunks[0]} and ${emojiChunks[1]}, then joined before decoding.`;
    } else if (resumed) {
      status = `Resumed after event ${resumed} · ${skipped} repeat skipped`;
      note = `Reconnected after event ${resumed}. One overlapping repeat of event ${cut} ("${decoded[cut - 1]}") was skipped.`;
    } else {
      status = `Event ${cut} sent twice · ${skipped} repeat skipped`;
      note = `Skipped repeat of event ${cut} ("${decoded[cut - 1]}"). The message stayed unchanged.`;
    }
  } catch (error) {
    if (mode !== "gap" || error.code !== "SEQUENCE_GAP") throw error;
    const held = stream.committed().afterSequence;
    const missing = held + 1;
    status = `Missing event ${missing} · ${error.code} · snapshot needed`;
    note = `Missing event ${missing} (event ${lastSentSequence} arrived after ${held}). ${formatEventRange(missing, text.length)} were not applied, and the cursor stayed at ${held}. Load a snapshot from your storage to recover.`;
  }
  return { decoded, cursor: stream.committed(), chunks, status, note };
}

function preview({ decoded, cursor, chunks, status, note }) {
  const json = formatCursor(cursor);
  byId("decoded").textContent = decoded.join("");
  byId("skipped").textContent = note;
  byId("cursor").textContent = `cursor: ${json}`;
  byId("demo-status").textContent = status;
  byId("chunks").textContent = formatBytes(chunks);
  const copyBtn = byId("demo-copy");
  if (copyBtn) copyBtn.dataset.copy = json;
}

function unavailable() {
  if (run) run.disabled = true;
  for (const btn of document.querySelectorAll("#demo [data-tabs] button, #demo-copy")) btn.disabled = true;
  const msg = "The reader did not load. Reload to try the live sample.";
  if (heroStatus) heroStatus.textContent = msg;
  const demoStatus = byId("demo-status");
  if (demoStatus) demoStatus.textContent = msg;
}

async function start(lib) {
  const dropped = await readDropped(lib);
  const initial = await sample(lib, "drop");
  preview(initial);

  const tabs = document.querySelector("#demo [data-tabs]");
  for (const btn of document.querySelectorAll("#demo [data-tabs] button, #demo-copy")) btn.disabled = false;
  tabs?.addEventListener("tabs:change", event => {
    sample(lib, event.detail.value).then(preview, unavailable);
  });

  function showDropped() {
    stage.dataset.state = "dropped";
    prefixEl.textContent = dropped.text;
    restEl.textContent = "";
    heroStatus.textContent = `Stopped after event ${dropped.cursor.afterSequence} · sample`;
    run.textContent = "Resume the message";
  }

  function showResumed(result) {
    prefixEl.textContent = dropped.text;
    restEl.textContent = result.added;
    stage.dataset.state = "resumed";
    heroStatus.textContent = `Resumed after event ${dropped.cursor.afterSequence} · ${result.skipped} repeat skipped`;
    run.textContent = "Drop the sample";
  }

  showDropped();
  run.disabled = false;

  run.addEventListener("click", async () => {
    if (run.hasAttribute("aria-busy")) return;
    run.setAttribute("aria-busy", "true");
    try {
      if (stage.dataset.state === "resumed") {
        showDropped();
      } else {
        const result = await readResumed(lib, dropped.cursor);
        showResumed(result);
      }
    } catch {
      unavailable();
    } finally {
      run.removeAttribute("aria-busy");
    }
  });
}

if (hero) import("./dist/index.js").then(start).catch(unavailable);
