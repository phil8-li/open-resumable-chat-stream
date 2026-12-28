import { initFamily } from "./family-motion.js";

initFamily();
const track = () => import("./track.js").then(m => m.initTracking()).catch(() => {});
if (document.readyState === "complete") track();
else addEventListener("load", track, { once: true });

const byId = id => document.getElementById(id);
const hero = byId("hero-stage");
const run = byId("hero-run");
const reduced = matchMedia("(prefers-reduced-motion: reduce)");
const cut = 4;
const parts = ["Your ", "mess", "age ", "con", "tin", "ues ", "right ", "here."];

// Only the connection is simulated. The package encodes, retries, checks order
// and acknowledges the same bytes that appear in the disclosure.
async function sample({ encode, readResumableFrames }, mode) {
  const text = mode === "emoji" ? [...parts, " 🌍"] : parts;
  const lines = text.map((data, i) => encode({
    stream: "chat", epoch: "a", sequence: i + 1, data,
    end: i === text.length - 1 ? "completed" : undefined,
  }));
  const chunks = [];
  let resumed;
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
      for (const bytes of slices) {
        chunks.push(bytes);
        yield bytes;
      }
    }
  }
  const stream = readResumableFrames(connect, {
    cursor: { stream: "chat", afterSequence: 0 }, parse: String,
    completion: "end", maxReconnects: 1,
  });
  const decoded = [];
  let status, repeated;
  try {
    for await (const { frame, ack } of stream) {
      decoded.push(frame.data);
      ack();
    }
    const skipped = stream.stats().duplicatesSuppressed;
    if (mode === "repeat" && skipped) repeated = cut;
    if (mode === "emoji") status = "One emoji decoded across two chunks";
    else status = (resumed ? `Resumed after event ${resumed}` : `Event ${cut} sent twice`) + ` · ${skipped} repeat skipped`;
  } catch (error) {
    if (mode !== "gap" || error.code !== "SEQUENCE_GAP") throw error;
    status = `Missing event ${stream.committed().afterSequence + 1} · ${error.code}`;
  }
  return { decoded, cursor: stream.committed(), chunks, status, repeated };
}

function preview({ decoded, cursor, chunks, status, repeated }) {
  byId("decoded").textContent = decoded.join("");
  const skipped = byId("skipped");
  skipped.hidden = !repeated;
  skipped.textContent = repeated ? `Skipped repeat of event ${repeated}: “${decoded[repeated - 1]}”` : "";
  byId("cursor").textContent = `cursor: ${JSON.stringify(cursor, null, 1).replaceAll("\n", "").replace("{ ", "{")}`;
  byId("demo-status").textContent = status;
  // Escape split bytes individually rather than decoding half a code point.
  byId("chunks").textContent = chunks.map(bytes => Array.from(bytes, byte =>
    byte >= 32 && byte < 127 ? String.fromCharCode(byte) : `\\x${byte.toString(16).padStart(2, "0")}`
  ).join("")).join("\n");
}

function unavailable() {
  delete hero.dataset.dropped;
  run.hidden = true;
  document.querySelector(".demo-index").hidden = byId("wire").hidden = true;
  byId("hero-status").textContent = byId("demo-status").textContent = "The demo did not load. Reload to try again.";
}

async function start(lib) {
  const initial = await sample(lib, "drop");
  preview(initial);
  document.querySelector(".seam-label").textContent = `Resumed after event ${cut}`;
  const index = document.querySelector(".demo-index");
  index.hidden = byId("wire").hidden = run.hidden = false;
  index.addEventListener("index:change", event => sample(lib, event.detail.value).then(preview, unavailable));

  function draw(result, dropped) {
    hero.toggleAttribute("data-dropped", dropped);
    // Stack at a word boundary on small screens once the sentence is whole.
    hero.querySelector("[data-prefix]").textContent = result.decoded.slice(0, cut - 1).join("");
    for (const join of hero.querySelectorAll(".join")) join.textContent = result.decoded[cut - 1];
    hero.querySelector("[data-suffix]").textContent = result.decoded.slice(cut).join("");
    byId("hero-status").textContent = dropped ? `Sample connection dropped after event ${cut}` : result.status;
    run.textContent = dropped ? "Resume message" : "Drop and resume";
  }
  draw(initial, !reduced.matches);
  requestAnimationFrame(() => { hero.dataset.interactive = ""; });
  reduced.addEventListener("change", () => draw(initial, !reduced.matches));
  run.addEventListener("click", async () => {
    if (run.hasAttribute("aria-busy")) return;
    run.setAttribute("aria-busy", "true");
    try {
      if (!hero.hasAttribute("data-dropped") && !reduced.matches) {
        draw(initial, true);
        await new Promise(resolve => setTimeout(resolve, 520));
      }
      draw(await sample(lib, "drop"), false);
    } catch {
      unavailable();
    } finally {
      run.removeAttribute("aria-busy");
    }
  });
}

if (hero) import("./dist/index.js").then(start).catch(unavailable);
