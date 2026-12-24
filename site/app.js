// Open Resumable Chat Stream — Interactive Landing Runtime
// Powered directly by the compiled ./dist/index.js ES module (zero bundler).
// Copyright (c) 2026 Haoyang (Phil) Li. MIT License.

import { mountShader } from "./family-shader.js";
import { HERO_CADENCE_FRAG, FOOTER_SPOTLIGHT_FRAG } from "./shader.js";

const reducedMotionMq = window.matchMedia("(prefers-reduced-motion: reduce)");

const PALETTES = {
  dark: {
    bg: "#090d12",
    emerald: { a: "#10b981", b: "#34d399" },
    cyan: { a: "#06b6d4", b: "#22d3ee" },
    amber: { a: "#f59e0b", b: "#fbbf24" },
    blue: { a: "#3b82f6", b: "#60a5fa" },
  },
  light: {
    bg: "#f8fafc",
    emerald: { a: "#059669", b: "#10b981" },
    cyan: { a: "#0891b2", b: "#06b6d4" },
    amber: { a: "#d97706", b: "#f59e0b" },
    blue: { a: "#2563eb", b: "#3b82f6" },
  },
};

function currentTheme() {
  return document.documentElement.dataset.theme === "light" ? "light" : "dark";
}

function currentAccent() {
  return document.documentElement.dataset.accent || "emerald";
}

function activeShaderPalette() {
  const theme = currentTheme();
  const accent = currentAccent();
  const pal = PALETTES[theme];
  const pair = pal[accent] || pal.emerald;
  return {
    bg: pal.bg,
    colorA: pair.a,
    colorB: pair.b,
    isDark: theme === "dark",
    intensity: theme === "dark" ? 0.34 : 0.26,
  };
}

// ---------------------------------------------------------------------------
// 1. Shaders + Load Choreography (fail-open within 2500ms)
// ---------------------------------------------------------------------------
const heroHost = document.querySelector('[data-shader-host="hero"]');
const footerHost = document.querySelector('[data-shader-host="footer"]');

const initPal = activeShaderPalette();
const heroShader = mountShader({
  host: heroHost,
  fragment: HERO_CADENCE_FRAG,
  ...initPal,
  angle: 0.08,
  defer: false,
  stillTime: 7.2,
});

const footerShader = mountShader({
  host: footerHost,
  fragment: FOOTER_SPOTLIGHT_FRAG,
  ...initPal,
  angle: 0.08,
  mode: 0,
  defer: true,
  stillTime: 5.4,
  pointerTarget: document.getElementById("footer"),
});

function syncShaderPalettes() {
  const next = activeShaderPalette();
  heroShader.setPalette(next);
  footerShader.setPalette(next);
}

const fontsReady = document.fonts ? document.fonts.ready.catch(() => {}) : Promise.resolve();
const visualReady = Promise.race([
  heroShader.ready.catch(() => false),
  new Promise((r) => setTimeout(r, 900)),
]);

function settleHero() {
  document.documentElement.classList.add("hero-settled");
}

Promise.all([fontsReady, visualReady]).then(settleHero);
setTimeout(settleHero, 2200);

// ---------------------------------------------------------------------------
// 2. Theme Toggle (#theme-toggle), Sticky Nav Lifecycle, Focus & Reveals
// ---------------------------------------------------------------------------
const navEl = document.getElementById("site-nav");
const heroEl = document.getElementById("top");
const footerEl = document.getElementById("footer");
const themeBtn = document.getElementById("theme-toggle");

function syncThemeUi() {
  const isLight = currentTheme() === "light";
  if (themeBtn) {
    themeBtn.setAttribute("aria-pressed", String(isLight));
    themeBtn.setAttribute("aria-label", isLight ? "Switch to dark theme" : "Switch to light theme");
  }
  const metaTheme = document.querySelector('meta[name="theme-color"]');
  if (metaTheme) metaTheme.setAttribute("content", isLight ? "#f8fafc" : "#090d12");
}
syncThemeUi();

themeBtn?.addEventListener("click", () => {
  document.documentElement.classList.add("theme-switching");
  const next = currentTheme() === "light" ? "dark" : "light";
  if (next === "light") document.documentElement.dataset.theme = "light";
  else delete document.documentElement.dataset.theme;
  try {
    localStorage.setItem("orcs-theme", next);
  } catch {}
  syncThemeUi();
  syncShaderPalettes();
  requestAnimationFrame(() => {
    requestAnimationFrame(() => document.documentElement.classList.remove("theme-switching"));
  });
});

document.getElementById("nav-brand-link")?.addEventListener("click", () => {
  const h1 = document.getElementById("hero-heading");
  if (h1) {
    h1.setAttribute("tabindex", "-1");
    h1.focus({ preventScroll: true });
  }
});

// Keyboard focus instant scroll behavior
window.addEventListener("keydown", (e) => {
  if (e.key === "Tab") document.documentElement.style.scrollBehavior = "auto";
}, { passive: true });
const restoreSmooth = () => {
  if (!reducedMotionMq.matches) document.documentElement.style.scrollBehavior = "";
};
window.addEventListener("pointerdown", restoreSmooth, { passive: true });
window.addEventListener("wheel", restoreSmooth, { passive: true });

// Post-hero sticky nav + gentle 3-layer footer parallax
const specWrap = document.getElementById("footer-specimen-wrap");
const tweakEl = document.getElementById("footer-tweak");
const footerBandEl = document.getElementById("footer-band");

let scrollRaf = 0;
function updateScrollChrome() {
  scrollRaf = 0;
  if (navEl && heroEl && footerEl) {
    const heroPast = heroEl.getBoundingClientRect().bottom <= 96;
    const footerAtTop = footerEl.getBoundingClientRect().top <= 64;
    const show = heroPast && !footerAtTop;
    navEl.dataset.visible = show ? "true" : "false";
    navEl.inert = !show;
  }

  if (footerEl && !reducedMotionMq.matches && window.innerWidth > 1120) {
    const rect = footerEl.getBoundingClientRect();
    const vh = window.innerHeight || 900;
    const progress = Math.max(0, Math.min(1, (vh - rect.top) / Math.max(1, rect.height)));
    const remain = 1 - progress;
    if (specWrap) specWrap.style.transform = `translate3d(0, ${(remain * 32).toFixed(1)}px, 0)`;
    if (tweakEl) tweakEl.style.transform = `translate3d(0, ${(remain * 20).toFixed(1)}px, 0)`;
    if (footerBandEl) footerBandEl.style.transform = `translate3d(0, ${(remain * 10).toFixed(1)}px, 0)`;
  } else {
    if (specWrap) specWrap.style.transform = "";
    if (tweakEl) tweakEl.style.transform = "";
    if (footerBandEl) footerBandEl.style.transform = "";
  }
}

function onScrollOrResize() {
  if (!scrollRaf) scrollRaf = requestAnimationFrame(updateScrollChrome);
}
window.addEventListener("scroll", onScrollOrResize, { passive: true });
window.addEventListener("resize", onScrollOrResize, { passive: true });
updateScrollChrome();

// Fail-open IntersectionObserver reveals
const revealEls = [...document.querySelectorAll(".reveal")];
if ("IntersectionObserver" in window && !reducedMotionMq.matches) {
  const revIo = new IntersectionObserver((entries) => {
    for (const entry of entries) {
      if (entry.isIntersecting) {
        entry.target.classList.add("is-visible");
        revIo.unobserve(entry.target);
      }
    }
  }, { threshold: 0.05 });
  for (const el of revealEls) revIo.observe(el);
  setTimeout(() => {
    for (const el of revealEls) el.classList.add("is-visible");
  }, 2400);
} else {
  for (const el of revealEls) el.classList.add("is-visible");
}

// Copy-to-clipboard buttons
const copyStatus = document.getElementById("copy-status");
for (const btn of document.querySelectorAll("[data-copy]")) {
  btn.addEventListener("click", async () => {
    const text = btn.getAttribute("data-copy") || "";
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
    }
    btn.classList.add("is-copied");
    if (copyStatus) copyStatus.textContent = "Command copied to clipboard.";
    setTimeout(() => btn.classList.remove("is-copied"), 1800);
  });
}

// ---------------------------------------------------------------------------
// 3. Tab Switcher (#demo)
// ---------------------------------------------------------------------------
const tabList = document.getElementById("lab-tabs");
const tabButtons = tabList ? [...tabList.querySelectorAll('[role="tab"]')] : [];
const tabPill = document.getElementById("lab-pill");

function positionTabPill(activeBtn) {
  if (!tabPill || !activeBtn || !tabList) return;
  const r = activeBtn.getBoundingClientRect();
  const pr = tabList.getBoundingClientRect();
  const x = activeBtn.offsetLeft;
  tabPill.style.width = `${Math.round(r.width)}px`;
  tabPill.style.transform = `translateX(${Math.round(x)}px)`;
  tabPill.style.opacity = r.width > 0 && pr.width > 0 ? "1" : "0";
}

function selectTab(targetBtn, focus = false) {
  for (const btn of tabButtons) {
    const selected = btn === targetBtn;
    btn.setAttribute("aria-selected", String(selected));
    btn.tabIndex = selected ? 0 : -1;
    const panelId = btn.getAttribute("aria-controls");
    const panel = panelId ? document.getElementById(panelId) : null;
    if (panel) panel.hidden = !selected;
  }
  positionTabPill(targetBtn);
  if (focus) targetBtn.focus();
}

for (const btn of tabButtons) {
  btn.addEventListener("click", () => selectTab(btn, false));
  btn.addEventListener("keydown", (e) => {
    const idx = tabButtons.indexOf(btn);
    if (e.key === "ArrowRight") {
      e.preventDefault();
      selectTab(tabButtons[(idx + 1) % tabButtons.length], true);
    } else if (e.key === "ArrowLeft") {
      e.preventDefault();
      selectTab(tabButtons[(idx - 1 + tabButtons.length) % tabButtons.length], true);
    }
  });
}

window.addEventListener("resize", () => {
  const cur = tabButtons.find((b) => b.getAttribute("aria-selected") === "true");
  if (cur) positionTabPill(cur);
}, { passive: true });

if (tabButtons[0]) requestAnimationFrame(() => positionTabPill(tabButtons[0]));

// ---------------------------------------------------------------------------
// 4. Live ./dist/index.js Runtime Integration (Hero + #demo + Footer)
// ---------------------------------------------------------------------------
function sliceBytes(buf, size) {
  const out = [];
  const step = Math.max(1, size);
  for (let i = 0; i < buf.byteLength; i += step) {
    out.push(buf.subarray(i, Math.min(buf.byteLength, i + step)));
  }
  return out;
}

function formatHexPreview(bytes) {
  const n = Math.min(bytes.byteLength, 4);
  const parts = [];
  for (let i = 0; i < n; i++) parts.push(bytes[i].toString(16).padStart(2, "0").toUpperCase());
  return parts.join(" ") + (bytes.byteLength > n ? "…" : "");
}

function hasSplitUtf8Boundary(bytes) {
  if (bytes.byteLength === 0) return false;
  const first = bytes[0];
  const last = bytes[bytes.byteLength - 1];
  return (first & 0xc0) === 0x80 || last >= 0xc0;
}

async function mountRuntimeDemos() {
  const errorBox = document.getElementById("demo-error");
  const errorMsg = document.getElementById("demo-error-msg");
  let lib;
  try {
    lib = await import("./dist/index.js");
    if (errorBox) errorBox.hidden = true;
  } catch (err) {
    if (errorBox && errorMsg) {
      errorMsg.textContent = `Could not load ./dist/index.js (${err?.message || err}). Check staging or read the Markdown docs.`;
      errorBox.hidden = false;
    }
    return;
  }

  const {
    encode,
    encodeBatch,
    ChatNdjsonDecoder,
    reader,
    readFrames,
    createReplayBuffer,
    createStreamMultiplexer,
    createSequenceState,
    applySequence,
    ChatProtocolError,
    IncompleteChatStreamError,
  } = lib;

  // --- A. Hero Live Stream Deck ---
  const heroPayloads = [
    { data: "Hello 🌍 opening connection", cursorStep: 10 },
    { data: "Checkpoint persisted before pull", cursorStep: 4 },
    { data: "Split UTF-8 emoji 🔒 decoded cleanly", cursorStep: 7 },
    { data: "Cursor locked across reconnect ✓", cursorStep: 6 },
    { data: "Zero gaps, zero duplicate commits 🚀", cursorStep: 5 },
    { data: "O(1) replay buffer window active 📡", cursorStep: 8 },
  ];

  const heroCursorEl = document.getElementById("hero-cursor");
  const heroChunksEl = document.getElementById("hero-chunks");
  const heroFramesEl = document.getElementById("hero-frames");
  const heroStatsEl = document.getElementById("hero-stats-badge");
  const heroStatusEl = document.getElementById("hero-status");
  const heroSliceBadge = document.getElementById("hero-slice-badge");
  const heroPauseBtn = document.getElementById("hero-pause-btn");
  const heroDropBtn = document.getElementById("hero-drop-btn");
  const heroDupeBtn = document.getElementById("hero-dupe-btn");

  const heroReplay = createReplayBuffer({ stream: "chat:main", maxFrames: 32 });
  let heroReader = reader({ stream: "chat:main", afterSequence: 0 }, String);
  let heroCursorNum = 0;
  let heroFrameLog = [];
  let heroLastChunks = [];
  let heroPaused = reducedMotionMq.matches;
  let heroTimer = 0;
  let heroTotalDelivered = 0;
  let heroTotalDupes = 0;

  function renderHero(statusLine) {
    const cur = heroReader.cursor();
    if (heroCursorEl) {
      heroCursorEl.textContent = cur.cursor !== undefined
        ? `afterSequence: ${cur.afterSequence} · cursor: ${cur.cursor}`
        : `afterSequence: ${cur.afterSequence}`;
    }
    if (heroStatsEl) {
      heroStatsEl.textContent = `delivered: ${heroTotalDelivered} · dupes: ${heroTotalDupes}`;
    }
    if (heroStatusEl && statusLine) heroStatusEl.textContent = statusLine;
    if (heroChunksEl) {
      heroChunksEl.replaceChildren();
      for (const ch of heroLastChunks.slice(-8)) {
        const span = document.createElement("span");
        span.className = `byte-pill${ch.split ? " is-split" : ""}${ch.fault ? " is-fault" : ""}`;
        span.textContent = ch.label;
        heroChunksEl.appendChild(span);
      }
    }
    if (heroFramesEl) {
      heroFramesEl.replaceChildren();
      for (const item of heroFrameLog.slice(-3)) {
        const row = document.createElement("div");
        row.className = `hd-frame-row ${item.kind === "dupe" ? "is-dupe" : "is-ack"}`;
        const seq = document.createElement("span");
        seq.className = "hd-seq";
        seq.textContent = `#${item.seq} · c${item.cur}`;
        const body = document.createElement("span");
        body.className = "hd-payload";
        body.textContent = item.text;
        const tag = document.createElement("span");
        tag.className = `hd-tag${item.kind === "dupe" ? " is-warn" : ""}`;
        tag.textContent = item.badge;
        row.append(seq, body, tag);
        heroFramesEl.appendChild(row);
      }
    }
  }

  function pushHeroNext(sliceSize = 11) {
    if (heroReplay.size >= 18) {
      // Loop cleanly on fresh reader to keep hero concise
      heroFrameLog = [];
      heroLastChunks = [];
    }
    const spec = heroPayloads[heroTotalDelivered % heroPayloads.length];
    heroCursorNum += spec.cursorStep;
    const entry = heroReplay.append(spec.data, heroCursorNum);
    const parts = sliceBytes(entry.encoded, sliceSize);
    heroLastChunks = parts.map((p, idx) => ({
      split: hasSplitUtf8Boundary(p),
      fault: false,
      label: `#${idx + 1} · ${p.byteLength}B [${formatHexPreview(p)}]`,
    }));
    if (heroSliceBadge) heroSliceBadge.textContent = `slice: ${sliceSize} B (${parts.length} chunks)`;
    for (const part of parts) {
      heroReader.push(part, (frame) => {
        heroTotalDelivered++;
        heroFrameLog.push({
          seq: frame.sequence,
          cur: frame.cursor ?? frame.sequence,
          text: frame.data,
          kind: "ack",
          badge: "ACK",
        });
        return undefined;
      });
    }
    renderHero(`Decoded frame #${entry.frame.sequence} across ${parts.length} chunks · 0 gaps`);
  }

  // Prime 3 frames immediately so Hero looks alive at first paint
  pushHeroNext(11);
  pushHeroNext(11);
  pushHeroNext(11);

  heroDropBtn?.addEventListener("click", () => {
    const saved = heroReader.cursor();
    const spec = heroPayloads[heroTotalDelivered % heroPayloads.length];
    heroCursorNum += spec.cursorStep;
    const nextEntry = heroReplay.append(spec.data, heroCursorNum);
    // Simulate mid-frame disconnect (only push first 9 bytes, then discard old reader and reconnect!)
    const partial = nextEntry.encoded.subarray(0, 9);
    heroReader.push(partial, () => undefined);
    heroReader = reader(saved, String);
    // Replay from saved cursor - 1 (replaying last acked frame + uncommitted next frame)
    const replayFrom = Math.max(0, saved.afterSequence - 1);
    const replayed = heroReplay.replayAfter(replayFrom);
    let skipped = 0;
    const beforeDupes = heroReader.stats().duplicatesSuppressed;
    heroLastChunks = [{ split: false, fault: true, label: "DROP @ 9 B" }];
    for (const rawBuf of replayed.encoded) {
      for (const p of sliceBytes(rawBuf, 13)) {
        heroLastChunks.push({ split: hasSplitUtf8Boundary(p), fault: false, label: `replay ${p.byteLength}B` });
        heroReader.push(p, (frame) => {
          heroTotalDelivered++;
          heroFrameLog.push({
            seq: frame.sequence,
            cur: frame.cursor ?? frame.sequence,
            text: frame.data,
            kind: "ack",
            badge: "RESUMED",
          });
          return undefined;
        });
      }
    }
    skipped = heroReader.stats().duplicatesSuppressed - beforeDupes;
    heroTotalDupes += skipped;
    renderHero(`Reconnected from seq ${saved.afterSequence}: skipped ${skipped} replay, committed #${nextEntry.frame.sequence}`);
  });

  heroDupeBtn?.addEventListener("click", () => {
    const cur = heroReader.cursor();
    const dupeSeq = Math.min(2, Math.max(1, cur.afterSequence));
    const dupeCur = Math.min(14, cur.cursor ?? 14);
    const dupeBytes = encode({ stream: "chat:main", sequence: dupeSeq, cursor: dupeCur, data: "Replayed frame" });
    const before = heroReader.stats().duplicatesSuppressed;
    heroReader.push(dupeBytes, () => undefined);
    const added = heroReader.stats().duplicatesSuppressed - before;
    heroTotalDupes += added;
    heroFrameLog.push({
      seq: dupeSeq,
      cur: dupeCur,
      text: `Replayed (${dupeSeq}, ${dupeCur}) suppressed cleanly`,
      kind: "dupe",
      badge: "SKIPPED",
    });
    renderHero(`Duplicate (${dupeSeq}, ${dupeCur}) suppressed · cursor unchanged at #${heroReader.cursor().afterSequence}`);
  });

  function syncHeroPlayback() {
    if (heroTimer) {
      clearInterval(heroTimer);
      heroTimer = 0;
    }
    if (heroPauseBtn) {
      heroPauseBtn.setAttribute("aria-pressed", String(heroPaused));
      heroPauseBtn.textContent = heroPaused ? "Play" : "Pause";
    }
    if (!heroPaused && !reducedMotionMq.matches) {
      heroTimer = window.setInterval(() => {
        if (!document.hidden) pushHeroNext(11);
      }, 2800);
    }
  }

  heroPauseBtn?.addEventListener("click", () => {
    heroPaused = !heroPaused;
    syncHeroPlayback();
  });
  syncHeroPlayback();

  // --- B. #demo Tab 1: Live NDJSON Stream & Fault-Injection Simulator ---
  const chunkSlider = document.getElementById("chunk-slider");
  const chunkSliderVal = document.getElementById("chunk-slider-val");
  const labStepBtn = document.getElementById("lab-step-btn");
  const labPlayBtn = document.getElementById("lab-play-btn");
  const labResetBtn = document.getElementById("lab-reset-btn");
  const labDiagEl = document.getElementById("lab-diag");
  const labChunksEl = document.getElementById("lab-chunks");
  const labLogEl = document.getElementById("lab-log");
  const wireChunkCountEl = document.getElementById("wire-chunk-count");
  const labReplayWinEl = document.getElementById("lab-replay-window");
  const stDelivered = document.getElementById("st-delivered");
  const stDupes = document.getElementById("st-dupes");
  const stBytes = document.getElementById("st-bytes");
  const stCursor = document.getElementById("st-cursor");

  const labSamples = [
    "Token chunk 1: Hello 🌍",
    "Token chunk 2: UTF-8 multibyte 🔒",
    "Token chunk 3: Ordered checkpoint ✓",
    "Token chunk 4: Replay safety 🚀",
    "Token chunk 5: Zero dependency core",
    "Token chunk 6: Backpressure bounded",
  ];

  let labReplay;
  let labReader;
  let labSeqState;
  let labCursorVal = 0;
  let labTotalBytes = 0;
  let labTotalDelivered = 0;
  let labTotalDupes = 0;
  let labChunkTotal = 0;
  let labAutoTimer = 0;
  let labEntries = [];

  function setLabDiag(text, tone = "ok") {
    if (!labDiagEl) return;
    labDiagEl.textContent = text;
    labDiagEl.className = `diag-box${tone === "warn" ? " is-warn" : tone === "error" ? " is-error" : ""}`;
  }

  function renderLabStats() {
    const cur = labReader.cursor();
    if (stDelivered) stDelivered.textContent = String(labTotalDelivered);
    if (stDupes) stDupes.textContent = String(labTotalDupes);
    if (stBytes) stBytes.textContent = String(labTotalBytes);
    if (stCursor) stCursor.textContent = cur.cursor !== undefined ? `seq ${cur.afterSequence} · c${cur.cursor}` : `seq ${cur.afterSequence}`;
    if (wireChunkCountEl) wireChunkCountEl.textContent = `${labChunkTotal} chunks`;
    const rStats = labReplay.stats();
    if (labReplayWinEl) labReplayWinEl.textContent = `replay: ${rStats.size}/${rStats.maxFrames} retained`;
    if (labLogEl) {
      labLogEl.replaceChildren();
      for (const item of labEntries.slice(-8).reverse()) {
        const row = document.createElement("div");
        row.className = `log-item${item.tone === "error" ? " is-fault" : item.tone === "warn" ? " is-dupe" : ""}`;
        const seq = document.createElement("span");
        seq.className = "hd-seq";
        seq.textContent = item.left;
        const msg = document.createElement("span");
        msg.className = "hd-payload";
        msg.textContent = item.text;
        const badge = document.createElement("span");
        badge.className = `hd-tag${item.tone === "warn" ? " is-warn" : item.tone === "error" ? " is-danger" : ""}`;
        badge.textContent = item.badge;
        row.append(seq, msg, badge);
        labLogEl.appendChild(row);
      }
    }
  }

  function renderLabChunks(chunks, faultNote = null) {
    if (!labChunksEl) return;
    labChunksEl.replaceChildren();
    if (faultNote) {
      const f = document.createElement("span");
      f.className = "byte-pill is-fault";
      f.textContent = faultNote;
      labChunksEl.appendChild(f);
    }
    const maxShow = 24;
    for (let i = 0; i < Math.min(chunks.length, maxShow); i++) {
      const c = chunks[i];
      const span = document.createElement("span");
      span.className = `byte-pill${hasSplitUtf8Boundary(c) ? " is-split" : ""}`;
      span.textContent = `${c.byteLength}B [${formatHexPreview(c)}]`;
      labChunksEl.appendChild(span);
    }
    if (chunks.length > maxShow) {
      const more = document.createElement("span");
      more.className = "byte-pill";
      more.textContent = `+${chunks.length - maxShow} more slices`;
      labChunksEl.appendChild(more);
    }
  }

  function resetLab() {
    if (labAutoTimer) {
      clearInterval(labAutoTimer);
      labAutoTimer = 0;
      if (labPlayBtn) {
        labPlayBtn.setAttribute("aria-pressed", "false");
        labPlayBtn.textContent = "Auto-stream";
      }
    }
    labReplay = createReplayBuffer({ stream: "demo:chat", maxFrames: 16 });
    labReader = reader({ stream: "demo:chat", afterSequence: 0 }, String);
    labSeqState = createSequenceState();
    labCursorVal = 0;
    labTotalBytes = 0;
    labTotalDelivered = 0;
    labTotalDupes = 0;
    labChunkTotal = 0;
    labEntries = [];
    // Seed 2 clean frames so (2,14) duplicate injection has realistic context right away
    sendLabFrame("Hello 🌍 initial frame", 10);
    sendLabFrame("Committed checkpoint (2, 14)", 4);
    setLabDiag("Ready. Frames #1 (c10) and #2 (c14) committed via ./dist/index.js. Adjust slice bytes or inject any fault below.", "ok");
  }

  function sendLabFrame(customText = null, customStep = 5) {
    const sliceSize = Number(chunkSlider?.value || 13);
    const text = customText ?? labSamples[labTotalDelivered % labSamples.length];
    labCursorVal += customStep;
    const entry = labReplay.append(text, labCursorVal);
    const chunks = sliceBytes(entry.encoded, sliceSize);
    labChunkTotal += chunks.length;
    renderLabChunks(chunks);

    const beforeBytes = labReader.stats().bytesDecoded;
    for (const part of chunks) {
      labReader.push(part, (frame) => {
        applySequence({ sequence: frame.sequence, cursor: frame.cursor }, labSeqState);
        labTotalDelivered++;
        labEntries.push({
          left: `#${frame.sequence} · c${frame.cursor}`,
          text: frame.data,
          badge: "ACK",
          tone: "ok",
        });
        return undefined;
      });
    }
    labTotalBytes += Math.max(0, labReader.stats().bytesDecoded - beforeBytes);
    setLabDiag(`Decoded frame #${entry.frame.sequence} (${entry.bytes} B sliced into ${chunks.length} × <=${sliceSize} B chunks). Committed cursor: seq ${labReader.cursor().afterSequence}, cursor ${labReader.cursor().cursor}.`, "ok");
    renderLabStats();
  }

  chunkSlider?.addEventListener("input", () => {
    if (chunkSliderVal) chunkSliderVal.textContent = `${chunkSlider.value} B`;
  });

  labStepBtn?.addEventListener("click", () => sendLabFrame());
  labResetBtn?.addEventListener("click", resetLab);

  labPlayBtn?.addEventListener("click", () => {
    if (labAutoTimer) {
      clearInterval(labAutoTimer);
      labAutoTimer = 0;
      labPlayBtn.setAttribute("aria-pressed", "false");
      labPlayBtn.textContent = "Auto-stream";
    } else {
      labPlayBtn.setAttribute("aria-pressed", "true");
      labPlayBtn.textContent = "Pause stream";
      sendLabFrame();
      labAutoTimer = window.setInterval(() => {
        if (!document.hidden) sendLabFrame();
      }, 1500);
    }
  });

  // Fault 1: Crash before ack -> real readFrames() delivers frame, exits without calling ack(), reopens from durable cursor!
  document.getElementById("btn-crash-ack")?.addEventListener("click", async () => {
    const durable = labReader.cursor();
    const sliceSize = Number(chunkSlider?.value || 13);
    labCursorVal += 6;
    const entry = labReplay.append("Uncommitted frame redelivered after crash", labCursorVal);
    const chunks = sliceBytes(entry.encoded, sliceSize);
    labChunkTotal += chunks.length;

    // Pass 1: readFrames delivers the frame, consumer crashes BEFORE ack()
    async function* source1() {
      for (const c of chunks) yield c;
    }
    const stream1 = readFrames(source1(), { cursor: durable, parse: String, maxQueuedFrames: 1 });
    let deliveredUnacked = null;
    try {
      for await (const { frame } of stream1) {
        deliveredUnacked = frame;
        throw new Error("Simulated process crash before ack()");
      }
    } catch {
      // Expected crash before ack() — durable cursor stays untouched!
    }

    // Pass 2: reopen from durable cursor with replayed previous frame + uncommitted frame
    const replayRes = labReplay.replayAfter(Math.max(0, durable.afterSequence - 1));
    const wire = encodeBatch(replayRes.frames);
    const replayChunks = sliceBytes(wire, sliceSize);
    async function* source2() {
      for (const c of replayChunks) yield c;
    }
    const stream2 = readFrames(source2(), { cursor: durable, parse: String, maxQueuedFrames: 1 });
    let nextCommitted = durable;
    for await (const { frame, ack } of stream2) {
      nextCommitted = ack();
      applySequence({ sequence: frame.sequence, cursor: frame.cursor }, labSeqState);
      labTotalDelivered++;
      labEntries.push({
        left: `#${frame.sequence} · c${frame.cursor}`,
        text: frame.data,
        badge: "REDELIVERED",
        tone: "warn",
      });
    }
    const s2 = stream2.stats();
    labTotalDupes += s2.duplicatesSuppressed;
    labTotalBytes += s2.bytesDecoded;
    labReader = reader(nextCommitted, String);
    renderLabChunks(replayChunks, `CRASH before ack(#${deliveredUnacked?.sequence})`);
    setLabDiag(`Crash before ack proved: frame #${deliveredUnacked?.sequence} left durable cursor at seq ${durable.afterSequence}. Reopened readFrames() skipped ${s2.duplicatesSuppressed} replay and redelivered #${nextCommitted.afterSequence} exactly once.`, "warn");
    renderLabStats();
  });

  // Fault 2: Inject Duplicate (2, 14)
  document.getElementById("btn-inject-dupe")?.addEventListener("click", () => {
    const beforeCur = labReader.cursor();
    const beforeDupes = labReader.stats().duplicatesSuppressed;
    const bytes = encode({ stream: "demo:chat", sequence: 2, cursor: 14, data: "Duplicate (2,14) replay" });
    const chunks = sliceBytes(bytes, Number(chunkSlider?.value || 13));
    let called = 0;
    for (const c of chunks) {
      labReader.push(c, () => {
        called++;
        return undefined;
      });
    }
    const delta = labReader.stats().duplicatesSuppressed - beforeDupes;
    labTotalDupes += delta;
    renderLabChunks(chunks, "DUPE (2, 14)");
    labEntries.push({
      left: "#2 · c14",
      text: "Replayed (2, 14) ignored; accept() called 0 times",
      badge: "SKIPPED",
      tone: "warn",
    });
    setLabDiag(`Injected duplicate (sequence: 2, cursor: 14). duplicatesSuppressed +${delta}, handler calls: ${called}, cursor untouched at seq ${beforeCur.afterSequence}.`, "warn");
    renderLabStats();
  });

  // Fault 3: Inject Sequence Gap
  document.getElementById("btn-inject-gap")?.addEventListener("click", () => {
    const saved = labReader.cursor();
    const badSeq = saved.afterSequence + 2;
    const badCur = (saved.cursor ?? saved.afterSequence) + 20;
    const bytes = encode({ stream: "demo:chat", sequence: badSeq, cursor: badCur, data: "Skipped sequence frame" });
    const probe = reader(saved, String);
    try {
      probe.push(bytes, () => undefined);
    } catch (err) {
      const isGap = err instanceof IncompleteChatStreamError;
      renderLabChunks([bytes], `GAP seq ${saved.afterSequence} → ${badSeq}`);
      labEntries.push({
        left: `seq ${badSeq}`,
        text: `${err.name}: ${err.message}`,
        badge: isGap ? "GAP" : "ERR",
        tone: "error",
      });
      setLabDiag(`Caught ${err.name} ("${err.message}"). Instanceof IncompleteChatStreamError=${isGap}. Committed cursor untouched at seq ${saved.afterSequence}.`, "error");
      renderLabStats();
    }
  });

  // Fault 4: Inject Cursor Regression
  document.getElementById("btn-inject-regress")?.addEventListener("click", () => {
    const saved = labReader.cursor();
    const nextSeq = saved.afterSequence + 1;
    const regressedCursor = Math.max(1, (saved.cursor ?? saved.afterSequence) - 1);
    const bytes = encode({ stream: "demo:chat", sequence: nextSeq, cursor: regressedCursor, data: "Regressed cursor" });
    const probe = reader(saved, String);
    try {
      probe.push(bytes, () => undefined);
    } catch (err) {
      const isProto = err instanceof ChatProtocolError;
      renderLabChunks([bytes], `REGRESS cur ${saved.cursor ?? saved.afterSequence} → ${regressedCursor}`);
      labEntries.push({
        left: `c${regressedCursor}`,
        text: `${err.name}: ${err.message}`,
        badge: "REJECTED",
        tone: "error",
      });
      setLabDiag(`Caught ${err.name} ("${err.message}"). Instanceof ChatProtocolError=${isProto}. Atomic transition rejected; cursor remains seq ${saved.afterSequence}, cursor ${saved.cursor}.`, "error");
      renderLabStats();
    }
  });

  // Fault 5: Inject Invalid UTF-8
  document.getElementById("btn-inject-utf8")?.addEventListener("click", () => {
    const saved = labReader.cursor();
    const badBytes = new Uint8Array([0x7b, 0xff, 0xfe, 0x0a]);
    const dec = new ChatNdjsonDecoder();
    try {
      dec.pushEach(badBytes, () => {});
    } catch (err) {
      renderLabChunks([badBytes], "INVALID UTF-8 [FF FE]");
      labEntries.push({
        left: "UTF-8",
        text: `${err.name}: ${err.message}`,
        badge: "FAIL-CLOSED",
        tone: "error",
      });
      setLabDiag(`Caught ${err.name} ("${err.message}"). Decoder failed closed; committed cursor untouched at seq ${saved.afterSequence}.`, "error");
      renderLabStats();
    }
  });

  // Fault 6: Abort Signal
  document.getElementById("btn-inject-abort")?.addEventListener("click", async () => {
    const saved = labReader.cursor();
    const controller = new AbortController();
    async function* stalledSource() {
      await new Promise(() => {});
      yield new Uint8Array(0);
    }
    const stream = readFrames(stalledSource(), { cursor: saved, parse: String, signal: controller.signal });
    const pullPromise = stream.next();
    controller.abort(new Error("Host cancelled stalled pull"));
    try {
      await pullPromise;
    } catch (err) {
      renderLabChunks([], "ABORTED (AbortSignal)");
      labEntries.push({
        left: "SIGNAL",
        text: `Abort interrupted stalled pull: ${err?.message || err}`,
        badge: "ABORTED",
        tone: "error",
      });
      setLabDiag(`AbortSignal interrupted stalled pull immediately ("${err?.message || err}"). Committed cursor untouched at seq ${saved.afterSequence}.`, "error");
      renderLabStats();
    }
  });

  resetLab();

  // --- C. #demo Tab 2: Multi-Stream Multiplexer & Ring-Buffer Replay ---
  const muxLanesEl = document.getElementById("mux-lanes");
  const muxDiagEl = document.getElementById("mux-diag");
  const mux1Btn = document.getElementById("mux-1-btn");
  const mux8Btn = document.getElementById("mux-8-btn");
  const mxDelivered = document.getElementById("mx-delivered");
  const mxDupes = document.getElementById("mx-dupes");
  const mxBytes = document.getElementById("mx-bytes");
  const mxPeak = document.getElementById("mx-peak");

  let muxCount = 8;
  let mux;
  let muxRings = new Map();
  let muxNames = [];

  function initMux(count) {
    muxCount = count;
    muxNames = Array.from({ length: count }, (_, i) => `room-${String(i + 1).padStart(2, "0")}`);
    muxRings = new Map();
    const initialCursors = muxNames.map((stream) => {
      muxRings.set(stream, createReplayBuffer({ stream, maxFrames: 6 }));
      return { stream, afterSequence: 0 };
    });
    mux = createStreamMultiplexer({
      parse: (v) => String(v),
      cursors: initialCursors,
      allowDynamicStreams: false,
      maxStreams: 16,
      maxQueuedFramesPerStream: 16,
    });
    if (mux1Btn) mux1Btn.setAttribute("aria-pressed", String(count === 1));
    if (mux8Btn) mux8Btn.setAttribute("aria-pressed", String(count === 8));
    if (muxLanesEl) muxLanesEl.classList.toggle("is-single", count === 1);
    pushMuxBatch(2, true);
  }

  function renderMux(statusText, tone = "ok") {
    const s = mux.stats();
    if (mxDelivered) mxDelivered.textContent = String(s.framesDelivered);
    if (mxDupes) mxDupes.textContent = String(s.duplicatesSuppressed);
    if (mxBytes) mxBytes.textContent = String(s.bytesDecoded);
    if (mxPeak) mxPeak.textContent = String(s.peakQueuedFrames);
    if (muxDiagEl && statusText) {
      muxDiagEl.textContent = statusText;
      muxDiagEl.className = `diag-box${tone === "warn" ? " is-warn" : tone === "error" ? " is-error" : ""}`;
    }
    if (!muxLanesEl) return;
    muxLanesEl.replaceChildren();
    for (const name of muxNames) {
      const slot = mux.stats(name);
      const ring = muxRings.get(name).stats();
      const card = document.createElement("div");
      card.className = "mux-lane";
      const pct = Math.min(100, Math.round((ring.size / ring.maxFrames) * 100));
      card.innerHTML = `
        <div class="mux-lane-top">
          <span class="mux-name">${name}</span>
          <span class="mux-cur">ack #${slot.committedSequence} / del #${slot.deliveredSequence}</span>
        </div>
        <div class="mux-bar-track"><div class="mux-bar-fill" style="width:${pct}%"></div></div>
        <div class="mux-meta">
          <span>queued: ${slot.queuedFrames}</span>
          <span>ring: ${ring.evictedBefore > 0 ? `${ring.evictedBefore}..${ring.latestSequence}` : `1..${ring.latestSequence}`}</span>
        </div>
      `;
      muxLanesEl.appendChild(card);
    }
  }

  function pushMuxBatch(rounds = 1, autoAck = false) {
    const frames = [];
    for (let r = 0; r < rounds; r++) {
      for (const name of muxNames) {
        const ring = muxRings.get(name);
        const entry = ring.append(`msg ${ring.stats().latestSequence + 1} on ${name}`);
        frames.push(entry.frame);
      }
    }
    const wire = encodeBatch(frames);
    for (const part of sliceBytes(wire, 37)) {
      mux.push(part, (delivery) => {
        if (autoAck) delivery.ack();
      });
    }
    renderMux(`Pushed ${frames.length} interleaved frames (${wire.byteLength} B via encodeBatch) across ${muxCount} stream(s).`, "ok");
  }

  mux1Btn?.addEventListener("click", () => initMux(1));
  mux8Btn?.addEventListener("click", () => initMux(8));
  document.getElementById("mux-push-btn")?.addEventListener("click", () => pushMuxBatch(1, false));
  document.getElementById("mux-reset-btn")?.addEventListener("click", () => initMux(muxCount));

  document.getElementById("mux-ack-btn")?.addEventListener("click", () => {
    let acked = 0;
    for (const name of muxNames) {
      const slot = mux.stats(name);
      for (let i = 0; i < slot.queuedFrames; i++) {
        mux.ack(name);
        acked++;
      }
    }
    renderMux(`Acknowledged ${acked} queued frame(s) in strict per-stream order.`, "ok");
  });

  document.getElementById("mux-evict-btn")?.addEventListener("click", () => {
    pushMuxBatch(5, true);
    const firstRing = muxRings.get(muxNames[0]);
    const check = firstRing.replayAfter(0);
    renderMux(
      `Ring buffer cap (6 frames) reached on ${muxNames[0]}: replayAfter(0) -> gap: ${check.gap}, evictedBefore(): ${firstRing.evictedBefore()}, retained ${check.earliestSequence}..${check.latestSequence}.`,
      check.gap ? "warn" : "ok",
    );
  });

  initMux(8);

  // --- D. Footer Monumental Specimen & 264px Inspector ---
  const twChunk = document.getElementById("tw-chunk");
  const twChunkOut = document.getElementById("tw-chunk-out");
  const twPause = document.getElementById("tw-pause");
  const fsSelTag = document.getElementById("footer-sel-tag");
  const fsLockBadge = document.getElementById("fs-lock-badge");
  const fsChunkVal = document.getElementById("fs-chunk-val");
  const fsStreamsVal = document.getElementById("fs-streams-val");
  const fsDupesVal = document.getElementById("fs-dupes-val");
  const fsTimeline = document.getElementById("fs-timeline");
  const fsFootMode = document.getElementById("fs-foot-mode");
  const fsFootBytes = document.getElementById("fs-foot-bytes");

  const footState = {
    chunkBytes: 24,
    faultMode: "clean",
    streams: 4,
    paused: reducedMotionMq.matches,
  };

  let footMux = null;
  let footSeq = 0;
  let footCursor = 0;
  let footRows = [];
  let footTimer = 0;

  function syncRangeFill(input) {
    if (!input) return;
    const min = Number(input.min || 0);
    const max = Number(input.max || 100);
    const val = Number(input.value || 0);
    const p = max > min ? (val - min) / (max - min) : 0;
    input.style.setProperty("--p", p.toFixed(4));
  }

  function resetFootSpecimen() {
    footSeq = 0;
    footCursor = 0;
    footRows = [];
    const names = Array.from({ length: footState.streams }, (_, i) => `s${i + 1}`);
    footMux = createStreamMultiplexer({
      parse: String,
      cursors: names.map((stream) => ({ stream, afterSequence: 0 })),
      allowDynamicStreams: false,
    });
    for (let i = 0; i < 4; i++) tickFootSpecimen();
  }

  function tickFootSpecimen() {
    if (!footMux) return;
    const idx = footSeq % footState.streams;
    const stream = `s${idx + 1}`;
    const cur = footMux.cursor(stream);
    const nextSeq = cur.afterSequence + 1;
    footSeq++;
    footCursor += 7;

    if (footState.faultMode === "dupes" && cur.afterSequence >= 1 && footSeq % 2 === 0) {
      const dupeWire = encode({ stream, sequence: cur.afterSequence, cursor: cur.cursor ?? cur.afterSequence, data: "replay" });
      footMux.push(dupeWire, () => {});
      footRows.push({
        label: `${stream} #${cur.afterSequence}`,
        pct: 100,
        state: "SKIP",
        kind: "dupe",
      });
    } else {
      const wire = encode({ stream, sequence: nextSeq, cursor: footCursor, data: `pkt-${nextSeq}` });
      const slices = sliceBytes(wire, footState.chunkBytes);
      for (const s of slices) {
        footMux.push(s, (d) => d.ack());
      }
      footRows.push({
        label: `${stream} #${nextSeq}`,
        pct: Math.min(100, Math.max(24, Math.round((footState.chunkBytes / 128) * 100))),
        state: footState.faultMode === "replay" && footSeq % 3 === 0 ? "REPLAY" : "ACK",
        kind: "acked",
      });
    }

    const st = footMux.stats();
    const latest = footMux.cursor(stream);
    if (fsSelTag) {
      fsSelTag.textContent = `seq ${latest.afterSequence} · cursor ${latest.cursor ?? latest.afterSequence} · ACK LOCKED`;
    }
    if (fsLockBadge) {
      fsLockBadge.textContent = footState.faultMode === "replay" ? "REPLAY LOCK" : footState.faultMode === "dupes" ? "DEDUPE GATE" : "ACK LOCKED";
      fsLockBadge.className = `fs-lock${footState.faultMode === "clean" ? "" : " is-replay"}`;
    }
    if (fsChunkVal) fsChunkVal.textContent = `${footState.chunkBytes} B`;
    if (fsStreamsVal) fsStreamsVal.textContent = `${footState.streams} ${footState.streams === 1 ? "stream" : "mux"}`;
    if (fsDupesVal) fsDupesVal.textContent = String(st.duplicatesSuppressed);
    if (fsFootMode) fsFootMode.textContent = `mode: ${footState.faultMode}`;
    if (fsFootBytes) fsFootBytes.textContent = `${st.bytesDecoded} B decoded`;

    if (fsTimeline) {
      fsTimeline.replaceChildren();
      for (const r of footRows.slice(-5)) {
        const div = document.createElement("div");
        div.className = `fs-packet ${r.kind === "dupe" ? "is-dupe" : "is-acked"}`;
        div.innerHTML = `
          <span>${r.label}</span>
          <div class="fs-packet-bar"><div class="fs-packet-fill" style="width:${r.pct}%"></div></div>
          <span class="fs-packet-state">${r.state}</span>
        `;
        fsTimeline.appendChild(div);
      }
    }
  }

  function syncFootTimer() {
    if (footTimer) {
      clearInterval(footTimer);
      footTimer = 0;
    }
    if (twPause) {
      twPause.setAttribute("aria-pressed", String(footState.paused));
      twPause.textContent = footState.paused ? "Play specimen" : "Pause specimen";
    }
    if (!footState.paused && !reducedMotionMq.matches) {
      footTimer = window.setInterval(() => {
        if (!document.hidden) tickFootSpecimen();
      }, 1700);
    }
  }

  if (twChunk) {
    syncRangeFill(twChunk);
    twChunk.addEventListener("input", () => {
      footState.chunkBytes = Number(twChunk.value);
      if (twChunkOut) twChunkOut.textContent = `${footState.chunkBytes} B`;
      syncRangeFill(twChunk);
      tickFootSpecimen();
    });
  }

  for (const r of document.querySelectorAll('input[name="tw-fault"]')) {
    r.addEventListener("change", () => {
      if (!r.checked) return;
      footState.faultMode = r.value;
      const modeIdx = r.value === "replay" ? 1 : r.value === "dupes" ? 2 : 0;
      footerShader.setParams({ mode: modeIdx });
      tickFootSpecimen();
    });
  }

  for (const r of document.querySelectorAll('input[name="tw-streams"]')) {
    r.addEventListener("change", () => {
      if (!r.checked) return;
      footState.streams = Number(r.value);
      resetFootSpecimen();
    });
  }

  for (const r of document.querySelectorAll('input[name="tw-accent"]')) {
    r.addEventListener("change", () => {
      if (!r.checked) return;
      if (r.value === "emerald") delete document.documentElement.dataset.accent;
      else document.documentElement.dataset.accent = r.value;
      syncShaderPalettes();
    });
  }

  twPause?.addEventListener("click", () => {
    footState.paused = !footState.paused;
    syncFootTimer();
  });

  resetFootSpecimen();
  syncFootTimer();
}

document.getElementById("demo-retry")?.addEventListener("click", mountRuntimeDemos);
mountRuntimeDemos();

const loadTrack = () => {
  const mod = "./" + "track.js";
  import(mod).then((m) => m.initTracking?.()).catch(() => {});
};
if (document.readyState === "complete") loadTrack();
else window.addEventListener("load", loadTrack, { once: true });
