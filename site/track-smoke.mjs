#!/usr/bin/env node
// Playwright Chromium smoke verification for cookieless marketing tracking (not published to Pages).
// Usage: PLAYWRIGHT_MODULE=/path/to/playwright/index.mjs node site/track-smoke.mjs

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { startServer } from "./serve.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const BASE_PATH = "/open-resumable-chat-stream/";
const REPO_URL = "https://github.com/phil8-li/open-resumable-chat-stream";

async function loadPlaywright() {
  const candidates = [];
  if (process.env.PLAYWRIGHT_MODULE) candidates.push(pathToFileURL(path.resolve(process.env.PLAYWRIGHT_MODULE)).href);
  if (process.env.SITE_PLAYWRIGHT_DIR) {
    const dir = path.resolve(process.env.SITE_PLAYWRIGHT_DIR);
    for (const rel of ["index.mjs", "node_modules/playwright/index.mjs", "node_modules/playwright-core/index.mjs"]) {
      const full = path.join(dir, rel);
      if (fs.existsSync(full)) candidates.push(pathToFileURL(full).href);
    }
  }
  candidates.push("playwright", "playwright-core");
  for (const spec of candidates) {
    try {
      const mod = await import(spec);
      if (mod.chromium) return mod;
    } catch {}
  }
  throw new Error("Playwright not found; set PLAYWRIGHT_MODULE or SITE_PLAYWRIGHT_DIR");
}

function verifyIcoFrames(ico) {
  assert.equal(ico.readUInt16LE(0), 0, "favicon.ico reserved header");
  assert.equal(ico.readUInt16LE(2), 1, "favicon.ico type=1");
  const count = ico.readUInt16LE(4);
  assert.equal(count, 3, "favicon.ico must have 3 frames");
  const pngSig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const sizes = [];
  for (let i = 0; i < count; i++) {
    const base = 6 + i * 16;
    const w = ico.readUInt8(base) || 256;
    const h = ico.readUInt8(base + 1) || 256;
    const len = ico.readUInt32LE(base + 8);
    const off = ico.readUInt32LE(base + 12);
    const frame = ico.subarray(off, off + len);
    assert(frame.subarray(0, 8).equals(pngSig), `ICO frame ${i} must be PNG`);
    assert.equal(frame.subarray(12, 16).toString("ascii"), "IHDR", `ICO frame ${i} missing IHDR`);
    assert.equal(frame.readUInt32BE(16), w, `ICO frame ${i} PNG width mismatch`);
    assert.equal(frame.readUInt32BE(20), h, `ICO frame ${i} PNG height mismatch`);
    sizes.push(`${w}x${h}`);
  }
  assert.deepEqual(sizes, ["16x16", "32x32", "48x48"], `unexpected ICO sizes: ${sizes}`);
}

function checkStatic(stageDir) {
  const trackBuf = fs.readFileSync(path.join(HERE, "track.js"));
  const trackText = trackBuf.toString("utf8");
  assert(trackBuf.length > 0 && trackBuf.length < 2900, `track.js must be < 2900 bytes, got ${trackBuf.length}`);
  assert(!/\b(document\.cookie|localStorage|sessionStorage)\b/.test(trackText), "track.js must not use cookies or web storage");
  const codeMatch = trackText.match(/export\s+const\s+GOATCOUNTER_SITE_CODE\s*=\s*["']([^"']*)["']/);
  assert(codeMatch, "GOATCOUNTER_SITE_CODE export missing");

  const ico = fs.readFileSync(path.join(HERE, "favicon.ico"));
  verifyIcoFrames(ico);

  for (const req of ["favicon.ico", "track.js", "llms-full.txt"]) {
    assert(fs.existsSync(path.join(stageDir, req)), `staged missing ${req}`);
  }
  for (const ban of ["track-smoke.mjs", "aeo-gen.mjs", "aeo-audit.mjs", "entity.json", "docs/growth-learnings.md"]) {
    assert(!fs.existsSync(path.join(stageDir, ban)), `staged leaked ${ban}`);
  }
  console.log(`STATIC OK: track.js=${trackBuf.length}B (<2900B), favicon.ico=${ico.length}B (16/32/48 PNG), stage manifest clean`);
  return codeMatch[1];
}

const stageDir = fs.mkdtempSync(path.join(os.tmpdir(), "track-smoke-orcs-"));
execFileSync(process.execPath, [path.join(HERE, "stage.mjs"), "--out", stageDir], { stdio: "pipe" });
const configuredCode = checkStatic(stageDir);

const { chromium } = await loadPlaywright();
const srv = await startServer({ root: stageDir, port: 0, subpath: BASE_PATH });
const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN });

try {
  // 1. Default load on / and /compare/
  for (const sub of ["", "compare/"]) {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    const consoleErrs = [], pageErrs = [], gcReqs = [];
    let trackSeen = false;
    await page.route("https://gc.zgo.at/**", (r) => r.fulfill({ status: 200, contentType: "application/javascript", body: "" }));
    page.on("console", (m) => { if (m.type() === "error") consoleErrs.push(m.text()); });
    page.on("pageerror", (e) => pageErrs.push(e.message));
    page.on("request", (r) => {
      if (/gc\.zgo\.at|goatcounter\.com/i.test(r.url())) gcReqs.push(r.url());
      if (r.url().endsWith("/track.js")) trackSeen = true;
    });

    await page.goto(srv.url + sub, { waitUntil: "load" });
    await page.waitForTimeout(250);
    const icoResp = await page.request.get(srv.url + "favicon.ico");
    assert.equal(icoResp.status(), 200);
    assert(trackSeen, `${sub}: track.js loaded after load`);
    assert.equal(consoleErrs.length, 0, `${sub}: console errors: ${consoleErrs.join("; ")}`);
    assert.equal(pageErrs.length, 0, `${sub}: page errors: ${pageErrs.join("; ")}`);
    const state = await page.evaluate(() => ({
      cookies: document.cookie, ls: localStorage.length, ss: sessionStorage.length,
      gcType: typeof window.goatcounter,
      gcScripts: document.querySelectorAll("script[data-goatcounter]").length,
    }));
    assert.equal(state.cookies, "");
    assert.equal(state.ls, 0);
    assert.equal(state.ss, 0);
    if (!configuredCode) {
      assert.equal(gcReqs.length, 0);
      assert.equal(state.gcType, "undefined");
      assert.equal(state.gcScripts, 0);
    }
    await ctx.close();

    if (!configuredCode) {
      const ctx2 = await browser.newContext({ viewport: { width: 1280, height: 720 } });
      const p2 = await ctx2.newPage();
      await p2.addInitScript(() => {
        window.__gcEvents = [];
        window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
      });
      await p2.goto(srv.url + sub + "?utm_source=x&utm_campaign=noop", { waitUntil: "load" });
      await p2.waitForTimeout(250);
      const evs = await p2.evaluate(() => ({ count: window.__gcEvents.length, hasPath: "path" in window.goatcounter }));
      assert.equal(evs.count, 0);
      assert.equal(evs.hasPath, false);
      await ctx2.close();
    }
    console.log(`DEFAULT LOAD OK: /${sub}`);
  }

  // 2. Instrumented active mode on /
  {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    await page.route("https://gc.zgo.at/**", (r) => r.fulfill({ status: 200, contentType: "application/javascript", body: "" }));
    await page.clock.install();
    await page.addInitScript(() => {
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    const qs = "?utm_source=x&utm_campaign=orcs-launch-v1&utm_medium=social&utm_content=hero&fbclid=stripme";
    await page.goto(srv.url + qs, { waitUntil: "load" });
    await page.clock.runFor(100);
    await page.evaluate(async () => {
      const m = await import("./track.js");
      m.initTracking({ siteCode: "smoke-test", engageMs: 30000 });
    });

    const norm = await page.evaluate(() => window.goatcounter.path(location.pathname));
    assert.equal(norm, `${BASE_PATH}?utm_source=x&utm_medium=social&utm_campaign=orcs-launch-v1&utm_content=hero`);

    await page.evaluate(() => {
      document.addEventListener("click", (e) => { if (e.target.closest("a[href]")) e.preventDefault(); }, false);
    });

    await page.locator(`#top a[href="${REPO_URL}"]`).first().click();
    await page.locator(`a[href="${REPO_URL}/issues"]`).first().click();
    await page.locator(`a[href="${REPO_URL}/blob/main/CONTRIBUTING.md"]`).first().click();
    await page.locator('a[href="./compare/"]').first().click();
    await page.locator('a[href="./setup.md"]').first().click();
    await page.locator('[data-copy][aria-label="Copy install command"]').click();
    await page.locator('[data-copy][aria-label="Copy quickstart.mjs"]').click();

    await page.evaluate((repo) => {
      const box = document.createElement("div");
      for (const href of [`${repo}#readme`, `${repo}/releases`, `${repo}/releases/download/v0.2.0/app.dmg`, `${repo}/releases/download/v0.2.0/app.zip`, `${repo}/releases/download/v0.2.0/app.tar.gz`]) {
        const a = document.createElement("a");
        a.href = href; a.textContent = href; box.appendChild(a);
      }
      for (const command of ["npm test", `git clone ${repo}.git`]) {
        const tbtn = document.createElement("button");
        tbtn.setAttribute("data-copy", command);
        box.appendChild(tbtn);
      }
      document.body.appendChild(box);
      for (const el of box.querySelectorAll("a,button")) el.click();
      box.remove();
    }, REPO_URL);

    await page.evaluate(() => window.scrollTo({ top: 0, behavior: "instant" }));
    await page.clock.runFor(100);
    // Tab traversal & non-control click must NOT trigger demo:interaction
    await page.locator("#hero-run").focus();
    await page.keyboard.press("Tab");
    await page.locator(".hero-copy h1").click();
    const beforeDemo = await page.evaluate(() => window.__gcEvents.filter((e) => e.path === "demo:interaction").length);
    assert.equal(beforeDemo, 0);

    await page.locator("#hero-run").click();
    await page.locator("#hero-run").click();

    await page.evaluate(() => {
      const h = document.documentElement.scrollHeight;
      window.scrollTo({ top: Math.round(h * 0.55), behavior: "instant" });
      window.dispatchEvent(new Event("scroll"));
      window.scrollTo({ top: h, behavior: "instant" });
      window.dispatchEvent(new Event("scroll"));
    });

    await page.clock.runFor(30500);

    const events = await page.evaluate(() => window.__gcEvents);
    const names = events.map((e) => e.path);
    assert(events.every((e) => e.event === true));
    const countOf = (n) => names.filter((x) => x === n).length;
    assert.equal(countOf("source:x"), 1);
    assert.equal(countOf("campaign:orcs-launch-v1"), 1);
    assert.equal(countOf("click:github-repo"), 1);
    assert.equal(countOf("click:releases"), 1);
    assert.equal(countOf("download:dmg"), 1);
    assert.equal(countOf("download:zip"), 1);
    assert.equal(countOf("download:tarball"), 1);
    assert.equal(countOf("click:compare"), 1);
    assert.equal(countOf("click:docs"), 1);
    assert.equal(countOf("copy:install-commands"), 1);
    assert.equal(countOf("copy:clone-commands"), 1);
    assert.equal(countOf("copy:snippet"), 1);
    assert.equal(countOf("copy:test-commands"), 1);
    assert.equal(countOf("demo:interaction"), 1);
    assert.equal(countOf("scroll:50"), 1);
    assert.equal(countOf("scroll:90"), 1);
    assert.equal(countOf("engaged:30s"), 1);
    await ctx.close();
    console.log(`INSTRUMENTED HOME OK: ${events.length} verified events`);
  }

  // 3. Instrumented /compare/: internal referrer suppresses source:direct; skip link never fires click:compare
  {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    await page.route("https://gc.zgo.at/**", (r) => r.fulfill({ status: 200, contentType: "application/javascript", body: "" }));
    await page.clock.install();
    await page.addInitScript(() => {
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    await page.goto(srv.url, { waitUntil: "load" });
    await page.locator('footer a[href="./compare/"]').first().click();
    await page.waitForURL("**/compare/");
    await page.clock.runFor(100);
    await page.evaluate(async () => {
      const m = await import("../track.js");
      m.initTracking({ siteCode: "smoke-test", engageMs: 30000 });
      document.addEventListener("click", (e) => { if (e.target.closest("a[href]")) e.preventDefault(); }, false);
    });
    await page.evaluate(() => document.querySelector('a[href="#main"]').click());
    await page.locator(`a[href="${REPO_URL}"]`).first().click();
    await page.locator('a[href="../setup.md"]').first().click();
    await page.evaluate(() => {
      window.scrollTo({ top: document.documentElement.scrollHeight, behavior: "instant" });
      window.dispatchEvent(new Event("scroll"));
    });
    await page.clock.runFor(30500);
    const names = await page.evaluate(() => window.__gcEvents.map((e) => e.path));
    assert(!names.some((n) => n.startsWith("source:")), `internal nav must not emit source:*, got ${names}`);
    assert(!names.includes("click:compare"), `skip link on /compare/ must not emit click:compare, got ${names}`);
    for (const expected of ["click:github-repo", "click:docs", "scroll:50", "scroll:90", "engaged:30s"]) {
      assert(names.includes(expected), `compare missing ${expected}`);
    }
    await ctx.close();
    console.log("INSTRUMENTED COMPARE + SAME-HOST REFERRER + SKIP-LINK GUARD OK");
  }

  // 4. DNT AND GPC tests
  for (const [label, initFn] of [
    ["DNT", () => Object.defineProperty(navigator, "doNotTrack", { value: "1", configurable: true })],
    ["GPC", () => Object.defineProperty(navigator, "globalPrivacyControl", { value: true, configurable: true })],
  ]) {
    const ctx = await browser.newContext();
    const page = await ctx.newPage();
    await page.addInitScript(initFn);
    await page.addInitScript(() => {
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    await page.goto(srv.url + "?utm_source=x&utm_campaign=privacy-test", { waitUntil: "load" });
    await page.waitForTimeout(200);
    const res = await page.evaluate(async () => {
      const m = await import("./track.js");
      return {
        initOk: m.initTracking({ siteCode: "smoke-test" }),
        injectOk: m.injectGoatCounter("smoke-test"),
        events: window.__gcEvents.length,
        scripts: document.querySelectorAll("script[data-goatcounter]").length,
      };
    });
    assert.equal(res.initOk, false);
    assert.equal(res.injectOk, false);
    assert.equal(res.events, 0);
    assert.equal(res.scripts, 0);
    await ctx.close();
    console.log(`${label} RESPECT OK`);
  }

  // 5. Single guarded injection + onerror cleanup & retry
  {
    const ctx = await browser.newContext();
    const page = await ctx.newPage();
    await page.route("https://gc.zgo.at/**", (r) => r.fulfill({ status: 200, contentType: "application/javascript", body: "" }));
    await page.goto(srv.url, { waitUntil: "load" });
    const res = await page.evaluate(async () => {
      const m = await import("./track.js");
      const empty = m.injectGoatCounter("");
      const invalid = m.injectGoatCounter("bad code!");
      const first = m.injectGoatCounter("smoke-test");
      const second = m.injectGoatCounter("smoke-test");
      const scripts = [...document.querySelectorAll("script[data-goatcounter]")].map((s) => ({
        defer: s.defer, async: s.async, src: s.src, gc: s.dataset.goatcounter,
      }));
      return { empty, invalid, first, second, scripts };
    });
    assert.equal(res.empty, false);
    assert.equal(res.invalid, false);
    assert.equal(res.first, true);
    assert.equal(res.second, false);
    assert.equal(res.scripts.length, 1);
    assert.equal(res.scripts[0].defer, true);
    assert.equal(res.scripts[0].async, true);
    assert.equal(res.scripts[0].src, "https://gc.zgo.at/count.js");
    assert.equal(res.scripts[0].gc, "https://smoke-test.goatcounter.com/count");
    await ctx.close();

    const ctx2 = await browser.newContext();
    const p2 = await ctx2.newPage();
    const consoleErrs = [], pageErrs = [];
    p2.on("console", (m) => { if (m.type() === "error" && !/ERR_FAILED|Failed to load resource/i.test(m.text())) consoleErrs.push(m.text()); });
    p2.on("pageerror", (e) => pageErrs.push(e.message));
    await p2.route("https://gc.zgo.at/**", (r) => r.abort());
    await p2.goto(srv.url, { waitUntil: "load" });
    const firstAbort = await p2.evaluate(async () => (await import("./track.js")).injectGoatCounter("smoke-test"));
    assert.equal(firstAbort, true);
    await p2.waitForFunction(() => document.querySelectorAll("script[data-goatcounter]").length === 0, undefined, { timeout: 3000 });
    const retryOk = await p2.evaluate(async () => (await import("./track.js")).injectGoatCounter("smoke-test"));
    assert.equal(retryOk, true);
    assert.equal(consoleErrs.length, 0);
    assert.equal(pageErrs.length, 0);
    await ctx2.close();
    console.log("INJECTION IDEMPOTENCY + ONERROR RECOVERY OK");
  }

  console.log("TRACK SMOKE PASS (all checks verified in Chromium)");
} finally {
  await browser.close();
  await srv.close();
  fs.rmSync(stageDir, { recursive: true, force: true });
}
