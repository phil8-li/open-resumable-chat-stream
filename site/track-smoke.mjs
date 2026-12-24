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

function checkStatic(stageDir) {
  const trackBuf = fs.readFileSync(path.join(HERE, "track.js"));
  const trackText = trackBuf.toString("utf8");
  assert(trackBuf.length > 0 && trackBuf.length < 3072, `track.js must be < 3072 bytes, got ${trackBuf.length}`);
  assert(!/\b(document\.cookie|localStorage|sessionStorage)\b/.test(trackText), "track.js must not use cookies or web storage");
  assert(/export\s+const\s+GOATCOUNTER_SITE_CODE\s*=\s*""/.test(trackText), "GOATCOUNTER_SITE_CODE must default to empty string");

  const ico = fs.readFileSync(path.join(HERE, "favicon.ico"));
  assert.equal(ico.readUInt16LE(0), 0, "favicon.ico reserved header");
  assert.equal(ico.readUInt16LE(2), 1, "favicon.ico type=1");
  assert.equal(ico.readUInt16LE(4), 3, "favicon.ico 3 sizes (16/32/48)");

  for (const req of ["favicon.ico", "track.js", "llms-full.txt"]) {
    assert(fs.existsSync(path.join(stageDir, req)), `staged missing ${req}`);
  }
  for (const ban of ["track-smoke.mjs", "aeo-gen.mjs", "aeo-audit.mjs", "entity.json", "docs/growth-learnings.md"]) {
    assert(!fs.existsSync(path.join(stageDir, ban)), `staged leaked ${ban}`);
  }
  console.log(`STATIC OK: track.js=${trackBuf.length}B (<3072B), favicon.ico=${ico.length}B (3 frames), stage manifest clean`);
}

const stageDir = fs.mkdtempSync(path.join(os.tmpdir(), "track-smoke-orcs-"));
execFileSync(process.execPath, [path.join(HERE, "stage.mjs"), "--out", stageDir], { stdio: "pipe" });
checkStatic(stageDir);

const { chromium } = await loadPlaywright();
const srv = await startServer({ root: stageDir, port: 0, subpath: BASE_PATH });
const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN });

try {
  // 1. Default load on index.html and compare/index.html
  for (const sub of ["", "compare/"]) {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    const consoleErrs = [], pageErrs = [], gcReqs = [];
    let trackSeen = false;
    page.on("console", (m) => { if (m.type() === "error") consoleErrs.push(m.text()); });
    page.on("pageerror", (e) => pageErrs.push(e.message));
    page.on("request", (r) => {
      if (/gc\.zgo\.at|goatcounter\.com/i.test(r.url())) gcReqs.push(r.url());
      if (r.url().endsWith("/track.js")) trackSeen = true;
    });

    await page.goto(srv.url + sub, { waitUntil: "load" });
    await page.waitForTimeout(250);
    const icoResp = await page.request.get(srv.url + "favicon.ico");
    assert.equal(icoResp.status(), 200, `${sub}: favicon.ico HTTP 200`);
    assert(trackSeen, `${sub}: track.js loaded after load`);
    assert.equal(gcReqs.length, 0, `${sub}: zero GoatCounter requests when code is empty`);
    assert.equal(consoleErrs.length, 0, `${sub}: console errors: ${consoleErrs.join("; ")}`);
    assert.equal(pageErrs.length, 0, `${sub}: page errors: ${pageErrs.join("; ")}`);
    const state = await page.evaluate(() => ({
      cookies: document.cookie, ls: localStorage.length, ss: sessionStorage.length,
      gcScripts: document.querySelectorAll("script[data-goatcounter]").length,
    }));
    assert.equal(state.cookies, "", `${sub}: zero cookies`);
    assert.equal(state.ls, 0, `${sub}: zero localStorage items`);
    assert.equal(state.ss, 0, `${sub}: zero sessionStorage items`);
    assert.equal(state.gcScripts, 0, `${sub}: zero GoatCounter script tags`);
    await ctx.close();
    console.log(`DEFAULT LOAD OK: /${sub}`);
  }

  // 2. Instrumented load on index.html
  {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    await page.clock.install();
    await page.addInitScript(() => {
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    const qs = "?utm_source=x&utm_campaign=launch-smoke&utm_medium=social&utm_content=hero&fbclid=stripme";
    await page.goto(srv.url + qs, { waitUntil: "load" });
    await page.clock.runFor(100);
    await page.waitForFunction(() => window.__gcEvents.some((e) => e.path === "source:x"), undefined, { timeout: 5000 });

    const norm = await page.evaluate(() => window.goatcounter.path(location.pathname));
    assert.equal(norm, `${BASE_PATH}?utm_source=x&utm_medium=social&utm_campaign=launch-smoke&utm_content=hero`);

    await page.evaluate(() => {
      document.addEventListener("click", (e) => { if (e.target.closest("a[href]")) e.preventDefault(); }, false);
    });

    await page.locator(`#top a[href="${REPO_URL}"]`).first().click();
    await page.locator(`a[href="${REPO_URL}/issues/new"]`).first().click();
    await page.locator(`a[href="${REPO_URL}/blob/main/CONTRIBUTING.md"]`).first().click();
    await page.locator('a[href="./compare/"]').first().click();
    await page.locator('a[href="./setup.md"]').first().click();
    await page.locator('[data-copy][aria-label="Copy npm install command"]').click();
    await page.locator('[data-copy][aria-label="Copy clone and test commands"]').click();

    await page.evaluate((repo) => {
      const box = document.createElement("div");
      for (const href of [`${repo}#readme`, `${repo}/releases`, `${repo}/releases/download/v0.2.0/app.dmg`, `${repo}/releases/download/v0.2.0/app.zip`, `${repo}/releases/download/v0.2.0/app.tar.gz`]) {
        const a = document.createElement("a");
        a.href = href; a.textContent = href; box.appendChild(a);
      }
      document.body.appendChild(box);
      for (const a of box.querySelectorAll("a")) a.click();
      box.remove();
    }, REPO_URL);

    // Demo interaction (twice -> fires strictly once)
    await page.locator("#hero-drop-btn").click();
    await page.locator("#hero-drop-btn").click();

    // Scroll 50% and 95%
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
    assert(events.every((e) => e.event === true), "every event must set event: true");
    const countOf = (n) => names.filter((x) => x === n).length;
    assert.equal(countOf("source:x"), 1);
    assert.equal(countOf("campaign:launch-smoke"), 1);
    assert.equal(countOf("click:github-repo"), 1, "excludes /issues, /blob, #readme");
    assert.equal(countOf("click:releases"), 1);
    assert.equal(countOf("download:dmg"), 1);
    assert.equal(countOf("download:zip"), 1);
    assert.equal(countOf("download:tarball"), 1);
    assert.equal(countOf("click:compare"), 1);
    assert.equal(countOf("click:docs"), 1);
    assert.equal(countOf("copy:install-commands"), 1);
    assert.equal(countOf("copy:clone-commands"), 1);
    assert.equal(countOf("demo:interaction"), 1, "fires strictly once");
    assert.equal(countOf("scroll:50"), 1);
    assert.equal(countOf("scroll:90"), 1);
    assert.equal(countOf("engaged:30s"), 1);
    await ctx.close();
    console.log(`INSTRUMENTED HOME OK: ${events.length} verified events`);
  }

  // 3. Instrumented load on compare/index.html
  {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 720 } });
    const page = await ctx.newPage();
    await page.clock.install();
    await page.addInitScript(() => {
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    await page.goto(srv.url + "compare/?utm_source=hn&utm_campaign=cmp-smoke", { waitUntil: "load" });
    await page.clock.runFor(100);
    await page.waitForFunction(() => window.__gcEvents.some((e) => e.path === "source:hn"), undefined, { timeout: 5000 });
    await page.evaluate(() => {
      document.addEventListener("click", (e) => { if (e.target.closest("a[href]")) e.preventDefault(); }, false);
    });
    await page.locator(`a[href="${REPO_URL}"]`).first().click();
    await page.locator('a[href="../setup.md"]').first().click();
    await page.evaluate(() => {
      window.scrollTo({ top: document.documentElement.scrollHeight, behavior: "instant" });
      window.dispatchEvent(new Event("scroll"));
    });
    await page.clock.runFor(30500);
    const names = await page.evaluate(() => window.__gcEvents.map((e) => e.path));
    for (const expected of ["source:hn", "campaign:cmp-smoke", "click:github-repo", "click:docs", "scroll:50", "scroll:90", "engaged:30s"]) {
      assert(names.includes(expected), `compare missing ${expected}`);
    }
    await ctx.close();
    console.log("INSTRUMENTED COMPARE OK");
  }

  // 4. DNT test
  {
    const ctx = await browser.newContext();
    const page = await ctx.newPage();
    await page.addInitScript(() => {
      Object.defineProperty(navigator, "doNotTrack", { value: "1", configurable: true });
      window.__gcEvents = [];
      window.goatcounter = { count(ev) { window.__gcEvents.push(ev); } };
    });
    await page.goto(srv.url + "?utm_source=x&utm_campaign=dnt-test", { waitUntil: "load" });
    await page.waitForTimeout(250);
    const dntRes = await page.evaluate(async () => {
      const m = await import("./track.js");
      return { events: window.__gcEvents.length, injected: m.injectGoatCounter("smoke-test"), scripts: document.querySelectorAll("script[data-goatcounter]").length };
    });
    assert.equal(dntRes.events, 0);
    assert.equal(dntRes.injected, false);
    assert.equal(dntRes.scripts, 0);
    await ctx.close();
    console.log("DNT RESPECT OK");
  }

  // 5. Single guarded script injection & offline/blocked resilience
  {
    const ctx = await browser.newContext();
    const page = await ctx.newPage();
    const consoleErrs = [], pageErrs = [];
    page.on("console", (m) => { if (m.type() === "error" && !/ERR_FAILED|Failed to load resource/i.test(m.text())) consoleErrs.push(m.text()); });
    page.on("pageerror", (e) => pageErrs.push(e.message));
    await page.route("https://gc.zgo.at/**", (r) => r.abort());
    await page.goto(srv.url, { waitUntil: "load" });
    await page.waitForTimeout(200);
    const res = await page.evaluate(async () => {
      const m = await import("./track.js");
      const empty = m.injectGoatCounter("");
      const invalid = m.injectGoatCounter("bad code!");
      const first = m.injectGoatCounter("smoke-test");
      const second = m.injectGoatCounter("smoke-test");
      const scripts = [...document.querySelectorAll("script[data-goatcounter]")].map((s) => ({
        defer: s.defer, src: s.src, gc: s.dataset.goatcounter,
      }));
      return { empty, invalid, first, second, scripts };
    });
    await page.waitForTimeout(200);
    assert.equal(res.empty, false);
    assert.equal(res.invalid, false);
    assert.equal(res.first, true);
    assert.equal(res.second, false);
    assert.equal(res.scripts.length, 1);
    assert.equal(res.scripts[0].defer, true);
    assert.equal(res.scripts[0].src, "https://gc.zgo.at/count.js");
    assert.equal(res.scripts[0].gc, "https://smoke-test.goatcounter.com/count");
    assert.equal(consoleErrs.length, 0);
    assert.equal(pageErrs.length, 0);
    await ctx.close();
    console.log("INJECTION + BLOCKED RESILIENCE OK");
  }

  console.log("TRACK SMOKE PASS (all checks verified in Chromium)");
} finally {
  await browser.close();
  await srv.close();
  fs.rmSync(stageDir, { recursive: true, force: true });
}
