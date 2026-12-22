#!/usr/bin/env node
// Zero-dependency static quality gate for the Open Resumable Chat Stream landing site.
// Usage: node site/check.mjs [--only static]

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const SITE = path.join(ROOT, "site");
const CANONICAL = "https://phil8-li.github.io/open-resumable-chat-stream/";

const failures = [];
const notes = [];
const fail = (check, detail) => failures.push(`${check}: ${detail}`);
const pass = (check, detail) => notes.push(`OK  ${check}${detail ? ` (${detail})` : ""}`);

function read(rel) {
  return fs.readFileSync(path.join(ROOT, rel), "utf8");
}

function walkFiles(dir, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walkFiles(full, out);
    else out.push(full);
  }
  return out;
}

// 1. Package contract untouched (zero bloat)
{
  const pkg = JSON.parse(read("package.json"));
  const files = pkg.files || [];
  const leaked = files.filter((f) => /^(site|\.site|\.github)(\/|$)/.test(f));
  if (!Array.isArray(files) || files.length !== 1 || files[0] !== "dist" || leaked.length) {
    fail("package-files", `package.json#files must stay ["dist"], got ${JSON.stringify(files)}`);
  } else {
    pass("package-files", '["dist"] untouched, zero site bloat');
  }
  const gitignore = read(".gitignore");
  if (!/^\.site\/?$/m.test(gitignore)) {
    fail("gitignore", ".site/ must be listed in .gitignore");
  } else {
    pass("gitignore", ".site/ ignored");
  }
}

// 2. HTML metadata, AEO markers, headings, subpath safety, accessibility
function checkHtml(rel, { requireAeo = false } = {}) {
  const html = read(rel);
  if (!/^<!doctype html>/i.test(html.trim())) fail("html-doctype", `${rel} missing doctype`);
  if (!/<html\b[^>]*\blang="en"/i.test(html)) fail("html-lang", `${rel} missing lang="en"`);

  const titles = [...html.matchAll(/<title>([\s\S]*?)<\/title>/gi)].map((m) => m[1].trim());
  if (titles.length !== 1 || titles[0].length < 15 || titles[0].length > 90) {
    fail("html-title", `${rel} must have 1 title (15-90 chars), got ${titles.length}`);
  }
  const descs = [...html.matchAll(/<meta\s+name="description"\s+content="([^"]*)"/gi)].map((m) => m[1].trim());
  if (descs.length !== 1 || descs[0].length < 60 || descs[0].length > 200) {
    fail("html-desc", `${rel} must have 1 description (60-200 chars), got ${descs.length}`);
  }
  if (/user-scalable\s*=\s*no|maximum-scale\s*=\s*1(\.0+)?\b/i.test(html)) {
    fail("html-viewport", `${rel} disables viewport zoom`);
  }
  if (/\son[a-z]+\s*=\s*["']/i.test(html.replace(/<script[\s\S]*?<\/script>/gi, ""))) {
    fail("html-inline-handler", `${rel} contains inline on* handler`);
  }

  const stripped = html
    .replace(/<script[\s\S]*?<\/script>/gi, "")
    .replace(/<style[\s\S]*?<\/style>/gi, "")
    .replace(/<!--[\s\S]*?-->/g, "");

  const headings = [...stripped.matchAll(/<h([1-6])\b[^>]*>([\s\S]*?)<\/h\1>/gi)].map((m) => Number(m[1]));
  if (headings.filter((n) => n === 1).length !== 1) {
    fail("html-h1", `${rel} expected 1 <h1>, got ${headings.filter((n) => n === 1).length}`);
  }
  for (let i = 1; i < headings.length; i++) {
    if (headings[i] > headings[i - 1] + 1) {
      fail("html-headings", `${rel} skipped heading level h${headings[i - 1]} -> h${headings[i]}`);
    }
  }

  for (const m of stripped.matchAll(/<(div|span)\b([^>]*\baria-label\s*=[^>]*)>/gi)) {
    if (!/\brole\s*=/i.test(m[2])) {
      fail("a11y-generic-label", `${rel} <${m[1]}> has aria-label without role`);
    }
  }

  for (const m of stripped.matchAll(/<a\b([^>]*\btarget="_blank"[^>]*)>/gi)) {
    if (!/\brel="[^"]*\b(noopener|noreferrer)\b[^"]*"/i.test(m[1])) {
      fail("link-rel", `${rel} target="_blank" missing rel="noopener"`);
    }
  }

  for (const m of stripped.matchAll(/\b(?:href|src)="(\/[^/][^"]*)"/gi)) {
    fail("subpath-ref", `${rel} uses root-relative ref "${m[1]}"`);
  }

  const ids = new Set([...stripped.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]));
  for (const m of stripped.matchAll(/\bhref="#([^"]+)"/g)) {
    if (m[1] && !ids.has(m[1])) {
      fail("fragment", `${rel} references missing #${m[1]}`);
    }
  }

  if (requireAeo) {
    if (!html.includes("<!-- AEO:JSONLD:START -->") || !html.includes("<!-- AEO:JSONLD:END -->")) {
      fail("aeo-markers", `${rel} missing AEO:JSONLD markers`);
    }
    const canon = html.match(/<link\s+rel="canonical"\s+href="([^"]+)"/i)?.[1];
    const ogUrl = html.match(/<meta\s+property="og:url"\s+content="([^"]+)"/i)?.[1];
    const ogImg = html.match(/<meta\s+property="og:image"\s+content="([^"]+)"/i)?.[1];
    const twCard = html.match(/<meta\s+name="twitter:card"\s+content="([^"]+)"/i)?.[1];
    if (canon !== CANONICAL || ogUrl !== CANONICAL) fail("seo-canonical", `canonical/og:url mismatch (${canon} vs ${ogUrl})`);
    if (!ogImg || !ogImg.startsWith("https://")) fail("seo-og-image", `og:image must be absolute HTTPS (${ogImg})`);
    if (twCard !== "summary_large_image") fail("seo-twitter", "twitter:card must be summary_large_image");
    if (!html.includes('name="color-scheme"') || !html.includes('name="theme-color"')) {
      fail("seo-theme", `${rel} missing color-scheme or theme-color`);
    }
  }
  pass("html", `${rel} (${headings.length} headings)`);
}

checkHtml("site/index.html", { requireAeo: true });
if (fs.existsSync(path.join(SITE, "compare/index.html"))) {
  checkHtml("site/compare/index.html");
}

// 3. CSS token isolation & safe units
const css = read("site/styles.css");
const tokenStart = css.indexOf("/* --- TOKENS:START --- */");
const tokenEnd = css.indexOf("/* --- TOKENS:END --- */");
if (tokenStart < 0 || tokenEnd < 0 || tokenEnd <= tokenStart) {
  fail("css-token-markers", "site/styles.css missing TOKENS:START / TOKENS:END markers");
} else {
  const outside = (css.slice(0, tokenStart) + css.slice(tokenEnd)).replace(/\/\*[\s\S]*?\*\//g, "");
  const rawHex = [...outside.matchAll(/#[0-9a-fA-F]{3,8}\b/g)].map((m) => m[0]);
  if (rawHex.length > 0) {
    fail("css-raw-hex", `site/styles.css has raw hex outside token block: ${[...new Set(rawHex)].join(", ")}`);
  } else {
    pass("css-raw-hex", "0 raw hex outside token blocks");
  }
}
const cleanCss = css.replace(/\/\*[\s\S]*?\*\//g, "");
if (/\b100vw\b/.test(cleanCss)) fail("css-100vw", "site/styles.css uses 100vw");
if (/\b100vh\b|\d+vh\b/.test(cleanCss)) fail("css-vh", "site/styles.css uses vh instead of svh/dvh");
if (/transition\s*:\s*all\b/.test(cleanCss)) fail("css-transition-all", "site/styles.css uses transition: all");
if (!/text-rendering:\s*geometricPrecision/.test(cleanCss)) fail("css-inter-fix", "missing geometricPrecision Inter fix");
pass("css-units", "no 100vw, vh, or transition: all");

// 4. DESIGN.md YAML frontmatter 1:1 token parity with site/styles.css :root
{
  const designMd = read("DESIGN.md");
  const fm = designMd.match(/^---\n([\s\S]*?)\n---/)?.[1];
  if (!fm) {
    fail("design-md", "DESIGN.md missing YAML frontmatter");
  } else {
    const mdTokens = new Map();
    for (const line of fm.split("\n")) {
      const m = line.match(/^\s{4}([a-z0-9-]+):\s*("(?:[^"\\]|\\.)*")\s*$/);
      if (m) {
        try {
          mdTokens.set(m[1], JSON.parse(m[2]).replace(/\s+/g, " ").trim());
        } catch {
          mdTokens.set(m[1], m[2].slice(1, -1).replace(/\s+/g, " ").trim());
        }
      }
    }
    const rootBlock = css.slice(tokenStart, tokenEnd).match(/:root\s*\{([\s\S]*?)\}/)?.[1] || "";
    const cssTokens = new Map();
    for (const m of rootBlock.matchAll(/--([a-z0-9-]+):\s*([^;]+);/g)) {
      cssTokens.set(m[1], m[2].replace(/\s+/g, " ").trim());
    }
    let mismatches = 0;
    for (const [k, v] of cssTokens) {
      if (!mdTokens.has(k)) {
        fail("design-md-parity", `missing in DESIGN.md: --${k}`);
        mismatches++;
      } else if (mdTokens.get(k) !== v) {
        fail("design-md-parity", `--${k} mismatch: DESIGN.md="${mdTokens.get(k)}" vs CSS="${v}"`);
        mismatches++;
      }
    }
    for (const k of mdTokens.keys()) {
      if (!cssTokens.has(k)) {
        fail("design-md-parity", `stale in DESIGN.md: --${k}`);
        mismatches++;
      }
    }
    if (mismatches === 0) pass("design-md-parity", `${cssTokens.size} tokens matched 1:1`);
  }
}

// 5. GLSL reserved-word check
{
  const RESERVED = new Set([
    "active", "asm", "cast", "class", "common", "enum", "extern", "external",
    "filter", "fixed", "flat", "fvec2", "fvec3", "fvec4", "goto", "half",
    "hvec2", "hvec3", "hvec4", "inline", "input", "interface", "long",
    "namespace", "noinline", "noperspective", "output", "packed", "partition",
    "patch", "public", "resource", "sample", "short", "sizeof", "static",
    "subroutine", "superp", "template", "this", "typedef", "union", "unsigned",
    "using", "volatile",
  ]);
  let shaderCount = 0;
  for (const rel of ["site/shader.js", "site/family-shader.js"]) {
    const src = read(rel);
    for (const m of src.matchAll(/`([\s\S]*?)`/g)) {
      if (!/\bvoid\s+main\s*\(/.test(m[1])) continue;
      shaderCount++;
      const clean = m[1].replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/[^\n]*/g, "");
      for (const tok of clean.matchAll(/\b([a-zA-Z_][a-zA-Z0-9_]*)\b/g)) {
        if (RESERVED.has(tok[1])) fail("glsl-reserved", `${rel} uses reserved word "${tok[1]}"`);
      }
    }
  }
  pass("glsl-reserved", `${shaderCount} shader block(s) clean`);
}

// 6. Privacy & public-hygiene check (hashed banned terms so terms never appear in source)
{
  const BANNED_TERM_HASHES = new Set([
    "095b029eb35a9758", "0c29ce55e79def04", "0facb269d0e1d402", "137e2a55f90ba98a",
    "13d8e677e4660d13", "2a951c108b19c284", "2d295bc880cee85b", "41418a61d982be10",
    "50cc321fc84a3266", "5609d8ee246803bf", "693b286515bd1dd0", "7287afc74731c5aa",
    "9918f0455cefecd7", "a87019a8f194cdb9", "b77e09445a1212b7", "c99ecf72ed1f1ac7",
    "ce60c1041aa07a78", "e1e487c249d6054d",
  ]);
  const findBannedTerms = (text) => {
    const h = (t) => crypto.createHash("sha256").update(t).digest("hex").slice(0, 16);
    const hits = new Set();
    const checkHash = (t) => {
      const d = h(t);
      if (BANNED_TERM_HASHES.has(d)) hits.add(d);
    };
    const raw = String(text).toLowerCase().match(/[a-z0-9]+(?:[.-][a-z0-9]+)*/g) || [];
    for (let i = 0; i < raw.length; i += 1) {
      checkHash(raw[i]);
      if (i + 1 < raw.length) checkHash(`${raw[i]} ${raw[i + 1]}`);
      const sub = raw[i].match(/[a-z0-9]+|[.-]/g) || [];
      for (let j = 0; j < sub.length; j += 2) {
        let acc = sub[j];
        checkHash(acc);
        for (let k = j + 2; k < sub.length && k <= j + 6; k += 2) {
          acc += sub[k - 1] + sub[k];
          checkHash(acc);
        }
      }
    }
    return [...hits];
  };
  const FORBIDDEN = [
    /\/(?:home|Users)\/[A-Za-z0-9_.-]+/,
    /\/google\/src\//,
    /\bhttps?:\/\/go\/[A-Za-z0-9_-]+/i,
  ];
  const scanFiles = [
    ...walkFiles(SITE).filter((f) => /\.(html|css|js|mjs|md|txt|xml|json|svg)$/i.test(f)),
    path.join(ROOT, "DESIGN.md"),
    path.join(ROOT, "CONTRIBUTING.md"),
    path.join(ROOT, "README.md"),
    path.join(ROOT, ".github/workflows/pages.yml"),
  ].filter((f) => fs.existsSync(f));

  let hits = 0;
  for (const abs of scanFiles) {
    const rel = path.relative(ROOT, abs);
    const text = fs.readFileSync(abs, "utf8");
    for (const re of FORBIDDEN) {
      const m = text.match(re);
      if (m) {
        fail("hygiene", `${rel} matches forbidden pattern ${re}: "${m[0]}"`);
        hits++;
      }
    }
    const banned = findBannedTerms(text);
    if (banned.length) {
      fail("hygiene", `${rel} matched banned term hash(es): ${banned.join(", ")}`);
      hits++;
    }
  }
  if (hits === 0) pass("hygiene", `${scanFiles.length} files clean`);
}

for (const n of notes) console.log(n);
if (failures.length) {
  for (const f of failures) console.error(`FAIL ${f}`);
  process.exit(1);
}
console.log(`CHECK PASS (${notes.length} checks)`);
