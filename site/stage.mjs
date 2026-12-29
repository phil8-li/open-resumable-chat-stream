#!/usr/bin/env node
// Stages the clean allowlisted GitHub Pages bundle (site assets + dist/*.js + .nojekyll).
// Keeps package.json#files untouched while making ./dist/index.js importable under /<repo>/.
//
// Usage:
//   node site/stage.mjs --out .site
//   node site/stage.mjs --out /tmp/stage-open-resumable-chat-stream

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const SITE = path.join(ROOT, "site");
const DIST = path.join(ROOT, "dist");

const outIdx = process.argv.indexOf("--out");
const OUT = path.resolve(outIdx >= 0 && process.argv[outIdx + 1] ? process.argv[outIdx + 1] : path.join(ROOT, ".site"));

const ALLOWLIST_FILES = [
  "index.html",
  "styles.css",
  "app.js",
  "family-motion.js",
  "track.js",
  "favicon.ico",
  "favicon.svg",
  "index.md",
  "setup.md",
  "llms.txt",
  "llms-full.txt",
  "robots.txt",
  "sitemap.xml",
  "og.jpg",
  "compare/index.html",
  "compare/index.md",
  "fonts/InstrumentSans-wdth-wght-latin.woff2",
  "fonts/FragmentMono-latin.woff2",
  "fonts/OFL-InstrumentSans.txt",
  "fonts/OFL-FragmentMono.txt",
];

fs.rmSync(OUT, { recursive: true, force: true });
fs.mkdirSync(OUT, { recursive: true });

let copied = 0;
for (const rel of ALLOWLIST_FILES) {
  const src = path.join(SITE, rel);
  if (!fs.existsSync(src)) {
    if (rel === "og.jpg") continue; // Optional before initial Playwright capture
    throw new Error(`Missing required site asset: site/${rel}`);
  }
  const dest = path.join(OUT, rel);
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  fs.copyFileSync(src, dest);
  copied++;
}

// Copy compiled ESM runtime modules from dist/*.js so ./dist/index.js resolves under /<repo>/
const distDest = path.join(OUT, "dist");
fs.mkdirSync(distDest, { recursive: true });
for (const entry of fs.readdirSync(DIST)) {
  if (!entry.endsWith(".js")) continue;
  fs.copyFileSync(path.join(DIST, entry), path.join(distDest, entry));
  copied++;
}

// Copy the standalone browser demo into examples/ so ../dist/index.js resolves under /<repo>/examples/
const examplesDest = path.join(OUT, "examples");
fs.mkdirSync(examplesDest, { recursive: true });
for (const entry of ["browser-readable-stream.html", "browser-readable-stream.mjs"]) {
  const src = path.join(ROOT, "examples", entry);
  if (!fs.existsSync(src)) throw new Error(`Missing required example asset: examples/${entry}`);
  fs.copyFileSync(src, path.join(examplesDest, entry));
  copied++;
}

fs.writeFileSync(path.join(OUT, ".nojekyll"), "");
console.log(`STAGED ${copied} files + .nojekyll -> ${OUT}`);
