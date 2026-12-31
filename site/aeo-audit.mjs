#!/usr/bin/env node
// Zero-dependency SEO & AEO auditor for Open Resumable Chat Stream.
// Usage:
//   node site/aeo-audit.mjs
//   node site/aeo-audit.mjs --base-url https://phil8-li.github.io/open-resumable-chat-stream/

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const SITE = HERE;
const ENTITY = JSON.parse(fs.readFileSync(path.join(SITE, "entity.json"), "utf8"));
const BASE = ENTITY.url.replace(/\/+$/, "") + "/";

const args = process.argv.slice(2);
const baseUrlIdx = args.indexOf("--base-url");
const BASE_URL = baseUrlIdx >= 0 && args[baseUrlIdx + 1] ? args[baseUrlIdx + 1].replace(/\/+$/, "") + "/" : null;

const REQUIRED_BOTS = [
  "*",
  "Googlebot",
  "Google-Extended",
  "OAI-SearchBot",
  "GPTBot",
  "ChatGPT-User",
  "ClaudeBot",
  "Claude-SearchBot",
  "Claude-User",
  "PerplexityBot",
  "Perplexity-User",
  "Applebot",
  "Applebot-Extended",
  "bingbot",
];

const FABRICATED_KEYS = new Set(["aggregateRating", "review", "ratingValue", "reviewCount", "downloadCount"]);

const BANNED_TERM_HASHES = new Set([
  "095b029eb35a9758", "0c29ce55e79def04", "0facb269d0e1d402", "137e2a55f90ba98a",
  "13d8e677e4660d13", "2a951c108b19c284", "2d295bc880cee85b", "41418a61d982be10",
  "50cc321fc84a3266", "5609d8ee246803bf", "693b286515bd1dd0", "7287afc74731c5aa",
  "9918f0455cefecd7", "a87019a8f194cdb9", "b77e09445a1212b7", "c99ecf72ed1f1ac7",
  "ce60c1041aa07a78", "e1e487c249d6054d",
]);

function findBannedTerms(text) {
  const h = (t) => crypto.createHash("sha256").update(t).digest("hex").slice(0, 16);
  const hits = new Set();
  const checkHash = (t) => {
    const d = h(t);
    if (BANNED_TERM_HASHES.has(d)) hits.add(d);
  };
  const raw = String(text).toLowerCase().match(/[a-z0-9]+(?:[.-][a-z0-9]+)*/g) || [];
  for (let i = 0; i < raw.length; i++) {
    if (raw[i] === "users.noreply.github.com") continue;
    checkHash(raw[i]);
    if (i + 1 < raw.length) checkHash(`${raw[i]} ${raw[i + 1]}`);
  }
  return [...hits];
}

function findFabricated(node, out = []) {
  if (!node || typeof node !== "object") return out;
  if (Array.isArray(node)) {
    for (const v of node) findFabricated(v, out);
    return out;
  }
  for (const [k, v] of Object.entries(node)) {
    if (FABRICATED_KEYS.has(k)) out.push(k);
    findFabricated(v, out);
  }
  return out;
}

function extractJsonLd(html) {
  const blocks = [];
  for (const m of html.matchAll(/<script\b[^>]*type=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/gi)) {
    blocks.push(JSON.parse(m[1].trim()));
  }
  return blocks;
}

let passed = 0;
let failed = 0;
function check(label, ok, detail = "") {
  if (ok) {
    passed++;
    console.log(`PASS  ${label}${detail ? ` (${detail})` : ""}`);
  } else {
    failed++;
    console.error(`FAIL  ${label}${detail ? ` (${detail})` : ""}`);
  }
}

// 1. Required files present
const requiredFiles = [
  "index.html",
  "compare/index.html",
  "index.md",
  "compare/index.md",
  "setup.md",
  "llms.txt",
  "llms-full.txt",
  "robots.txt",
  "sitemap.xml",
];
for (const rel of requiredFiles) {
  const abs = path.join(SITE, rel);
  check(`file:${rel}`, fs.existsSync(abs) && fs.statSync(abs).size > 80);
}

// 2. Home HTML JSON-LD & first 60 words of <main>
const homeHtml = fs.readFileSync(path.join(SITE, "index.html"), "utf8");
check("home-meta-tags", homeHtml.includes('name="robots"') && homeHtml.includes('property="og:site_name"') && homeHtml.includes('name="twitter:image:alt"') && homeHtml.includes('rel="alternate" type="text/plain" href="./llms.txt"'), "robots + og:site_name + twitter:image:alt + llms.txt alternate");
const homeJsonLd = extractJsonLd(homeHtml);
check("home-jsonld-present", homeJsonLd.length === 1);
if (homeJsonLd[0]) {
  const graph = homeJsonLd[0]["@graph"] || [];
  const byType = (t) => graph.find((n) => n["@type"] === t);
  const types = new Set(graph.map((n) => n["@type"]));
  check("home-jsonld-types", types.has("Person") && types.has("WebSite") && types.has("SoftwareSourceCode") && types.has("SoftwareApplication") && types.has("WebPage"), [...types].join(","));
  const person = byType("Person");
  check("home-person-entity", person?.name === ENTITY.owner.name && person?.alternateName === ENTITY.owner.alternateName && person?.url === ENTITY.owner.url && JSON.stringify(person?.sameAs) === JSON.stringify(ENTITY.owner.sameAs), person?.url || "missing");
  check("home-software-version", byType("SoftwareSourceCode")?.version === ENTITY.softwareVersion && !("softwareVersion" in (byType("SoftwareSourceCode") || {})) && byType("SoftwareApplication")?.softwareVersion === ENTITY.softwareVersion, ENTITY.softwareVersion);
  check("home-webpage-date", byType("WebPage")?.dateModified === ENTITY.updatedDate, byType("WebPage")?.dateModified || "missing");
  check("home-no-faq", !types.has("FAQPage"), "FAQPage reserved for /compare/");
  check("home-no-fabricated", findFabricated(homeJsonLd[0]).length === 0);
}

const mainMatch = homeHtml.match(/<main\b[^>]*>([\s\S]*?)<\/main>/i);
const mainText = (mainMatch?.[1] || "")
  .replace(/<script[\s\S]*?<\/script>/gi, " ")
  .replace(/<style[\s\S]*?<\/style>/gi, " ")
  .replace(/<[^>]+>/g, " ")
  .replace(/\s+/g, " ")
  .trim();
const first60 = mainText.split(" ").slice(0, 65).join(" ");
check(
  "home-first-60-words",
  first60.includes("Open Resumable Chat Stream") &&
    first60.includes(ENTITY.owner.name) &&
    first60.includes(ENTITY.owner.alternateName) &&
    first60.includes(ENTITY.owner.handle) &&
    /\bMIT\b/.test(first60) &&
    /NDJSON/i.test(first60),
  "name, author, alternateName, phil8-li, MIT, category in first 60 words",
);

// 3. Compare HTML 1:1 visible FAQ parity with FAQPage JSON-LD
const cmpHtml = fs.readFileSync(path.join(SITE, "compare/index.html"), "utf8");
check("compare-meta-tags", cmpHtml.includes('name="robots"') && cmpHtml.includes('property="og:site_name"') && cmpHtml.includes('name="twitter:image:alt"') && cmpHtml.includes('rel="alternate" type="text/plain" href="../llms.txt"'), "robots + og:site_name + twitter:image:alt + llms.txt alternate");
const cmpJsonLd = extractJsonLd(cmpHtml);
const cmpGraph = cmpJsonLd[0]?.["@graph"] || [];
const cmpTypes = new Set(cmpGraph.map((n) => n["@type"]));
check("compare-jsonld-types", cmpTypes.has("Person") && cmpTypes.has("WebSite") && cmpTypes.has("SoftwareSourceCode") && cmpTypes.has("SoftwareApplication") && cmpTypes.has("WebPage") && cmpTypes.has("BreadcrumbList") && cmpTypes.has("FAQPage"), [...cmpTypes].join(","));
const faqNode = cmpGraph.find((n) => n["@type"] === "FAQPage");
check("compare-faq-jsonld", Boolean(faqNode && Array.isArray(faqNode.mainEntity) && faqNode.mainEntity.length >= 10 && faqNode.mainEntity.length === ENTITY.faqs.length));
if (faqNode) {
  const strippedCmp = cmpHtml.replace(/<script[\s\S]*?<\/script>/gi, " ").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ");
  const allVisible = faqNode.mainEntity.every((q) => strippedCmp.includes(q.name) && strippedCmp.includes(q.acceptedAnswer.text));
  check("compare-faq-1to1-visible", allVisible, `${faqNode.mainEntity.length} Q&As visible 1:1`);
}

// 4. robots.txt AI allowlist + sitemap
const robots = fs.readFileSync(path.join(SITE, "robots.txt"), "utf8");
const missingBots = REQUIRED_BOTS.filter((b) => !new RegExp(`User-agent:\\s*${b.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(?:\\r?\\n|$)`).test(robots));
check("robots-bots", missingBots.length === 0, missingBots.length ? `missing: ${missingBots.join(",")}` : `${REQUIRED_BOTS.length} bots allowed`);
check("robots-sitemap", robots.includes(`Sitemap: ${BASE}sitemap.xml`));

// 5. sitemap.xml canonicals
const sitemap = fs.readFileSync(path.join(SITE, "sitemap.xml"), "utf8");
check("sitemap-urls", sitemap.includes(`<loc>${BASE}</loc>`) && sitemap.includes(`<loc>${BASE}compare/</loc>`) && sitemap.includes(`<loc>${BASE}setup.md</loc>`) && sitemap.includes(`<loc>${BASE}llms.txt</loc>`) && sitemap.includes(`<loc>${BASE}llms-full.txt</loc>`));
const llmsTxt = fs.readFileSync(path.join(SITE, "llms.txt"), "utf8");
const llmsFull = fs.readFileSync(path.join(SITE, "llms-full.txt"), "utf8");
check("llms-txt-links-full", llmsTxt.includes(`${BASE}llms-full.txt`) && llmsTxt.includes(ENTITY.installCommand) && llmsTxt.includes(ENTITY.softwareVersion));
check("llms-full-combined", llmsFull.includes(`# ${ENTITY.name}`) && llmsFull.includes("# Agent Setup Runbook") && llmsFull.includes(`# Compare ${ENTITY.name}`));

// 6. README alignment with landing page & setup.md
const readme = fs.readFileSync(path.join(ROOT, "README.md"), "utf8");
check("readme-title-line1", readme.trimStart().startsWith(`# ${ENTITY.name}`));
check("readme-site-links", readme.includes(BASE) && readme.includes(`${BASE}setup.md`) && readme.includes(`${BASE}llms.txt`) && readme.includes(ENTITY.softwareVersion));

// 7. Hygiene across AEO files
const allAeoText = [...requiredFiles.map((r) => fs.readFileSync(path.join(SITE, r), "utf8")), readme].join("\n");
const localPath = /(?<![\w./-])(?:file:\/\/)?\/(?:[\w.-]+\/src\/|(?:[\w.-]+\/)*(?:home|Users)\/[\w.-]+)/;
check("aeo-hygiene-paths", !localPath.test(allAeoText));
check("aeo-hygiene-banned", findBannedTerms(allAeoText).length === 0);

// 8. Optional live URL audit (--base-url)
async function auditLive() {
  if (!BASE_URL) return;
  const routes = [
    "",
    "compare/",
    "index.md",
    "compare/index.md",
    "setup.md",
    "llms.txt",
    "llms-full.txt",
    "favicon.ico",
    "robots.txt",
    "sitemap.xml",
    "og.jpg",
    "dist/index.js",
  ];
  for (const r of routes) {
    const url = BASE_URL + r;
    try {
      const res = await fetch(url, { redirect: "follow" });
      const ok = res.status === 200;
      const ctype = res.headers.get("content-type") || "";
      check(`live:${r || "/"}`, ok, `${res.status} ${ctype.split(";")[0]}`);
    } catch (err) {
      check(`live:${r || "/"}`, false, String(err));
    }
  }
}

await auditLive();

console.log(`AEO-AUDIT: ${passed} passed, ${failed} failed`);
if (failed > 0) process.exit(1);
