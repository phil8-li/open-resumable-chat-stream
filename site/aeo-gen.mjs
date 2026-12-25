#!/usr/bin/env node
// Single-source SEO & AEO surface generator for Open Resumable Chat Stream.
// Usage:
//   node site/aeo-gen.mjs
//   node site/aeo-gen.mjs --check

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const SITE = HERE;
const ENTITY = JSON.parse(fs.readFileSync(path.join(SITE, "entity.json"), "utf8"));
const CHECK_ONLY = process.argv.includes("--check");

const BASE = ENTITY.url.replace(/\/+$/, "") + "/";
const BLOB = `${ENTITY.codeRepository}/blob/main`;

function escapeHtml(s) {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function buildEntityNodes() {
  return [
    {
      "@type": "Person",
      "@id": `${BASE}#author`,
      name: ENTITY.owner.name,
      alternateName: ENTITY.owner.alternateName,
      url: ENTITY.owner.url,
      sameAs: ENTITY.owner.sameAs,
    },
    {
      "@type": "WebSite",
      "@id": `${BASE}#website`,
      url: BASE,
      name: ENTITY.siteName,
      description: ENTITY.description,
      publisher: { "@id": `${BASE}#author` },
      inLanguage: "en",
    },
    {
      "@type": "SoftwareSourceCode",
      "@id": `${BASE}#software`,
      name: ENTITY.name,
      alternateName: ENTITY.packageName,
      description: ENTITY.disambiguatingDescription,
      url: BASE,
      codeRepository: ENTITY.codeRepository,
      license: ENTITY.license,
      version: ENTITY.softwareVersion,
      programmingLanguage: ENTITY.programmingLanguage,
      runtimePlatform: ENTITY.runtimePlatform,
      author: { "@id": `${BASE}#author` },
      creator: { "@id": `${BASE}#author` },
      image: ENTITY.ogImage,
    },
    {
      "@type": "SoftwareApplication",
      "@id": `${BASE}#app`,
      name: ENTITY.name,
      applicationCategory: ENTITY.applicationCategory,
      applicationSubCategory: ENTITY.applicationSubCategory,
      operatingSystem: ENTITY.operatingSystem,
      softwareRequirements: ENTITY.softwareRequirements,
      softwareVersion: ENTITY.softwareVersion,
      url: BASE,
      license: ENTITY.license,
      isAccessibleForFree: true,
      featureList: ENTITY.featureList,
      author: { "@id": `${BASE}#author` },
      image: ENTITY.ogImage,
      offers: {
        "@type": "Offer",
        price: "0",
        priceCurrency: "USD",
      },
    },
  ];
}

function buildHomeJsonLd() {
  const graph = {
    "@context": "https://schema.org",
    "@graph": [
      ...buildEntityNodes(),
      {
        "@type": "WebPage",
        "@id": `${BASE}#webpage`,
        url: BASE,
        name: ENTITY.title,
        description: ENTITY.description,
        isPartOf: { "@id": `${BASE}#website` },
        about: [{ "@id": `${BASE}#software` }, { "@id": `${BASE}#app` }],
        mainEntity: { "@id": `${BASE}#software` },
        author: { "@id": `${BASE}#author` },
        dateModified: ENTITY.updatedDate,
        inLanguage: "en",
      },
    ],
  };
  return JSON.stringify(graph, null, 2);
}

function buildCompareJsonLd() {
  const graph = {
    "@context": "https://schema.org",
    "@graph": [
      ...buildEntityNodes(),
      {
        "@type": "WebPage",
        "@id": `${ENTITY.compareUrl}#webpage`,
        url: ENTITY.compareUrl,
        name: `Compare ${ENTITY.name} — NDJSON vs SSE, WebSockets, and AI SDKs`,
        description: `Honest comparison of ${ENTITY.name} against browser EventSource (SSE), custom WebSockets, and full AI SDK stacks, plus technical FAQ.`,
        isPartOf: { "@id": `${BASE}#website` },
        about: [{ "@id": `${BASE}#software` }, { "@id": `${BASE}#app` }],
        author: { "@id": `${BASE}#author` },
        breadcrumb: { "@id": `${ENTITY.compareUrl}#breadcrumb` },
        dateModified: ENTITY.updatedDate,
        inLanguage: "en",
      },
      {
        "@type": "BreadcrumbList",
        "@id": `${ENTITY.compareUrl}#breadcrumb`,
        itemListElement: [
          { "@type": "ListItem", position: 1, name: ENTITY.name, item: BASE },
          { "@type": "ListItem", position: 2, name: "Compare", item: ENTITY.compareUrl },
        ],
      },
      {
        "@type": "FAQPage",
        "@id": `${ENTITY.compareUrl}#faq`,
        mainEntity: ENTITY.faqs.map((item) => ({
          "@type": "Question",
          name: item.q,
          acceptedAnswer: {
            "@type": "Answer",
            text: item.a,
          },
        })),
      },
    ],
  };
  return JSON.stringify(graph, null, 2);
}

function buildCompareHtml() {
  const rows = ENTITY.comparison.map((row) => `            <tr>
              <th scope="row">${escapeHtml(row.capability)}</th>
              <td><strong>${escapeHtml(row.orcs)}</strong></td>
              <td>${escapeHtml(row.sse)}</td>
              <td>${escapeHtml(row.ws)}</td>
              <td>${escapeHtml(row.aiSdk)}</td>
            </tr>`).join("\n");

  const faqItems = ENTITY.faqs.map((item) => `          <article class="arch-card">
            <h3>${escapeHtml(item.q)}</h3>
            <p>${escapeHtml(item.a)}</p>
          </article>`).join("\n");

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Compare ${escapeHtml(ENTITY.name)} — NDJSON vs SSE &amp; WebSockets</title>
  <meta name="description" content="Compare ${escapeHtml(ENTITY.name)} against browser EventSource (SSE), custom WebSockets, and full AI SDK stacks across UTF-8 framing, acks, replay, and muxing.">
  <meta name="robots" content="index,follow,max-image-preview:large">
  <meta name="color-scheme" content="dark light">
  <meta name="theme-color" content="#090d12">
  <link rel="canonical" href="${escapeHtml(ENTITY.compareUrl)}">
  <link rel="icon" href="../favicon.ico" sizes="any">
  <link rel="icon" href="../favicon.svg" type="image/svg+xml">
  <link rel="alternate" type="text/markdown" href="./index.md" title="Markdown mirror">
  <link rel="alternate" type="text/plain" href="../llms.txt" title="Agent index">
  <link rel="preload" href="../fonts/InstrumentSans-latin.woff2" as="font" type="font/woff2" crossorigin>
  <link rel="preload" href="../fonts/InterVariable-latin.woff2" as="font" type="font/woff2" crossorigin>
  <meta property="og:type" content="website">
  <meta property="og:site_name" content="${escapeHtml(ENTITY.siteName)}">
  <meta property="og:title" content="Compare ${escapeHtml(ENTITY.name)} — NDJSON vs SSE &amp; WebSockets">
  <meta property="og:description" content="Compare ${escapeHtml(ENTITY.name)} against EventSource, custom WebSockets, and AI SDK stacks across split UTF-8, crash-safe acks, replay rings, and multiplexing.">
  <meta property="og:url" content="${escapeHtml(ENTITY.compareUrl)}">
  <meta property="og:image" content="${escapeHtml(ENTITY.ogImage)}">
  <meta property="og:image:width" content="1200">
  <meta property="og:image:height" content="630">
  <meta property="og:image:alt" content="${escapeHtml(ENTITY.ogImageAlt)}">
  <meta name="twitter:card" content="summary_large_image">
  <meta name="twitter:title" content="Compare ${escapeHtml(ENTITY.name)} — NDJSON vs SSE &amp; WebSockets">
  <meta name="twitter:description" content="Compare ${escapeHtml(ENTITY.name)} against EventSource, custom WebSockets, and AI SDK stacks across split UTF-8, crash-safe acks, replay rings, and multiplexing.">
  <meta name="twitter:image" content="${escapeHtml(ENTITY.ogImage)}">
  <meta name="twitter:image:alt" content="${escapeHtml(ENTITY.ogImageAlt)}">
  <script>
    try {
      const saved = localStorage.getItem("orcs-theme");
      if (saved === "light") {
        document.documentElement.dataset.theme = "light";
        const tc = document.querySelector('meta[name="theme-color"]');
        if (tc) tc.setAttribute("content", "#f8fafc");
      }
    } catch {}
  </script>
  <link rel="stylesheet" href="../styles.css">
  <style>
    .cmp-top { padding: 36px 0 24px; border-bottom: 1px solid var(--line); }
    .cmp-crumb { display: inline-flex; align-items: center; gap: 8px; color: var(--accent-text); text-decoration: none; font-size: 0.875rem; font-weight: 500; margin-bottom: 18px; }
    .cmp-table-wrap { overflow-x: auto; border: 1px solid var(--line); border-radius: var(--radius-frame); background: var(--surface); }
    .cmp-table { width: 100%; border-collapse: collapse; min-width: 720px; font-size: 0.875rem; }
    .cmp-table th, .cmp-table td { padding: 14px 16px; border-bottom: 1px solid var(--line); text-align: left; vertical-align: top; }
    .cmp-table thead th { background: var(--surface-2); color: var(--text); font-family: var(--display); font-weight: 600; }
    .cmp-table tbody th { color: var(--text); font-weight: 600; }
    .cmp-table tbody td { color: var(--text-2); }
    .cmp-table tbody td strong { color: var(--accent-text); font-weight: 600; }
    .cmp-table tbody tr:last-child th, .cmp-table tbody tr:last-child td { border-bottom: 0; }
    .cmp-foot { padding: 36px 0 56px; border-top: 1px solid var(--line); display: flex; flex-wrap: wrap; gap: 12px 24px; justify-content: space-between; align-items: center; font-size: 0.875rem; color: var(--text-2); }
    .cmp-foot a { color: var(--accent-text); text-decoration: none; }
    .cmp-foot span a { text-decoration: underline; text-underline-offset: 2px; }
  </style>
  <script type="application/ld+json">
${buildCompareJsonLd()}
  </script>
</head>
<body>
  <a class="skip-link" href="#main">Skip to content</a>
  <main id="main" tabindex="-1">
    <section class="cmp-top">
      <div class="wrap">
        <a class="cmp-crumb" href="../">← Back to ${escapeHtml(ENTITY.name)}</a>
        <h1>Compare ${escapeHtml(ENTITY.name)}</h1>
        <p class="hero-sub">How the MIT-licensed, dependency-free NDJSON stream reader compares with browser EventSource (SSE), custom WebSocket framing, and full AI SDK streaming stacks.</p>
      </div>
    </section>

    <section class="section" aria-labelledby="matrix-heading">
      <div class="wrap">
        <div class="section-head">
          <h2 id="matrix-heading">Protocol and runtime comparison</h2>
        </div>
        <div class="cmp-table-wrap">
          <table class="cmp-table">
            <thead>
              <tr>
                <th scope="col">Capability</th>
                <th scope="col">${escapeHtml(ENTITY.name)}</th>
                <th scope="col">Browser EventSource (SSE)</th>
                <th scope="col">Custom WebSockets</th>
                <th scope="col">Full AI SDK stack</th>
              </tr>
            </thead>
            <tbody>
${rows}
            </tbody>
          </table>
        </div>
      </div>
    </section>

    <section class="section" aria-labelledby="fit-heading">
      <div class="wrap">
        <div class="section-head">
          <h2 id="fit-heading">When it fits and when another tool fits</h2>
        </div>
        <div class="arch-grid">
          <article class="arch-card">
            <h3>Use ${escapeHtml(ENTITY.name)} when</h3>
            <p>You stream answers, tool events or the progress of long tasks, connections break or servers restart, several tasks share one connection, and you want to keep authorization, storage and transport in your own code.</p>
          </article>
          <article class="arch-card">
            <h3>Use another tool when</h3>
            <p>You only need notifications from a server to a browser (use EventSource), send binary data in both directions (use WebSockets or WebTransport), or let several services read one durable log (use a message broker).</p>
          </article>
        </div>
      </div>
    </section>

    <section class="section" aria-labelledby="faq-heading">
      <div class="wrap">
        <div class="section-head">
          <h2 id="faq-heading">Frequently asked technical questions</h2>
        </div>
        <div class="arch-grid">
${faqItems}
        </div>
      </div>
    </section>
  </main>

  <footer class="wrap cmp-foot">
    <span>${escapeHtml(ENTITY.name)} v${escapeHtml(ENTITY.softwareVersion)} · MIT License · <a href="${escapeHtml(ENTITY.owner.url)}">${escapeHtml(ENTITY.owner.name)} (${escapeHtml(ENTITY.owner.alternateName)})</a></span>
    <div style="display:flex;gap:16px;flex-wrap:wrap;">
      <a href="../">Home</a>
      <a href="../setup.md">setup.md</a>
      <a href="../llms.txt">llms.txt</a>
      <a href="./index.md">compare/index.md</a>
      <a href="${escapeHtml(ENTITY.codeRepository)}" target="_blank" rel="noopener">GitHub</a>
    </div>
  </footer>
  <script type="module">const t=()=>import("../track.js").then(m=>m.initTracking?.()).catch(()=>{});document.readyState==="complete"?t():addEventListener("load",t,{once:true});</script>
</body>
</html>
`;
}

function buildCompareMd() {
  const tableHeader = "| Capability | Open Resumable Chat Stream | Browser EventSource (SSE) | Custom WebSockets | Full AI SDK stack |\n| --- | --- | --- | --- | --- |";
  const tableRows = ENTITY.comparison
    .map((r) => `| ${r.capability} | ${r.orcs} | ${r.sse} | ${r.ws} | ${r.aiSdk} |`)
    .join("\n");
  const faqMd = ENTITY.faqs.map((f) => `### ${f.q}\n\n${f.a}`).join("\n\n");

  return `# Compare ${ENTITY.name}

Canonical URL: ${ENTITY.compareUrl}
Repository: ${ENTITY.codeRepository}
License: ${ENTITY.licenseName} · Author: ${ENTITY.owner.name} (${ENTITY.owner.alternateName})

## Protocol and runtime comparison

${tableHeader}
${tableRows}

## When it fits

- You stream answers, tool events or the progress of long tasks, and connections break or servers restart.
- Several tasks share one connection, and none may hold back another.
- You want to keep authorization, storage and transport in your own code.

## When another tool fits

- You only need notifications from a server to a browser: use \`EventSource\`.
- You send binary data in both directions: use WebSockets or WebTransport.
- Several services read one durable log: use a message broker.

## Frequently asked technical questions

${faqMd}
`;
}

function buildIndexMd() {
  const entries = ENTITY.entryPoints.map((e) => `- \`${e.path}\` — ${e.role} (${e.exports})`).join("\n");
  const features = ENTITY.featureList.map((f) => `- ${f}`).join("\n");
  return `# ${ENTITY.name}

${ENTITY.disambiguatingDescription}

- Canonical site: ${BASE}
- Repository: ${ENTITY.codeRepository}
- Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, active 0.x release)
- License: ${ENTITY.licenseName}
- Author: [${ENTITY.owner.name} (${ENTITY.owner.alternateName})](${ENTITY.owner.url}) (\`${ENTITY.owner.handle}\`)
- Agent setup runbook: ${BASE}setup.md
- Comparison & FAQ: ${ENTITY.compareUrl}

## Facts

- **Runtime dependencies**: ${ENTITY.counts.runtimeDependencies}. The packed archive has ${ENTITY.counts.packedFiles} files and ${ENTITY.counts.packedSizeKb} kB.
- **Tests**: ${ENTITY.counts.tests}, on Node.js 22, 24 and 26
- **Entry points**: ${ENTITY.counts.entryPoints}, with ${ENTITY.counts.runtimeExports} runtime names
- **Measured** (${ENTITY.benchmarks.environment}):
  - Isolation: ${ENTITY.benchmarks.isolation}
  - Multiplexer: ${ENTITY.benchmarks.multiplexerCpu}
  - Reader: ${ENTITY.benchmarks.readerCpu}
  - Server: ${ENTITY.benchmarks.replayStorm}
  - Soak: ${ENTITY.benchmarks.soak}
- Goals that were missed, and what became slower or larger: ${BLOB}/docs/PERFORMANCE.md

## Capabilities

${features}

## Entry points

${entries}

## Quickstart

\`\`\`sh
${ENTITY.installCommand}
\`\`\`

The [README](${BLOB}/README.md) has a program that you can run at once.

## Errors

\`classifyStreamError(error).kind\` names the group:

- \`recoverable\`: a broken or silent connection. The readers connect again.
- \`resync_required\`: the server no longer has the history. Load a snapshot and continue from its cursor.
- \`protocol\`: wrong data or a wrong call, with a stable \`code\`. Never skip the event.
- \`aborted\`: you stopped it.

Every code with what to do: ${BLOB}/docs/LIMITS.md
`;
}

function buildSetupMd() {
  return `# Agent Setup Runbook — ${ENTITY.name}

Canonical URL: ${BASE}setup.md
Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, ${ENTITY.licenseName})
Repository: ${ENTITY.codeRepository}

## You need

- Node.js 22 or newer, and npm
- For a client in the browser: ES modules

## Step 1: Install

The package is not on the npm registry. Install one commit:

\`\`\`sh
${ENTITY.installCommand}
\`\`\`

## Step 2: Check the installation

Run the quick start of the [README](${BLOB}/README.md). It prints eight words over two connections and ends with "completed after 2 connections".

## Step 3: Client

One stream, with a state that survives a crash:

\`\`\`js
import { consumeDurable, fetchFrames, longRunning } from "@phil8-li/open-resumable-chat-stream"

export function follow(task, store, signal) {
  return consumeDurable({
    ...longRunning(),
    stream: task,
    connect: fetchFrames({
      request: ({ stream, afterSequence, epoch }) => ({
        url: \`/stream?\${new URLSearchParams({ stream, after: afterSequence, ...(epoch && { epoch }) })}\`,
      }),
    }),
    parse: value => value, // validate your events here
    store, // load(stream) and save(stream, checkpoint): one atomic write
    initial: () => [],
    apply: (events, { data }) => [...events, data],
    signal,
  })
}
\`\`\`

Add \`snapshot\` when the server can lose history. Many streams over one connection: ${BLOB}/docs/MULTIPLEXING.md

## Step 4: Server

\`\`\`js
import { pipeline } from "node:stream/promises"
import { createFairSender, createReplayBuffer, parseStreamRequest } from "@phil8-li/open-resumable-chat-stream"

export const logs = new Map()

export function startTask(stream) {
  const log = createReplayBuffer({ stream, epoch: crypto.randomUUID(), maxFrameBytes: 16_384 })
  logs.set(stream, log)
  return log // log.append(event) for each event, log.end(event) for the last one
}

// GET /stream?stream=<name>&after=<sequence>&epoch=<epoch>
export async function serve(req, res) {
  const query = new URL(req.url, "http://localhost").searchParams
  const sender = createFairSender({ resolve: stream => logs.get(stream), closeWhenDone: true }) // authorize here
  try {
    sender.request(parseStreamRequest({
      type: "open", stream: query.get("stream"), afterSequence: Number(query.get("after")), epoch: query.get("epoch") ?? undefined,
    }))
  } catch {
    return res.writeHead(400).end()
  }
  res.writeHead(200, { "content-type": "application/x-ndjson" }).flushHeaders()
  res.on("close", () => sender.close())
  await pipeline(sender, res).catch(() => {}) // a client that leaves does not stop the task
}
\`\`\`

## Rules

1. Every run has a new \`epoch\`, and the last event goes through \`log.end()\`. Without them a restart is invisible, and a short stream cannot be told from a finished one.
2. Store the state and the cursor in one write.
3. Effects outside that state can happen twice. Use \`(stream, epoch, sequence)\` as the idempotency key.
4. On an error, read \`classifyStreamError(error).kind\`. Codes and actions: ${BLOB}/docs/LIMITS.md
5. If something does not work: ${BLOB}/docs/TROUBLESHOOTING.md

## Work on the package itself

\`\`\`sh
git clone ${ENTITY.codeRepository}.git
cd open-resumable-chat-stream
npm ci
npm run typecheck
npm test
npm run test:integration
\`\`\`

Expected: 0 type errors, ${ENTITY.counts.tests} tests pass, and the packed archive works in an empty project. Then read ${BLOB}/AGENTS.md
`;
}

function buildLlmsTxt() {
  return `# ${ENTITY.name}

> ${ENTITY.githubDescription}

- Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, active 0.x release, ${ENTITY.licenseName})
- Author: [${ENTITY.owner.name} (${ENTITY.owner.alternateName})](${ENTITY.owner.url}) (\`${ENTITY.owner.handle}\`)
- Website: ${BASE}
- Repository: ${ENTITY.codeRepository}

## Install

Pinned GitHub tarball (not on the npm registry):

\`\`\`sh
${ENTITY.installCommand}
\`\`\`

## Core documentation

- [Setup for agents](${BASE}setup.md): install, a client, a server, and five rules
- [Overview](${BASE}index.md): facts, measurements, entry points, errors
- [Comparison and questions](${BASE}compare/index.md): EventSource, WebSockets and SDKs
- [Complete single-file documentation](${BASE}llms-full.txt): overview, agent setup, comparison and FAQ in one file

## Facts

- Runtime dependencies: ${ENTITY.counts.runtimeDependencies}
- Tests: ${ENTITY.counts.tests} (\`npm test\`)
- Entry points: ${ENTITY.counts.entryPoints} (${ENTITY.entryPoints.map((e) => `\`${e.path.slice(ENTITY.packageName.length) || "."}\``).join(", ")}), ${ENTITY.counts.runtimeExports} runtime names
- Archive: ${ENTITY.counts.packedSizeKb} kB, ${ENTITY.counts.packedFiles} files
- Isolation: ${ENTITY.benchmarks.isolation}

## Repository

- [README with a quick start](${BLOB}/README.md)
- [API](${BLOB}/docs/API.md)
- [Recovery](${BLOB}/docs/RECOVERY.md), [many streams](${BLOB}/docs/MULTIPLEXING.md), [server](${BLOB}/docs/SERVER.md), [transports](${BLOB}/docs/TRANSPORTS.md), [events](${BLOB}/docs/EVENTS.md)
- [Limits and errors](${BLOB}/docs/LIMITS.md), [troubleshooting](${BLOB}/docs/TROUBLESHOOTING.md)
- [Migration](${BLOB}/docs/MIGRATION.md), [compatibility](${BLOB}/docs/COMPATIBILITY.md), [performance](${BLOB}/docs/PERFORMANCE.md)
- [Architecture](${BLOB}/docs/ARCHITECTURE.md), [guide for agents that change the code](${BLOB}/AGENTS.md)
`;
}

function buildRobotsTxt() {
  const bots = [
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
  const blocks = bots.map((b) => `User-agent: ${b}\nAllow: /`).join("\n\n");
  return `${blocks}\n\nSitemap: ${BASE}sitemap.xml\n`;
}

function buildLlmsFullTxt() {
  return `# ${ENTITY.name} — Complete Documentation

> Canonical single-file documentation combining Overview (\`index.md\`), Agent Setup Runbook (\`setup.md\`), and Comparison & FAQ (\`compare/index.md\`).

- Site: ${BASE}
- Repository: ${ENTITY.codeRepository}
- Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, ${ENTITY.licenseName})
- Author: ${ENTITY.owner.name} (${ENTITY.owner.alternateName}) — ${ENTITY.owner.url}
- Index: ${BASE}llms.txt

---

${buildIndexMd().trim()}

---

${buildSetupMd().trim()}

---

${buildCompareMd().trim()}
`;
}

function buildSitemapXml() {
  const urls = [
    { loc: BASE, priority: "1.0" },
    { loc: `${BASE}compare/`, priority: "0.8" },
    { loc: `${BASE}setup.md`, priority: "0.8" },
    { loc: `${BASE}index.md`, priority: "0.7" },
    { loc: `${BASE}compare/index.md`, priority: "0.6" },
    { loc: `${BASE}llms.txt`, priority: "0.7" },
    { loc: `${BASE}llms-full.txt`, priority: "0.7" },
  ];
  const items = urls
    .map((u) => `  <url>\n    <loc>${u.loc}</loc>\n    <lastmod>${ENTITY.updatedDate}</lastmod>\n    <priority>${u.priority}</priority>\n  </url>`)
    .join("\n");
  return `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${items}\n</urlset>\n`;
}

function injectHomeJsonLd(html) {
  const start = "<!-- AEO:JSONLD:START -->";
  const end = "<!-- AEO:JSONLD:END -->";
  const sIdx = html.indexOf(start);
  const eIdx = html.indexOf(end);
  if (sIdx < 0 || eIdx < 0 || eIdx <= sIdx) {
    throw new Error("site/index.html missing AEO:JSONLD markers");
  }
  const block = `${start}\n  <script type="application/ld+json">\n${buildHomeJsonLd()}\n  </script>\n  ${end}`;
  return html.slice(0, sIdx) + block + html.slice(eIdx + end.length);
}

/** The page keeps its text. Elements with `data-fact` get their number, and the install address follows entity.json. */
function injectFacts(html) {
  const { tests, packedSizeKb, packedFiles, entryPoints, runtimeExports } = ENTITY.counts;
  const facts = { tests, packedSizeKb, packedFiles, entryPoints, runtimeExports };
  const seen = new Set();
  const next = html.replace(/(data-fact="([a-zA-Z]+)">)[^<]*/g, (_, open, key) => {
    if (!(key in facts)) throw new Error(`site/index.html asks for an unknown fact: ${key}`);
    seen.add(key);
    return open + facts[key];
  });
  if (seen.size !== Object.keys(facts).length) throw new Error("site/index.html does not show every fact");
  const commit = ENTITY.installCommand.match(/[0-9a-f]{40}$/)?.[0];
  if (!commit) throw new Error("installCommand must end with a full commit id");
  return next.replace(/(tar\.gz\/)[0-9a-f]{40}/g, `$1${commit}`);
}

const homePath = path.join(SITE, "index.html");
const currentHome = fs.readFileSync(homePath, "utf8");
const nextHome = injectFacts(injectHomeJsonLd(currentHome));

const outputs = new Map([
  [homePath, nextHome],
  [path.join(SITE, "compare/index.html"), buildCompareHtml()],
  [path.join(SITE, "compare/index.md"), buildCompareMd()],
  [path.join(SITE, "index.md"), buildIndexMd()],
  [path.join(SITE, "setup.md"), buildSetupMd()],
  [path.join(SITE, "llms.txt"), buildLlmsTxt()],
  [path.join(SITE, "llms-full.txt"), buildLlmsFullTxt()],
  [path.join(SITE, "robots.txt"), buildRobotsTxt()],
  [path.join(SITE, "sitemap.xml"), buildSitemapXml()],
]);

let drift = 0;
for (const [abs, content] of outputs) {
  const exists = fs.existsSync(abs);
  const prev = exists ? fs.readFileSync(abs, "utf8") : null;
  if (CHECK_ONLY) {
    if (prev !== content) {
      console.error(`DRIFT ${path.relative(SITE, abs)}`);
      drift++;
    }
  } else {
    fs.mkdirSync(path.dirname(abs), { recursive: true });
    fs.writeFileSync(abs, content, "utf8");
    console.log(`WROTE site/${path.relative(SITE, abs)}`);
  }
}

if (CHECK_ONLY) {
  if (drift > 0) {
    console.error(`AEO-GEN CHECK FAILED (${drift} file(s) out of sync; run node site/aeo-gen.mjs)`);
    process.exit(1);
  }
  console.log(`AEO-GEN CHECK PASS (${outputs.size} files synced)`);
}
