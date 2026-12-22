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

function escapeHtml(s) {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function buildHomeJsonLd() {
  const graph = {
    "@context": "https://schema.org",
    "@graph": [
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
        featureList: ENTITY.featureList,
        author: { "@id": `${BASE}#author` },
        offers: {
          "@type": "Offer",
          price: "0",
          priceCurrency: "USD",
        },
      },
      {
        "@type": "WebPage",
        "@id": `${BASE}#webpage`,
        url: BASE,
        name: ENTITY.title,
        description: ENTITY.description,
        isPartOf: { "@id": `${BASE}#website` },
        about: { "@id": `${BASE}#software` },
        mainEntity: { "@id": `${BASE}#software` },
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
      {
        "@type": "WebPage",
        "@id": `${ENTITY.compareUrl}#webpage`,
        url: ENTITY.compareUrl,
        name: `Compare ${ENTITY.name} — NDJSON vs SSE, WebSockets, and AI SDKs`,
        description: `Honest comparison of ${ENTITY.name} against browser EventSource (SSE), custom WebSockets, and full AI SDK stacks, plus technical FAQ.`,
        isPartOf: { "@id": `${BASE}#website` },
        about: { "@id": `${BASE}#software` },
        dateModified: ENTITY.updatedDate,
        inLanguage: "en",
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
  <meta name="color-scheme" content="dark light">
  <meta name="theme-color" content="#090d12">
  <link rel="canonical" href="${escapeHtml(ENTITY.compareUrl)}">
  <link rel="icon" href="../favicon.svg" type="image/svg+xml">
  <link rel="alternate" type="text/markdown" href="./index.md" title="Markdown mirror">
  <link rel="preload" href="../fonts/InstrumentSans-latin.woff2" as="font" type="font/woff2" crossorigin>
  <link rel="preload" href="../fonts/InterVariable-latin.woff2" as="font" type="font/woff2" crossorigin>
  <meta property="og:type" content="website">
  <meta property="og:title" content="Compare ${escapeHtml(ENTITY.name)} — NDJSON vs SSE &amp; WebSockets">
  <meta property="og:description" content="Compare ${escapeHtml(ENTITY.name)} against EventSource, custom WebSockets, and AI SDK stacks across split UTF-8, crash-safe acks, replay rings, and multiplexing.">
  <meta property="og:url" content="${escapeHtml(ENTITY.compareUrl)}">
  <meta property="og:image" content="${escapeHtml(ENTITY.ogImage)}">
  <meta name="twitter:card" content="summary_large_image">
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
            <p>You stream LLM tokens, tool events, or chat messages over HTTP fetch or custom byte transports, want zero runtime dependencies, need strict split UTF-8 safety, explicit crash-before-ack cursor commits, O(1) bounded replay windows, or N-stream demultiplexing without surrendering auth or storage ownership.</p>
          </article>
          <article class="arch-card">
            <h3>Use another tool when</h3>
            <p>You only need browser GET notifications with opaque Last-Event-ID (use built-in EventSource), need bidirectional low-latency binary RPC (use WebSockets or WebTransport), or need distributed durable message storage and consumer groups across servers (use Kafka, NATS, or Redis Streams).</p>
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
    <span>${escapeHtml(ENTITY.name)} · MIT License · Haoyang (Phil) Li (phil8-li)</span>
    <div style="display:flex;gap:16px;flex-wrap:wrap;">
      <a href="../">Home</a>
      <a href="../setup.md">setup.md</a>
      <a href="../llms.txt">llms.txt</a>
      <a href="./index.md">compare/index.md</a>
      <a href="${escapeHtml(ENTITY.codeRepository)}" target="_blank" rel="noopener">GitHub</a>
    </div>
  </footer>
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

- You stream chat tokens or incremental events over HTTP fetch or custom byte transports.
- You want zero runtime dependencies, strict split UTF-8 decoding, atomic cursor commits, O(1) bounded replay rings, or N-stream demultiplexing.
- You want the host to retain full ownership of authorization, replay persistence, and retry policy.

## When another tool fits

- Standard browser \`EventSource\` fits simple GET-only notifications where opaque \`Last-Event-ID\` without crash-safe acks is enough.
- Full brokers (Kafka, NATS, Redis Streams) fit distributed server-side durable logs and consumer groups.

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
- Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion})
- License: ${ENTITY.licenseName}
- Author: ${ENTITY.owner.name} (${ENTITY.owner.alternateName})
- Agent setup runbook: ${BASE}setup.md
- Comparison & FAQ: ${ENTITY.compareUrl}

## Verified facts

- **Runtime dependencies**: ${ENTITY.counts.runtimeDependencies} (TypeScript dev-only; ${ENTITY.counts.packedSizeKb} kB packed tarball across ${ENTITY.counts.packedFiles} files)
- **Automated tests**: ${ENTITY.counts.tests}/${ENTITY.counts.tests} passing in \`test.mjs\` (split UTF-8, ordered replay, crash-before-ack, backpressure, abort, live HTTP replay, 50,000-frame eviction, 100-stream multiplexing, 200,000-frame reconnect stress)
- **Measured throughput** (${ENTITY.benchmarks.environment}):
  - \`ChatNdjsonDecoder\` (16 KiB chunks): ${ENTITY.benchmarks.decoder16kFps}
  - \`ChatNdjsonDecoder\` (random ~125 B splits): ${ENTITY.benchmarks.decoderRandomSplitFps}
  - \`reader()\` (16 KiB chunks): ${ENTITY.benchmarks.reader16kFps}
  - \`encodeBatch()\`: ${ENTITY.benchmarks.encodeBatchFps}
  - \`createStreamMultiplexer\`: ${ENTITY.benchmarks.mux100StreamsFps}
  - 10,000-frame random-split reconnects: ${ENTITY.benchmarks.reconnect10kMs}
- **Entry points**: ${ENTITY.counts.entryPoints} subpath exports exposing ${ENTITY.counts.runtimeExports} runtime symbols

## Capabilities

${features}

## Entry points

${entries}

## Quickstart

\`\`\`sh
${ENTITY.installCommand}
\`\`\`

Or clone and verify all ${ENTITY.counts.tests} tests locally:

\`\`\`sh
git clone ${ENTITY.codeRepository}.git
cd open-resumable-chat-stream
npm ci
npm run typecheck && npm test
node example.mjs
\`\`\`

## Wire errors and recovery

- \`IncompleteChatStreamError\` (subclass of \`ChatProtocolError\`): sequence gap detected. Reconnect from the last durable checkpoint or fetch a fresh snapshot if history expired.
- \`ChatProtocolError\`: wrong stream, invalid sequence/cursor, cursor regression, mixed sequenced/unsequenced modes, invalid JSON or UTF-8, oversized frame, invalid callback, stream limit, or unacknowledged window exceeded. Fix the producer or consumer; never skip the bad frame; discard failed readers/decoders.
- \`AbortSignal\` / transport error: stop the current connection and retry from durable state with a fresh signal. \`readResumableFrames\` never retries protocol, parser, or abort errors by default.
`;
}

function buildSetupMd() {
  return `# Agent Setup Runbook — ${ENTITY.name}

Canonical URL: ${BASE}setup.md
Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, ${ENTITY.licenseName})
Repository: ${ENTITY.codeRepository}

## Prerequisites

- Node.js 22+ (Node 24 recommended; CI tests on Node 24)
- npm (compatible with \`package-lock.json\`)
- Modern ES-module browser if using \`./dist/index.js\` client-side

## Step 1: Install the package

Install directly from GitHub:

\`\`\`sh
${ENTITY.installCommand}
\`\`\`

Or clone the repository for local development and full test/benchmark verification:

\`\`\`sh
git clone ${ENTITY.codeRepository}.git
cd open-resumable-chat-stream
npm ci
\`\`\`

## Step 2: Verify build, types, tests, and packaging

Run these exact verification commands from the repository root:

\`\`\`sh
npm run build && npm run typecheck && npm test
node example.mjs
node bench.mjs
npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
\`\`\`

Expected results:
- \`npm run typecheck\`: 0 errors
- \`npm test\`: ${ENTITY.counts.tests} passing tests, 0 failures
- \`sh test-pack.sh\`: offline tarball install passes strict NodeNext typechecks and runtime checks for root, \`/decoder\`, \`/sequence\`, \`/replay\`, and \`/multiplexer\`

## Step 3: Minimal host integration (resumable async reader)

\`\`\`js
import { readResumableFrames } from "@phil8-li/open-resumable-chat-stream";

export async function consumeChat(savedCursor, signal, deliver, saveCursor) {
  const stream = readResumableFrames(
    async (cursor, abortSignal) => {
      const res = await fetch(\`/stream?stream=\${encodeURIComponent(cursor.stream)}&after=\${cursor.afterSequence}\`, {
        signal: abortSignal,
      });
      if (!res.ok || !res.body) throw new Error(\`HTTP \${res.status}\`);
      return res.body;
    },
    {
      cursor: savedCursor,
      parse: String,
      maxQueuedFrames: 1,
      maxQueuedBytes: 64 * 1024,
      maxReconnects: 3,
      backoffMs: (attempt) => attempt * 250,
      signal,
    },
  );

  for await (const { frame, ack } of stream) {
    await deliver(frame); // Use (frame.stream, frame.sequence) as idempotency key
    await saveCursor(ack()); // Persist returned checkpoint before pulling next frame
  }
}
\`\`\`

## Step 4: Server-side bounded replay buffer and multiplexing

\`\`\`js
import { createReplayBuffer } from "@phil8-li/open-resumable-chat-stream/replay";
import { createStreamMultiplexer } from "@phil8-li/open-resumable-chat-stream/multiplexer";

const ring = createReplayBuffer({ stream: "room-1", maxFrames: 1024 });
const entry = ring.append("Hello 🌍", 10);
const replay = ring.replayAfter(0); // { frames, encoded, gap: false, earliestSequence: 1, latestSequence: 1 }

const mux = createStreamMultiplexer({ parse: String, maxStreams: 128 });
mux.push(entry.encoded, (delivery) => {
  delivery.ack();
});
\`\`\`

## Failure handling checklist

1. **\`IncompleteChatStreamError\`**: reconnect from the last saved checkpoint. If server \`replayAfter()\` reports \`gap: true\`, request a full state snapshot before resuming.
2. **\`ChatProtocolError\`**: do not retry blindly on the same reader or decoder; discard the failed instance and inspect producer framing, UTF-8 encoding, or cursor monotonicity.
3. **Crash before \`ack()\`**: expect redelivery of the uncommitted frame on the next connection. Always make delivery effects idempotent keyed by \`(stream, sequence)\`.
4. **Aborted pull**: pass the same \`AbortSignal\` to both \`fetch\` and \`readFrames\`/\`readResumableFrames\`, and create a fresh \`AbortController\` before retrying.
`;
}

function buildLlmsTxt() {
  return `# ${ENTITY.name}

> ${ENTITY.githubDescription}

- Package: \`${ENTITY.packageName}\` (v${ENTITY.softwareVersion}, ${ENTITY.licenseName})
- Author: ${ENTITY.owner.name} (${ENTITY.owner.alternateName})
- Website: ${BASE}
- Repository: ${ENTITY.codeRepository}

## Core documentation

- [Markdown mirror of landing page](${BASE}index.md): Concise overview, verified measurements, API entry points, and wire error contract.
- [Agent setup runbook](${BASE}setup.md): Prerequisites, install commands, verification commands, minimal integration code, and error handling checklist.
- [Comparison and FAQ](${BASE}compare/index.md): Comparison against browser EventSource (SSE), custom WebSockets, and AI SDK stacks plus technical FAQ.

## Verified repository facts

- Runtime dependencies: ${ENTITY.counts.runtimeDependencies}
- Tests: ${ENTITY.counts.tests}/${ENTITY.counts.tests} passing (\`npm test\`)
- Subpath exports: ${ENTITY.counts.entryPoints} (\`.\`, \`/decoder\`, \`/sequence\`, \`/replay\`, \`/multiplexer\`) exposing ${ENTITY.counts.runtimeExports} runtime symbols
- Tarball size: ${ENTITY.counts.packedSizeKb} kB (${ENTITY.counts.packedFiles} files)
- Throughput (Node 24 in-memory fixture): ${ENTITY.benchmarks.decoder16kFps} decoder (16 KiB chunks), ${ENTITY.benchmarks.mux100StreamsFps}

## Repository source docs

- [README](${ENTITY.codeRepository}/blob/main/README.md)
- [Architecture](${ENTITY.codeRepository}/blob/main/docs/ARCHITECTURE.md)
- [Requirements](${ENTITY.codeRepository}/blob/main/docs/REQUIREMENTS.md)
- [Testing](${ENTITY.codeRepository}/blob/main/docs/TESTING.md)
- [Contributing](${ENTITY.codeRepository}/blob/main/CONTRIBUTING.md)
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

function buildSitemapXml() {
  const urls = [
    { loc: BASE, priority: "1.0" },
    { loc: `${BASE}compare/`, priority: "0.8" },
    { loc: `${BASE}setup.md`, priority: "0.8" },
    { loc: `${BASE}index.md`, priority: "0.7" },
    { loc: `${BASE}compare/index.md`, priority: "0.6" },
    { loc: `${BASE}llms.txt`, priority: "0.7" },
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

const homePath = path.join(SITE, "index.html");
const currentHome = fs.readFileSync(homePath, "utf8");
const nextHome = injectHomeJsonLd(currentHome);

const outputs = new Map([
  [homePath, nextHome],
  [path.join(SITE, "compare/index.html"), buildCompareHtml()],
  [path.join(SITE, "compare/index.md"), buildCompareMd()],
  [path.join(SITE, "index.md"), buildIndexMd()],
  [path.join(SITE, "setup.md"), buildSetupMd()],
  [path.join(SITE, "llms.txt"), buildLlmsTxt()],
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
