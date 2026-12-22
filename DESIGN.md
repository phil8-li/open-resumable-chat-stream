---
name: Open Resumable Chat Stream Landing Page
version: "0.1.0"
tokens:
  colors:
    bg: "#090d12"
    surface: "#10161f"
    surface-2: "#161f2c"
    text: "#f1f5f9"
    text-2: "#94a3b8"
    text-3: "#8395ac"
    accent: "#10b981"
    accent-text: "#34d399"
    accent-fill: "#10b981"
    accent-on: "#042f2e"
    accent-glow: "rgb(16 185 129 / 0.18)"
    ok-bg: "#072920"
    ok-line: "#065f46"
    ok-text: "#6ee7b7"
    warn-bg: "#2b2007"
    warn-line: "#92400e"
    warn-text: "#fcd34d"
    danger-bg: "#2d1117"
    danger-line: "#9f1239"
    danger-text: "#fda4af"
    line: "rgb(241 245 249 / 0.10)"
    line-strong: "rgb(241 245 249 / 0.18)"
    pill: "#0b2b24"
    pill-hover: "#0f3b31"
    btn-primary-bg: "#f1f5f9"
    btn-primary-ink: "#090d12"
    btn-primary-hover: "#ffffff"
    nav-frost: "rgb(9 13 18 / 0.80)"
    tweak-frost: "rgb(16 22 31 / 0.90)"
    scrim-0: "rgb(9 13 18 / 0)"
    scrim-1: "rgb(9 13 18 / 0.56)"
    scrim-2: "rgb(9 13 18 / 0.86)"
    scrim-3: "rgb(9 13 18 / 0.96)"
    handle-bg: "#f1f5f9"
    swatch-emerald: "#10b981"
    swatch-cyan: "#06b6d4"
    swatch-amber: "#f59e0b"
    swatch-blue: "#3b82f6"
  typography:
    font: "\"Inter\", -apple-system, BlinkMacSystemFont, \"Segoe UI\", system-ui, sans-serif"
    display: "\"Instrument Sans\", var(--font)"
    mono: "ui-monospace, \"SF Mono\", SFMono-Regular, Menlo, Consolas, monospace"
  spacing:
    wrap: "1120px"
    wrap-wide: "1240px"
    gutter: "clamp(16px, 4vw, 40px)"
    section: "clamp(72px, 9vw, 128px)"
    head-gap: "clamp(28px, 3.6vw, 44px)"
    tabs-gap: "clamp(18px, 2vw, 26px)"
    frame-inset: "6px"
  rounded:
    radius-control: "10px"
    radius-shot: "14px"
    radius-frame: "20px"
    radius-tab-rail: "12px"
    radius-tab: "9px"
    radius-track: "8px"
    radius-thumb: "4px"
  motion:
    frost: "blur(18px) saturate(1.6)"
    ease-out: "cubic-bezier(0.23, 1, 0.32, 1)"
    ease-in-out: "cubic-bezier(0.77, 0, 0.175, 1)"
    ease-hover: "cubic-bezier(0.4, 0, 0.2, 1)"
---

# Design System — Open Resumable Chat Stream Site

Deep telemetry slate (`#090d12` canvas, `#10161f` elevated surfaces, signal emerald `#10b981` accent, plus a pre-paint Light toggle at `#f8fafc` / `#047857`) paired with self-hosted Instrument Sans display headings, Inter prose, and live interactive NDJSON stream labs powered directly by `./dist/index.js`.

## Visual Thesis

Frame Open Resumable Chat Stream like a protocol oscilloscope and packet-cursor analyzer: flowing NDJSON frame cadence bars in the hero and footer shaders, crisp tabular counters, and real-time fault-injection and multiplexer labs running the compiled TypeScript package directly in the browser.

## Architecture

- `site/styles.css` is the single token owner (`:root`, `:root[data-theme="light"]`, and `:root[data-accent]`). `node site/check.mjs --only static` checks 1:1 parity between `:root` and the YAML frontmatter above.
- `site/app.js` imports the compiled runtime directly from `./dist/index.js` (`encode`, `encodeBatch`, `ChatNdjsonDecoder`, `reader`, `readFrames`, `createReplayBuffer`, `createStreamMultiplexer`, `applySequence`, `ChatProtocolError`, `IncompleteChatStreamError`) with zero runtime bundler or external CDN dependencies.
- `site/stage.mjs` stages the allowlisted `site/` files plus `dist/*.js` and `.nojekyll` into `.site/` (or any `--out` directory) so relative `./dist/index.js` imports resolve cleanly on GitHub Pages under `/open-resumable-chat-stream/` without altering `package.json#files`.
- `site/family-shader.js` and `site/shader.js` are 100% original MIT WebGL1 code mounting at most 2 WebGL contexts (Hero `defer: false`, Footer `defer: true`).

## Do's and Don'ts

- **Single token owner.** Rule: keep all hex color literals inside `/* --- TOKENS:START --- */` and `/* --- TOKENS:END --- */` in `site/styles.css` and mirror `:root` 1:1 in `DESIGN.md`. Why: prevents token drift and preserves WCAG AA contrast across Dark/Light themes and all four accent swatches. Scope: `site/styles.css`, `DESIGN.md`. Escape: `site/favicon.svg` and JS shader hex palette map read from CSS custom properties.
- **Safe viewport units.** Rule: use `100%` for full width and `100svh` for hero/footer heights; never write `100vw` or bare `vh`. Why: prevents horizontal scrollbar overflow and mobile URL-bar clipping. Scope: `site/styles.css`. Escape: `100dvh` for fixed modals if added later.
- **Shader placement and fallback.** Rule: render ambient WebGL shaders in Hero and Footer bands only, keep peak WebGL contexts `<= 4` (2 mounted), defer Footer compilation, pair every host with a 9-stop smoothstep CSS `mask-image` and a CSS gradient fallback, and lint GLSL with `glsl-lint.mjs`. Why: keeps middle content legible and ensures no-WebGL and reduced-motion browsers look complete. Scope: `site/shader.js`, `site/family-shader.js`, `site/styles.css`. Escape: none.
- **Real runtime demos.** Rule: drive every Hero, `#demo`, and Footer interactive stream lab from `./dist/index.js`, fail open with an inline Retry banner, and provide `<noscript>` static documentation. Why: proves the real protocol invariants (`ChatProtocolError`, `IncompleteChatStreamError`, cursor immutability, ring-buffer eviction, and O(1) demultiplexing) in the visitor's browser. Scope: `site/app.js`, `site/index.html`. Escape: none.
- **Fail-open reveals and reduced motion.** Rule: gate reveal hiding behind `html.js-ready` and `@media (prefers-reduced-motion: no-preference)` with a 2500ms fail-open timeout, pause auto-streaming cleanly with visible Pause/Play buttons, and ensure `0` running animations under `prefers-reduced-motion: reduce`. Why: prevents blank screens on script delay and satisfies WCAG 2.2.2 and vestibular preferences. Scope: `site/styles.css`, `site/app.js`. Escape: none.
- **Subpath-safe relative URLs.** Rule: use `./` and `../` for all local links, scripts, fonts, and `./dist/index.js` imports. Why: GitHub Pages serves this repository at `/open-resumable-chat-stream/`. Scope: `site/**/*.html`, `site/**/*.js`, `site/**/*.css`. Escape: canonical, Open Graph, JSON-LD, and sitemap absolute `https://phil8-li.github.io/open-resumable-chat-stream/...` URLs.
- **Geometric text rendering.** Rule: set `body { text-rendering: geometricPrecision }` and `button, input, select, textarea { text-rendering: inherit }`. Why: Linux Chromium hints Inter Variable advances to whole pixels without `geometricPrecision`, opening visible intra-word gaps. Scope: `site/styles.css`. Escape: none.

## Settled Trade-Offs

- **Zero-build browser runtime.** Because `src/` compiles to clean browser-compatible ES modules in `dist/` (using standard `TextEncoder`, `TextDecoder`, `Uint8Array`, `AbortSignal`, and optional `globalThis.Buffer` guard in `wire.ts`), `site/app.js` imports `./dist/index.js` directly with zero build step or bundler dependency.
- **Dark default with pre-paint Light toggle.** The page defaults to Deep Telemetry Dark (`#090d12`) to fit protocol inspection and packet logs, with an inline pre-paint script in `<head>` honoring stored preference (`orcs-theme`) or `prefers-color-scheme: light` and a single `#theme-toggle` control in the post-hero sticky nav.
