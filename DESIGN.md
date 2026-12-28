---
name: Open Resumable Chat Stream Landing Page
version: "0.1.0"
tokens:
  colors:
    light: "#00d68f"
    light-2: "#00d68f"
    light-at: "50% 60%"
    light-2-at: "50% 60%"
    paper: "#ffffff"
    paper-raised: "#f5f5f5"
    ink: "#0e1a20"
    ink-2: "rgba(14, 26, 32, 0.72)"
    ink-3: "rgba(14, 26, 32, 0.62)"
    rule: "rgba(12, 16, 20, 0.08)"
    rule-strong: "rgba(14, 26, 32, 0.14)"
    stage: "#050505"
    stage-section: "#080808"
    stage-raised: "#121212"
    on-stage: "#fafafa"
    on-stage-2: "rgba(255, 255, 255, 0.82)"
    on-stage-3: "rgba(255, 255, 255, 0.6)"
    stage-rule: "rgba(255, 255, 255, 0.1)"
    stage-rule-strong: "rgba(255, 255, 255, 0.2)"
    focus: "#1d4ed8"
    focus-on-stage: "#fafafa"
  typography:
    font-sans: "\"Instrument Sans\", ui-sans-serif, system-ui, sans-serif"
    font-mono: "\"Fragment Mono\", ui-monospace, monospace"
    text-poster: "clamp(2.75rem, 5.5vw, 4.5rem)"
    text-section: "clamp(2rem, 4.5vw, 3.75rem)"
    text-value: "clamp(1.0625rem, 1.5vw, 1.375rem)"
    text-lead: "1.125rem"
    text-body: "1rem"
    text-meta: "0.875rem"
  spacing:
    wrap: "1184px"
    gutter: "clamp(20px, 5vw, 64px)"
    section: "clamp(72px, 10vw, 152px)"
    nav-h: "56px"
  rounded:
    radius-control: "10px"
    radius-code: "12px"
    radius-frame: "clamp(16px, 3vw, 32px)"
    radius-frame-super: "clamp(40px, 9vw, 128px)"
  motion:
    ease-out: "cubic-bezier(0.16, 1, 0.3, 1)"
    ease-in-out: "cubic-bezier(0.65, 0, 0.35, 1)"
  texture:
    grain-paper: "url(\"data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='200' height='200'%3E%3Cfilter id='n' x='0' y='0' width='100%25' height='100%25'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='.7' numOctaves='2' seed='7' stitchTiles='stitch'/%3E%3CfeColorMatrix values='0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 .12 0 0 0 -.0495'/%3E%3C/filter%3E%3Crect width='200' height='200' filter='url%28%23n%29'/%3E%3C/svg%3E\")"
    grain-stage: "url(\"data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='200' height='200'%3E%3Cfilter id='n' x='0' y='0' width='100%25' height='100%25'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='.7' numOctaves='2' seed='7' stitchTiles='stitch'/%3E%3CfeColorMatrix values='0 0 0 0 1 0 0 0 0 1 0 0 0 0 1 .17 0 0 0 -.0765'/%3E%3C/filter%3E%3Crect width='200' height='200' filter='url%28%23n%29'/%3E%3C/svg%3E\")"
---

# Open Resumable Chat Stream

## One sentence, two states

The obsidian opening shows the effect of a dropped connection. A matte strip
breaks inside “continues” at the fourth event. The first half stays level;
the dimmer continuation hangs below it. Emerald light in the gap marks the
one place the stream needs repair. On a phone the strips stack rather than
shrinking the type. Resume closes the gap in 420 ms. The closing shot crops
into that same sentence, now whole, with a hairline at the saved position.

## The paper layer

White paper covers the opening. Its four sections give the reader a sample,
a runnable example, the limits of the protocol and links to the project.
Use ink for links and controls. Reserve dark surfaces for the two ends and
the demo frame. The comparison and FAQ use the same paper and navigation.
Instrument Sans carries the sentence and headings; Fragment Mono separates
code, cursors and delivery status from prose. Both fonts are served locally.

`site/styles.css` owns the tokens above. Keep raw CSS colors between the token
markers; `node site/check.mjs` verifies exact parity. Size the scenes against
the available container and check both the shortest and narrowest viewports.

## Interaction and delivery

- `site/app.js` simulates only the transport. `./dist/index.js` encodes each
  event, retries from the acknowledged cursor, checks order and decodes UTF-8.
  Show readable text before the cursor. Keep the actual byte slices folded.
- `site/family-motion.js` handles the paper cover, focus, tilt, index and copy
  controls. Without JavaScript the complete sentence and example remain in
  the HTML. Reduced motion removes pinning and the physical swing.
- `site/aeo-gen.mjs` writes the comparison from `site/entity.json` and shares
  the home utility links. Update source facts before regenerating the pages.
- `site/stage.mjs` copies only public assets and compiled JavaScript. Keep
  links relative so both pages work below the repository subpath. The npm
  package continues to include only the library, never page assets.
