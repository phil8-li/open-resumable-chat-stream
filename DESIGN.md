---
name: Open Resumable Chat Stream Landing Page
version: "0.1.0"
tokens:
  colors:
    light: "#dfe8ee"
    paper: "#ffffff"
    paper-soft: "#f5f5f5"
    ink: "#0e1a20"
    ink-2: "rgba(14, 26, 32, 0.72)"
    ink-3: "rgba(14, 26, 32, 0.66)"
    rule: "rgba(14, 26, 32, 0.08)"
    rule-strong: "rgba(14, 26, 32, 0.14)"
    stage: "#080808"
    stage-raised: "#161616"
    on-stage: "#fafafa"
    on-stage-2: "rgba(255, 255, 255, 0.76)"
    on-stage-3: "rgba(255, 255, 255, 0.6)"
    stage-rule: "rgba(255, 255, 255, 0.1)"
    stage-rule-strong: "rgba(255, 255, 255, 0.24)"
    focus: "#1d4ed8"
    focus-on-stage: "#fafafa"
  typography:
    font-sans: "\"Instrument Sans\", ui-sans-serif, system-ui, sans-serif"
    font-mono: "\"Fragment Mono\", ui-monospace, monospace"
    text-hero: "clamp(2.5rem, 5.6vw, 5.25rem)"
    text-close: "clamp(2.75rem, 8vw, 8rem)"
    text-section: "clamp(2rem, 4.5vw, 3.75rem)"
    text-value: "clamp(1.75rem, 3.2vw, 2.75rem)"
    text-lead: "1.125rem"
    text-body: "1rem"
    text-meta: "0.875rem"
  spacing:
    w-thought: "800px"
    w-rows: "980px"
    w-proof: "1040px"
    w-wide: "1200px"
    gutter: "clamp(20px, 5vw, 64px)"
    chapter: "clamp(80px, 10vw, 144px)"
    thought-gap: "clamp(32px, 4vw, 56px)"
    nav-h: "max(56px, 3.5rem)"
  rounded:
    radius-control: "10px"
    radius-code: "12px"
    radius-stage: "clamp(14px, 1.8vw, 24px)"
  motion:
    ease-out: "cubic-bezier(0.16, 1, 0.3, 1)"
    ease-in-out: "cubic-bezier(0.65, 0, 0.35, 1)"
  texture:
    grain-paper: "url(\"data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='200' height='200'%3E%3Cfilter id='n' x='0' y='0' width='100%25' height='100%25'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='.7' numOctaves='2' seed='7' stitchTiles='stitch'/%3E%3CfeColorMatrix values='0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 .12 0 0 0 -.0495'/%3E%3C/filter%3E%3Crect width='200' height='200' filter='url%28%23n%29'/%3E%3C/svg%3E\")"
    grain-stage: "url(\"data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='200' height='200'%3E%3Cfilter id='n' x='0' y='0' width='100%25' height='100%25'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='.7' numOctaves='2' seed='7' stitchTiles='stitch'/%3E%3CfeColorMatrix values='0 0 0 0 1 0 0 0 0 1 0 0 0 0 1 .17 0 0 0 -.0765'/%3E%3C/filter%3E%3Crect width='200' height='200' filter='url%28%23n%29'/%3E%3C/svg%3E\")"
---

# Open Resumable Chat Stream

## One unfinished line

The page opens on obsidian (`#080808`) with cool light (`#dfe8ee`). Real
decoded text from the first four sample events stops halfway through a word
("Your message con") over an unbroken, dim baseline that bleeds past both
edges. No future words appear before the visitor asks for them, and there are
no torn panels, cracks or floating cards. One vertical cursor hairline marks
the stopping point and casts the single cool pool of light across the line;
status text sits right beside its downward tick below the baseline.

Pressing **Resume the message** (disabled until `./dist/index.js` loads, never
hidden) reads events 5 through 8 from the real saved cursor (`afterSequence: 4`),
skipping the overlapping repeat of event 4. The first half stays fixed in
place while the rest fills in along the same baseline, and the cursor recedes
to a single downward tick below the join.

## Centered chapters on alternating paper

White (`#ffffff`) and soft (`#f5f5f5`, with fine static grain) paper cover the
obsidian hero as it scales gently from `1` to `0.80` while its ground stays
still. Every chapter pairs one centered thought with one wider proof below it;
reading surfaces, code, cursors and byte slices stay left-aligned.

1. **The change (`#story`, white, pinned).** Three prepared states (`Dropped`,
   `Resumed`, `Finished`) on `.paper-frame`, holding the sentence baseline and
   an eight-event ruler in place so the wipe reads as continuation rather than
   separate slides. The finished state shows that the repeated fourth event was
   skipped. Reduced motion, narrow/short screens, print and JavaScript-off
   stack all three states in order.
2. **Try it (`#demo`, soft).** Four centered choices (`drop`, `repeat`, `gap`,
   `emoji`) above one white `.paper-frame`. The `gap` case names the missing
   event, lists the unapplied events and states that a snapshot is needed. The
   lead notes that the server keeps the events while the app saves the cursor
   and state. Raw NDJSON byte slices stay inside the closed `#wire` disclosure.
3. **Start (`#start`, white).** One centered step stack (`.steps-centered`):
   pinned tarball install, the unmodified `README.md` `quickstart.mjs`, and its
   verified printed output.
4. **Facts (`#compatibility`, soft).** Four value-first `#facts` items across
   one hairline strip (2×2 on phones), the `.facts-source` line, the at-least-once
   `.limit` sentence, compatibility and comparison links, and `#contribute`.

## The last frame

The light page lifts off the obsidian footer (`#footer`). The camera pulls back
until the entire sentence ("Your message continues right here.") fits calmly on
one unbroken baseline with generous dark silence around it, carrying one
typesetter's tick below the join after event 4. Only `.footer-light` shifts by
`40px` during the reveal; the lower 40% stays quiet dark behind the closing
line, single action (`Copy reconnect example`) and one-row `.end` links.

## Typography, tokens and delivery

- Instrument Sans carries headings and the decoded line; Fragment Mono carries
  code, cursors, sequence numbers and delivery status with ligatures disabled.
  Both fonts are served locally under the SIL Open Font License 1.1.
- `site/styles.css` owns the tokens above. Keep raw CSS colors between the
  `TOKENS:START` and `TOKENS:END` markers; `node site/check.mjs` verifies 1:1
  parity with this frontmatter, plus one `data-beat` and four `#facts` items.
- `site/family-motion.js` is the unmodified shared v4 script handling hero
  recession, the pinned story, footer lift, focus safety, reveals, copy, tabs
  and footer disclosures.
- `site/aeo-gen.mjs` generates `/compare/` (using `data-on="white"`,
  `.wrap.doc`, `.table` and `<footer data-scheme="black" data-compact>`),
  `index.md`, `setup.md`, `llms.txt`, `llms-full.txt`, `robots.txt`,
  `sitemap.xml` and the home JSON-LD from `site/entity.json`.
- `site/stage.mjs` copies only public site assets and compiled `dist/*.js`.
  All internal links stay relative so the site works under the repository
  subpath, and `package.json#files` remains `["dist"]`.
