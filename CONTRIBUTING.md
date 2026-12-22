# Contributing to Open Resumable Chat Stream

Thank you for your interest in contributing to `@phil8-li/open-resumable-chat-stream`.

## Prerequisites

- Node.js 24+ (the package targets Node.js 22+; CI runs Node.js 24)
- npm (matching `package-lock.json`)

## Local setup and verification

Clone the repository and install the single dev dependency (`typescript`):

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
```

Run the full verification suite before opening a pull request:

```sh
npm run build && npm run typecheck && npm test
node example.mjs
node examples/browser-readable-stream.mjs
node examples/node-async-consumer.mjs
npm run stress
node bench.mjs
npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

- `npm test` builds `dist/` and runs all 70 tests across `test.mjs` (41) and `test-robustness.mjs` (29) covering split UTF-8 decoding, ordered replay, crash-before-ack recovery, abort handling, pull-based `backpressure: "wait"`, payload-free diagnostics, error classification, replay window expiry, deterministic fault transport, live HTTP replay, 50,000-frame ring-buffer eviction, independent per-stream multiplexer cancellation, 100-stream multiplexing, and 200,000-frame random-split stress.
- `sh test-pack.sh` creates the real npm tarball, installs it offline in a temporary directory, verifies strict `NodeNext` TypeScript declarations (`--exactOptionalPropertyTypes --noUncheckedIndexedAccess`) across all six exports (`.`, `/decoder`, `/sequence`, `/replay`, `/multiplexer`, `/transport`), and runs runtime checks.
- Tracked `dist/` files are shipped in Git archives; if your change modifies `src/`, rebuild with `npm run build` and commit the updated `dist/` output so `git diff --exit-code -- dist` passes cleanly.

## Landing page and documentation checks

If you update files in `site/`, `DESIGN.md`, or `README.md`, run the static and AEO verification commands:

```sh
node site/aeo-gen.mjs --check
node site/stage.mjs --out .site
node site/check.mjs --only static
node site/aeo-audit.mjs
```

To preview the staged site locally under the GitHub Pages subpath:

```sh
node site/serve.mjs --root .site --subpath /open-resumable-chat-stream/
```

## Guidelines

- Keep runtime dependencies at zero (`dependencies` must remain empty).
- Preserve atomic state transitions: protocol, UTF-8, JSON, or callback failures must never advance committed cursors or leak partial state.
- Keep `stats()` telemetry strictly numeric and payload-free.
- Keep `package.json#files` limited to `["dist"]` so site and CI tooling never bloat the published package.
- Add or update regression tests in `test.mjs` for every bug fix or behavior change.
- Keep pull requests focused and include the verification commands you ran in your PR description.

## License

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE).
