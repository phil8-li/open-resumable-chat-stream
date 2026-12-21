# Verification

Use Node 24 and npm from the repository root. The package targets Node 22+; CI uses Node 24.

```sh
npm ci
npm run typecheck && npm test
node example.mjs
node bench.mjs
npm pack --dry-run && sh test-pack.sh
git diff --exit-code -- dist
```

[Tests](../test.mjs) include ordered replay, protocol error types and unchanged state, partial UTF-8, early iteration exit, crash before ack, abort while waiting for bytes and outstanding delivery limits. The HTTP test binds a temporary loopback port and verifies reconnect after a truncated frame. The seeded benchmark checks every sequence, cursor and payload; timing and memory are observations, not thresholds.

[Archive verification](../test-pack.sh) builds the real tarball, installs it offline in a new temporary directory and runs the example by package name. It uses the checkout's TypeScript compiler for strict NodeNext resolution of the installed root, decoder and sequence declarations, then exercises the imports at runtime. CI also checks tracked `dist` for drift.
