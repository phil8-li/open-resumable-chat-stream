# Contributing

Bug reports with a failing test are the most useful contribution. A small pull request with one subject comes next.

## Start

You need Node.js 22 or newer and npm.

```sh
git clone https://github.com/phil8-li/open-resumable-chat-stream.git
cd open-resumable-chat-stream
npm ci
npm test
```

`npm test` builds `dist/` and takes one to three minutes. For a quick check, run `npm run test:smoke`.

## Before a pull request

```sh
npm run typecheck
npm test
npm run test:integration
npm run stress
git status --short dist
```

The last command must show nothing after your commit: `dist/` is part of the repository, because an installation from GitHub does not build. If you changed `src/`, commit the new `dist/` too.

If you changed `site/`, `DESIGN.md` or `README.md`, also run the [site checks](docs/TESTING.md#site). To see the page:

```sh
node site/stage.mjs --out .site
node site/serve.mjs --root .site --subpath /open-resumable-chat-stream/
```

It prints the address. If port 4321 is in use, add `--port <number>`.

## Rules

- A bug fix starts with a test that fails. Put it into the file for its subject: [which file tests what](docs/TESTING.md#which-file-tests-what). Do not change `test.mjs` and `test-robustness.mjs`.
- Keep the [invariants](docs/ARCHITECTURE.md#invariants), the defaults and the wire format. New behavior is an option.
- No runtime dependency, and `files` in `package.json` stays `["dist"]`.
- Change source, `dist/`, tests, documents and the [changelog](CHANGELOG.md) together. A new public name goes into [docs/API.md](docs/API.md), and a new error code into [docs/LIMITS.md](docs/LIMITS.md). A test checks both.
- Every JavaScript sample in the documents runs in `test-docs.mjs`.
- A speed claim needs a command, both versions, and the machine.
- Use made-up data only.

By contributing, you agree that your work is under the [MIT License](LICENSE).
