# Verification

Run from the repository root with Node 24. Use a virtual environment for Python. Apple builds require Xcode and XcodeGen. See [setup instructions](../README.md) for additional prerequisites.

```sh
npm ci
npm run typecheck
npm test
node example.mjs
```

## Acceptance scenario

After a broken connection, replay the last delivered message then send the next one. The reader should display each logical message once.

Feed positions (1,10), (2,14), (2,14), (3,21). Suppress the duplicate. Reject a gap, cursor regression, mixed modes or invalid UTF-8.

## Distribution check

Run `npm pack --dry-run`, inspect the file list, then install the actual archive outside this checkout. Check `applySequence(event, state)` through the public export. Verify the example without parent dependencies. Record skips separately from successful checks. For repositories with tracked dist output compare a fresh build to the checked-in files.
