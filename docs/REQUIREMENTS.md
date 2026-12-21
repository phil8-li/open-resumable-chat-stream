# Product requirements

## User outcome

After a broken connection, replay the last delivered message then send the next one. The reader should display each logical message once.

## Acceptance criteria

- **Compatibility** — Feed positions (1,10), (2,14), (2,14), (3,21). Suppress the duplicate. Reject a gap, cursor regression, mixed modes or invalid UTF-8.
- **Interaction and failure** — Add an async acknowledgement iterator, bounded buffering and abort support. Simulate a crash between delivery and saving a cursor.
- **Independent use** — The host owns stream authorization, persistence and retry limits. applySequence advances its argument. Use a copy and commit after successful delivery when an acknowledgement is required.
- **Distribution** — Verify a minimal example from the shipped artifact in a clean directory. Document inputs, outputs, errors and how callers recover.

## Quality target

Ship a local replay server and a deterministic random-split test over 10,000 frames. Report memory and recovery time.
