# Working on Open Resumable Chat Stream

Read [the handoff](docs/HANDOFF.md) before editing. Start with src/decoder.ts, src/sequence.ts, src/index.ts. Run [the project tests](docs/TESTING.md) from this checkout and test an installed consumer before publishing.

The host owns stream authorization, persistence and retry limits. applySequence advances its argument. Use a copy and commit after successful delivery when an acknowledgement is required.

Use synthetic fixtures and preserve MIT and third-party notices. Keep the public API compatible. Update source, generated outputs, tests and the handoff together. Do not depend on a sibling checkout, a production account or a private endpoint.
