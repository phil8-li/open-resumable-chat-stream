# Architecture

## Source of truth

Start in src/decoder.ts, src/sequence.ts, src/index.ts.

The /decoder entry is the bounded UTF-8 reader. The /sequence entry checks ordered frames independently of a transport. Log cursors may skip positions. Delivery sequence numbers must be consecutive.

## Consumer boundary

The host owns stream authorization, persistence and retry limits. applySequence advances its argument. Use a copy and commit after successful delivery when an acknowledgement is required.

## Composition

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.

Treat the exported contract as the integration point. Keep optional adapters separate from the core. A breaking change needs a migration example and a way to read existing data.
