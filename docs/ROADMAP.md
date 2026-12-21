# Roadmap

## P0 · Before integrating a change

Feed positions (1,10), (2,14), (2,14), (3,21). Suppress the duplicate. Reject a gap, cursor regression, mixed modes or invalid UTF-8.

## P1 · Before enabling by default

Add an async acknowledgement iterator, bounded buffering and abort support. Simulate a crash between delivery and saving a cursor.

## P2 · Follow-up work

Ship a local replay server and a deterministic random-split test over 10,000 frames. Report memory and recovery time.

For each milestone, link the implementation, tests, and remaining limitations. The list describes targets and does not certify completion.
