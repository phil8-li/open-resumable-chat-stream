# Open Resumable Chat Stream handoff

The /decoder entry is the bounded UTF-8 reader. The /sequence entry checks ordered frames independently of a transport. Log cursors may skip positions. Delivery sequence numbers must be consecutive.

## Start here

Read [requirements](REQUIREMENTS.md) and [architecture](ARCHITECTURE.md). Exercise `applySequence(event, state)` before changing the implementation.

After a broken connection, replay the last delivered message then send the next one. The reader should display each logical message once.

## Next change

Feed positions (1,10), (2,14), (2,14), (3,21). Suppress the duplicate. Reject a gap, cursor regression, mixed modes or invalid UTF-8.

See [the roadmap](ROADMAP.md) and [verification steps](TESTING.md). Record the commit, operating system, exact command and any unverified case when handing work to the next maintainer. Pass only public, reproducible examples between projects.

## Related library

[Open Answer Markdown](https://github.com/phil8-li/open-answer-markdown) — Pass cumulative text to the incremental parser.
