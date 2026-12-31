# Swift Concurrency Reply Profile (`ReplyProfile`)

Zero-dependency Swift 6 package implementing the [chat reply profile](../README.md)
over any byte `AsyncSequence` (chunked `[UInt8]` / `Data` or single-byte `UInt8`,
such as Apple's `URLSession.AsyncBytes`).

- **Zero external dependencies** (`dependencies: []` in `Package.swift`).
- **Swift 6 strict concurrency** (`.v6`), stdlib-only core library. Written for
  iOS 15 and macOS 12 or newer; built and tested on Linux only.
- **Two composable layers:**
  - `replyEvents(from:startingAt:initialSkipped:maxLineBytes:tracker:)` — pull-based,
    single-consumer `AsyncThrowingStream<ReplyEvent, any Error>` (`AsyncThrowingStream(unfolding:)`).
    Never buffers ahead of the consumer, never decodes bytes after a terminal event,
    advances position for unknown events and bad optional lines, throws
    `ReplyError.sequenceGap` without moving position or incrementing `skipped`, and
    rejects overlapping reads from multiple iterators with `ReplyError.concurrentConsumer`.
  - `readReply(from:resume:stopped:maxLineBytes:onUpdate:)` — accumulates one
    `ReplyTurn`, converts sequence gaps to `.needsResume` (even when `stopped: true`),
    converts transport/source drops and EOF before a terminal event to `.needsResume`
    (or `.unfinished` when `stopped: true`), scrubs every field on `.withdrawn`
    (passing the scrubbed turn once to `onUpdate`), and rethrows bad-data errors.
    Cancellation before a terminal line throws `CancellationError`; once a terminal
    line is applied, its turn is returned.

## Growing reply in 20 lines

Nonblank lines counted including imports, with no `;` packing and every line under
100 characters. Returns an already terminal saved turn without connecting, checks
HTTP status, streams live updates (including the scrubbed turn on `.withdrawn`),
clears saved drafts on `.withdrawn`, and handles `.needsResume`:

```swift
import Foundation
import ReplyProfile

func showReply(
    from url: URL, saved: ReplyTurn? = nil,
    render: @escaping @Sendable (ReplyTurn) async -> Void,
    clearSaved: @Sendable () async -> Void
) async throws -> ReplyTurn {
    if let saved, saved.isTerminal { return saved }
    var req = URLRequest(url: url)
    if let s = saved {
        req.setValue("\(s.lastSequence):\(s.lastCursor)", forHTTPHeaderField: "X-Resume")
    }
    let (bytes, res) = try await URLSession.shared.bytes(for: req)
    guard let http = res as? HTTPURLResponse, (200..<300).contains(http.statusCode)
    else { throw URLError(.badServerResponse) }
    let turn = try await readReply(from: bytes, resume: saved, onUpdate: render)
    if turn.state == .withdrawn { await clearSaved() }
    else if turn.state == .needsResume { print("Resume \(turn.lastSequence):\(turn.lastCursor)") }
    return turn
}
```

`X-Resume` is an example header name; each server defines its own resume header or
query parameters.

> **Platform note:** Built and tested on Linux only. Neither the library (including
> its Darwin `os_unfair_lock` branch) nor the Apple `URLSession.shared.bytes(for:)`
> snippet above was compiled or run on iOS or macOS. The runnable executable in
> `Sources/ReplyProfileExample/ReplyProfileExample.swift` exercises the same
> `readReply` growing-reply flow (16 nonblank lines including `import`) over byte
> chunks and compiles and runs on Linux.

## Build and test

On macOS or Linux with working SwiftPM:

```sh
cd examples/reply-profile/swift
swift test -c release
swift run -c release ReplyProfileExample
```

Or run the self-contained verification script (uses `swift test` when available and
falls back to compiling directly with `swiftc -swift-version 6 -warnings-as-errors -O`
when `swift-build` cannot start on a host):

```sh
sh examples/reply-profile/swift/run-tests.sh
```

The test suite reads the shared recordings directly from `../..` (`cases.json`,
`*.ndjson`, and `*.expected.json`) with zero duplicated fixtures, testing every
single byte split, every truncate-and-resume cut, and 100,000 deterministic
random multi-chunk cuts.

## Known differences from JavaScript (`reader.mjs`)

1. **Lone UTF-16 surrogates.** JavaScript strings are UTF-16, so `JSON.parse`
   accepts an unpaired surrogate escape such as `"\ud83c"` and concatenating it
   with `"\udf0a"` from a later delta yields `"🌊"`. Swift strings are UTF-8 and
   cannot hold an unpaired surrogate. `StrictJSON` rejects unpaired surrogate
   escapes with `ReplyError.invalidJSON` rather than writing `U+FFFD`. Valid
   surrogate pairs within one string (such as `"\uD83C\uDF0A"`) decode normally.
2. **JSON nesting depth.** `StrictJSON` enforces a container nesting limit
   (`StrictJSON.defaultMaxDepth = 128`) and throws `ReplyError.invalidJSON` when
   exceeded, preventing stack overflow on small task stacks. V8 has no fixed
   128-level limit.
3. **Unicode-equivalent JSON object keys.** Swift `String` equality uses Unicode
   canonical equivalence, so `{"\u00e9":1,"e\u0301":2}` collapses to 1 key in
   `StrictJSON`'s `[String: JSONValue]` dictionary (last value wins), whereas
   JavaScript `JSON.parse` keeps 2 distinct UTF-16 keys. String *values* (such
   as `delta` and `text`) preserve exact UTF-8 bytes without normalization.
4. **Numeric tokens.** Like JavaScript `Number.isSafeInteger`, exact-integer
   JSON numbers with `.0` or an exponent (such as `1.0` or `1e1`) are accepted
   within `1...9_007_199_254_740_991`, while fractions (`1.5`), booleans
   (`true`/`false`), and values `>= 2^53` are rejected. Overflowing numbers such
   as `1e400` in ignored extra fields parse as non-finite `.double` and do not
   fail the line.
