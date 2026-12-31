# Swift Concurrency Reply Profile (`ReplyProfile`)

Zero-dependency Swift 6 package implementing the [chat reply profile](../README.md)
over any byte `AsyncSequence` (chunked `[UInt8]` / `Data` or single-byte `UInt8`,
such as Apple's `URLSession.AsyncBytes`).

- **Zero external dependencies** (`dependencies: []` in `Package.swift`).
- **Swift 6 strict concurrency** (`.v6`), stdlib-only core library compatible with
  iOS 15+, macOS 12+, and Linux without OS-version-gated APIs.
- **Two composable layers:**
  - `replyEvents(from:startingAt:initialSkipped:maxLineBytes:tracker:)` — pull-based
    `AsyncThrowingStream<ReplyEvent, any Error>` (`AsyncThrowingStream(unfolding:)`).
    Never buffers ahead of the consumer, never decodes bytes after a terminal event,
    advances position for unknown events and bad optional lines, and throws
    `ReplyError.sequenceGap` without moving position or incrementing `skipped`.
  - `readReply(from:resume:stopped:maxLineBytes:onUpdate:)` — accumulates one
    `ReplyTurn`, converts sequence gaps and transport/source drops to `.needsResume`
    (or `.unfinished` when `stopped: true`), scrubs every field on `.withdrawn`
    (and passes the scrubbed turn to `onUpdate`), and rethrows bad-data errors.

## Growing reply in 19 lines

Nonblank lines counted including imports, with no `;` packing. Checks HTTP status,
streams live updates as text grows, and handles `.withdrawn` and `.needsResume`:

```swift
import Foundation
import ReplyProfile

func showReply(from url: URL, saved: ReplyTurn? = nil, render: @escaping @Sendable (ReplyTurn) async -> Void) async throws -> ReplyTurn {
    var req = URLRequest(url: url)
    if let saved {
        req.setValue("\(saved.lastSequence):\(saved.lastCursor)", forHTTPHeaderField: "X-Reply-Resume")
    }
    let (bytes, res) = try await URLSession.shared.bytes(for: req)
    guard let http = res as? HTTPURLResponse, (200..<300).contains(http.statusCode) else {
        throw URLError(.badServerResponse)
    }
    let turn = try await readReply(from: bytes, resume: saved, onUpdate: render)
    if turn.state == .withdrawn {
        await render(turn)
    } else if turn.state == .needsResume {
        print("Resume from \(turn.lastSequence):\(turn.lastCursor)")
    }
    return turn
}
```

> **Platform note:** `URLSession.shared.bytes(for:)` is an Apple platform API
> (`iOS 15+` / `macOS 12+`) and does not exist on Linux; the `URLSession` snippet
> above was **not** compiled or run on iOS or macOS in this Linux verification pass.
> The runnable executable in `Sources/ReplyProfileExample/ReplyProfileExample.swift` exercises the
> same `readReply` growing-reply flow (14 nonblank lines including `import`) over
> byte chunks and compiles and runs on Linux.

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
3. **Numeric tokens.** Like JavaScript `Number.isSafeInteger`, exact-integer
   JSON numbers with `.0` or an exponent (such as `1.0` or `1e1`) are accepted
   within `1...9_007_199_254_740_991`, while fractions (`1.5`), booleans
   (`true`/`false`), and values `>= 2^53` are rejected. Overflowing numbers such
   as `1e400` in ignored extra fields parse as non-finite `.double` and do not
   fail the line.
