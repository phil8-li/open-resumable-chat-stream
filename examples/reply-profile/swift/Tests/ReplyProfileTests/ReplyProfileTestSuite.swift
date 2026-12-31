import Foundation
import ReplyProfile

/// Assertion error used by both the Swift Testing target and the standalone swiftc runner.
public struct TestFailure: Error, CustomStringConvertible {
    public let description: String
    public init(_ description: String) { self.description = description }
}

private func expect(_ condition: Bool, _ message: @autoclosure () -> String) throws {
    if !condition { throw TestFailure(message()) }
}

private func expectEqualUTF8(_ actual: String, _ expected: String, _ context: String) throws {
    let a = Array(actual.utf8)
    let e = Array(expected.utf8)
    if a != e {
        throw TestFailure("\(context): UTF-8 mismatch actual=\(a) (\"\(actual)\") expected=\(e) (\"\(expected)\")")
    }
}

private func expectEqual<T: Equatable>(_ actual: T, _ expected: T, _ context: String) throws {
    if actual != expected {
        throw TestFailure("\(context): actual=\(actual) expected=\(expected)")
    }
}

private func chunkStream(_ chunks: [[UInt8]]) -> AsyncStream<[UInt8]> {
    AsyncStream { continuation in
        for chunk in chunks {
            continuation.yield(chunk)
        }
        continuation.finish()
    }
}

private func singleByteStream(_ bytes: [UInt8]) -> AsyncStream<UInt8> {
    AsyncStream { continuation in
        for byte in bytes {
            continuation.yield(byte)
        }
        continuation.finish()
    }
}

private struct SimulatedTransportError: Error, Sendable {}

private func droppingStream(chunks: [[UInt8]], error: any Error & Sendable) -> AsyncThrowingStream<[UInt8], any Error> {
    AsyncThrowingStream { continuation in
        for chunk in chunks {
            continuation.yield(chunk)
        }
        continuation.finish(throwing: error)
    }
}

private final class UntouchedSequence: AsyncSequence, @unchecked Sendable {
    typealias Element = [UInt8]
    var touched = false

    struct AsyncIterator: AsyncIteratorProtocol {
        let owner: UntouchedSequence
        mutating func next() async throws -> [UInt8]? {
            owner.touched = true
            throw SimulatedTransportError()
        }
    }

    func makeAsyncIterator() -> AsyncIterator { AsyncIterator(owner: self) }
}

private actor UpdateRecorder {
    var items: [(Int64, Int64, ReplyState, [UInt8], String?, Int64?, ReplySurface?)] = []
    func record(_ turn: ReplyTurn) {
        items.append((turn.lastSequence, turn.lastCursor, turn.state, Array(turn.text.utf8), turn.status, turn.attempt, turn.surface))
    }
    func all() -> [(Int64, Int64, ReplyState, [UInt8], String?, Int64?, ReplySurface?)] { items }
}

private actor SuspendGate {
    private var entered = false
    private var released = false
    private var enterWaiter: CheckedContinuation<Void, Never>?
    private var releaseWaiter: CheckedContinuation<Void, Never>?

    func signalEnteredAndWaitRelease() async {
        entered = true
        enterWaiter?.resume()
        enterWaiter = nil
        if released { return }
        await withCheckedContinuation { cont in
            releaseWaiter = cont
        }
    }

    func waitUntilEntered() async {
        if entered { return }
        await withCheckedContinuation { cont in
            enterWaiter = cont
        }
    }

    func waitUntilReleased() async {
        if released { return }
        await withCheckedContinuation { cont in
            releaseWaiter = cont
        }
    }

    func release() {
        released = true
        releaseWaiter?.resume()
        releaseWaiter = nil
    }
}

private struct GatedChunkSequence: AsyncSequence, Sendable {
    typealias Element = [UInt8]
    let gate: SuspendGate
    let payload: [UInt8]?
    let throwErrorOnRelease: Bool

    struct AsyncIterator: AsyncIteratorProtocol {
        let gate: SuspendGate
        let payload: [UInt8]?
        let throwErrorOnRelease: Bool
        var sent = false

        mutating func next() async throws -> [UInt8]? {
            if sent { return nil }
            sent = true
            await gate.signalEnteredAndWaitRelease()
            if throwErrorOnRelease {
                throw SimulatedTransportError()
            }
            return payload
        }
    }

    func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(gate: gate, payload: payload, throwErrorOnRelease: throwErrorOnRelease)
    }
}

private struct GatedByteSequence: AsyncSequence, Sendable {
    typealias Element = UInt8
    let gate: SuspendGate
    let payload: [UInt8]

    struct AsyncIterator: AsyncIteratorProtocol {
        let gate: SuspendGate
        let payload: [UInt8]
        var index = 0

        mutating func next() async throws -> UInt8? {
            if index == 0 {
                await gate.signalEnteredAndWaitRelease()
            }
            guard index < payload.count else { return nil }
            let b = payload[index]
            index += 1
            return b
        }
    }

    func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(gate: gate, payload: payload)
    }
}

private actor TaskCancelBox {
    var task: Task<ReplyTurn, any Error>?
    func set(_ t: Task<ReplyTurn, any Error>) { task = t }
    func cancel() { task?.cancel() }
}

private struct CaseSpec {
    let name: String
    let resume: ReplyTurn?
    let stopped: Bool
    let bytes: [UInt8]
    let expectedState: ReplyState
    let expectedText: String
    let expectedSequence: Int64
    let expectedCursor: Int64
    let expectedSkipped: Int
}

private func loadSharedFixtures(from fixtureDir: URL) throws -> [CaseSpec] {
    let casesURL = fixtureDir.appendingPathComponent("cases.json")
    let casesBytes = Array(try Data(contentsOf: casesURL))
    let casesText = String(decoding: casesBytes, as: UTF8.self)
    guard case .object(let casesObj) = try StrictJSON.parse(casesText) else {
        throw TestFailure("cases.json must be an object")
    }

    let dirEntries = try FileManager.default.contentsOfDirectory(atPath: fixtureDir.path)
    let expectedNames = Set(casesObj.keys)
    let ndjsonNames = Set(dirEntries.filter { $0.hasSuffix(".ndjson") }.map { String($0.dropLast(7)) })
    let expectedJsonNames = Set(dirEntries.filter { $0.hasSuffix(".expected.json") }.map { String($0.dropLast(14)) })
    try expectEqual(ndjsonNames, expectedNames, "ndjson file set matches cases.json")
    try expectEqual(expectedJsonNames, expectedNames, "expected.json file set matches cases.json")

    var specs: [CaseSpec] = []
    for name in casesObj.keys.sorted() {
        guard case .object(let optObj) = casesObj[name] else {
            throw TestFailure("cases.json[\(name)] must be an object")
        }
        var stopped = false
        if case .bool(let flag) = optObj["stopped"] {
            stopped = flag
        }
        var resume: ReplyTurn? = nil
        if case .object(let resObj) = optObj["resume"] {
            var text = ""
            if case .string(let s) = resObj["text"] { text = s }
            var seq: Int64 = 0
            if case .integer(let n) = resObj["lastSequence"] { seq = n }
            var cur: Int64 = 0
            if case .integer(let n) = resObj["lastCursor"] { cur = n }
            var skipped = 0
            if case .integer(let n) = resObj["skipped"] { skipped = Int(n) }
            var status: String? = nil
            if case .string(let s) = resObj["status"] { status = s }
            var attempt: Int64? = nil
            if case .integer(let n) = resObj["attempt"] { attempt = n }
            var surface: ReplySurface? = nil
            if case .object(let sObj) = resObj["surface"],
               case .string(let sType) = sObj["type"],
               let surfaceType = SurfaceEventType(rawValue: sType),
               case .object(let sData) = sObj["data"] {
                surface = ReplySurface(type: surfaceType, data: sData)
            }
            resume = ReplyTurn(
                state: .needsResume,
                text: text,
                position: ReplyPosition(lastSequence: seq, lastCursor: cur),
                skipped: skipped,
                status: status,
                attempt: attempt,
                surface: surface
            )
        }

        let ndjsonBytes = Array(try Data(contentsOf: fixtureDir.appendingPathComponent("\(name).ndjson")))
        let expectedData = try Data(contentsOf: fixtureDir.appendingPathComponent("\(name).expected.json"))
        let expectedTextRaw = String(decoding: expectedData, as: UTF8.self)
        guard case .object(let expObj) = try StrictJSON.parse(expectedTextRaw),
              case .string(let stateRaw) = expObj["state"],
              let state = ReplyState(rawValue: stateRaw),
              case .string(let expText) = expObj["text"],
              case .integer(let expSeq) = expObj["lastSequence"],
              case .integer(let expCur) = expObj["lastCursor"],
              case .integer(let expSkip) = expObj["skipped"] else {
            throw TestFailure("Malformed expected json for \(name)")
        }
        specs.append(CaseSpec(
            name: name,
            resume: resume,
            stopped: stopped,
            bytes: ndjsonBytes,
            expectedState: state,
            expectedText: expText,
            expectedSequence: expSeq,
            expectedCursor: expCur,
            expectedSkipped: Int(expSkip)
        ))
    }
    return specs
}

private func assertTurnMatches(_ turn: ReplyTurn, _ spec: CaseSpec, _ context: String, exactSkipped: Bool = true) throws {
    try expectEqual(turn.state, spec.expectedState, "\(context) state")
    try expectEqualUTF8(turn.text, spec.expectedText, "\(context) text")
    try expectEqual(turn.lastSequence, spec.expectedSequence, "\(context) lastSequence")
    try expectEqual(turn.lastCursor, spec.expectedCursor, "\(context) lastCursor")
    if exactSkipped {
        try expectEqual(turn.skipped, spec.expectedSkipped, "\(context) skipped")
    } else {
        try expect(turn.skipped >= spec.expectedSkipped, "\(context) skipped \(turn.skipped) < \(spec.expectedSkipped)")
    }
    if turn.state == .withdrawn {
        try expectEqualUTF8(turn.message ?? "", replyWithdrawnMessage, "\(context) withdrawn message")
        try expectEqualUTF8(turn.action ?? "", replyWithdrawnAction, "\(context) withdrawn action")
        try expect(turn.status == nil, "\(context) withdrawn status must be nil")
        try expect(turn.attempt == nil, "\(context) withdrawn attempt must be nil")
        try expect(turn.surface == nil, "\(context) withdrawn surface must be nil")
    }
}

public struct VerificationReport: Sendable {
    public let fixtureCount: Int
    public let everyByteSplitCount: Int
    public let everyByteTruncateResumeCount: Int
    public let randomMultiCutCount: Int
    public let randomMultiCutMillis: Int
}

public enum ReplyProfileTestSuite {
    /// Resolves `examples/reply-profile/` relative to this source file (`../../`).
    public static func defaultFixtureDirectory() -> URL {
        URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent() // ReplyProfileTests
            .deletingLastPathComponent() // Tests
            .deletingLastPathComponent() // swift
            .deletingLastPathComponent() // reply-profile
    }

    public static func testSharedFixtures(fixtureDir: URL = defaultFixtureDirectory()) async throws -> Int {
        let specs = try loadSharedFixtures(from: fixtureDir)
        try expect(specs.count >= 19, "Expected at least 19 shared fixtures, got \(specs.count)")
        for spec in specs {
            let chunkTurn = try await readReply(
                from: chunkStream([spec.bytes]),
                resume: spec.resume,
                stopped: spec.stopped
            )
            try assertTurnMatches(chunkTurn, spec, "chunk \(spec.name)")

            let byteTurn = try await readReply(
                from: singleByteStream(spec.bytes),
                resume: spec.resume,
                stopped: spec.stopped
            )
            try assertTurnMatches(byteTurn, spec, "single-byte \(spec.name)")
        }
        return specs.count
    }

    public static func testCutAnywhereEveryByte(
        fixtureDir: URL = defaultFixtureDirectory()
    ) async throws -> (splits: Int, truncateResumes: Int) {
        let specs = try loadSharedFixtures(from: fixtureDir)
        var splits = 0
        var truncateResumes = 0

        for spec in specs {
            let n = spec.bytes.count
            // (a) Split into two chunks at every byte offset 0...n
            for cut in 0...n {
                let left = Array(spec.bytes[0..<cut])
                let right = Array(spec.bytes[cut..<n])
                let turn = try await readReply(
                    from: chunkStream([left, right]),
                    resume: spec.resume,
                    stopped: spec.stopped
                )
                try assertTurnMatches(turn, spec, "split \(spec.name)@\(cut)")
                splits += 1
            }

            // (b) Truncate at every byte offset 0...n, then resume with overlapping full bytes
            for cut in 0...n {
                let prefix = Array(spec.bytes[0..<cut])
                let partial = try await readReply(
                    from: chunkStream([prefix]),
                    resume: spec.resume,
                    stopped: false
                )
                let resumed = try await readReply(
                    from: chunkStream([spec.bytes]),
                    resume: partial,
                    stopped: spec.stopped
                )
                try assertTurnMatches(resumed, spec, "truncate-resume \(spec.name)@\(cut)", exactSkipped: false)
                truncateResumes += 1
            }
        }
        return (splits, truncateResumes)
    }

    public static func testRandomMultiCuts(
        count: Int = 100_000,
        fixtureDir: URL = defaultFixtureDirectory()
    ) async throws -> (count: Int, millis: Int) {
        let specs = try loadSharedFixtures(from: fixtureDir)
        var rng: UInt64 = 0x517CC1B727220A95
        func nextUInt64() -> UInt64 {
            rng &+= 0x9E3779B97F4A7C15
            var z = rng
            z = (z ^ (z >> 30)) &* 0xBF58476D1CE4E5B9
            z = (z ^ (z >> 27)) &* 0x94D049BB133111EB
            return z ^ (z >> 31)
        }

        let start = Date()
        for iteration in 0..<count {
            let spec = specs[Int(nextUInt64() % UInt64(specs.count))]
            let n = spec.bytes.count
            let cutCount = 1 + Int(nextUInt64() % 9)
            var cuts: [Int] = [0, n]
            cuts.reserveCapacity(cutCount + 2)
            for _ in 0..<cutCount {
                cuts.append(Int(nextUInt64() % UInt64(n + 1)))
            }
            cuts.sort()

            var chunks: [[UInt8]] = []
            chunks.reserveCapacity(cuts.count - 1)
            for idx in 0..<(cuts.count - 1) {
                chunks.append(Array(spec.bytes[cuts[idx]..<cuts[idx + 1]]))
            }

            let turn = try await readReply(
                from: chunkStream(chunks),
                resume: spec.resume,
                stopped: spec.stopped
            )
            try assertTurnMatches(turn, spec, "random-cut #\(iteration) \(spec.name)")
        }
        let elapsedMs = Int(Date().timeIntervalSince(start) * 1000.0)
        return (count, elapsedMs)
    }

    public static func testUnknownVsGapAndProtocolRules() async throws {
        // 1. Unknown events: skipped by replyEvents, position advances, skipped increments.
        // 2. Unknown extra fields on known events: ignored, position advances, skipped unchanged.
        let unknownAndExtra =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Hi\",\"extraField\":123}\n" +
            "{\"type\":\"palette\",\"sequence\":2,\"cursor\":20,\"colors\":[\"blue\"]}\n" +
            "{\"type\":\"done\",\"sequence\":3,\"cursor\":30,\"data\":{\"text\":\"Hi!\",\"unused\":true}}\n"
        let tracker = ReplyStreamState()
        var events: [ReplyEvent] = []
        for try await event in replyEvents(from: chunkStream([Array(unknownAndExtra.utf8)]), tracker: tracker) {
            events.append(event)
        }
        try expectEqual(events.count, 2, "unknown event skipped, 2 known events yielded")
        try expectEqual(events[0], ReplyEvent(sequence: 1, cursor: 10, kind: .text(delta: "Hi")), "event 0")
        try expectEqual(events[1], ReplyEvent(sequence: 3, cursor: 30, kind: .done(text: "Hi!")), "event 1")
        try expectEqual(tracker.position, ReplyPosition(lastSequence: 3, lastCursor: 30), "tracker position")
        try expectEqual(tracker.skipped, 1, "only unknown event increments skipped, not extra fields")

        // 3. Bad optional fields: skipped, position advances, skipped increments, earlier valid values preserved.
        let badOpt =
            "{\"type\":\"attempt\",\"sequence\":1,\"cursor\":10,\"attempt\":1}\n" +
            "{\"type\":\"attempt\",\"sequence\":2,\"cursor\":20,\"attempt\":\"two\"}\n" +
            "{\"type\":\"attempt\",\"sequence\":3,\"cursor\":30,\"attempt\":true}\n" +
            "{\"type\":\"surface.started\",\"sequence\":4,\"cursor\":40,\"data\":{\"title\":\"Sky\"}}\n" +
            "{\"type\":\"surface.updated\",\"sequence\":5,\"cursor\":50,\"data\":[]}\n" +
            "{\"type\":\"text\",\"sequence\":6,\"cursor\":60,\"delta\":\"Clear\"}\n"
        let optTurn = try await readReply(from: chunkStream([Array(badOpt.utf8)]))
        try expectEqual(optTurn.state, .needsResume, "bad-opt state")
        try expectEqual(optTurn.lastSequence, 6, "bad-opt seq")
        try expectEqual(optTurn.lastCursor, 60, "bad-opt cursor")
        try expectEqual(optTurn.skipped, 3, "bad-opt skipped")
        try expectEqual(optTurn.attempt, 1, "earlier valid attempt preserved")
        try expectEqual(optTurn.surface?.type, .started, "earlier valid surface preserved")

        // 4. Sequence gap on replyEvents throws ReplyError.sequenceGap WITHOUT advancing position or skipped;
        //    on readReply catches it and returns .needsResume.
        let unknownThenGap =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"First \"}\n" +
            "{\"type\":\"palette\",\"sequence\":2,\"cursor\":20,\"colors\":[\"blue\"]}\n" +
            "{\"type\":\"done\",\"sequence\":4,\"cursor\":40,\"data\":{\"text\":\"First second.\"}}\n"
        let gapTracker = ReplyStreamState()
        var gapCaught: ReplyError? = nil
        var yieldedBeforeGap: [ReplyEvent] = []
        do {
            for try await event in replyEvents(from: chunkStream([Array(unknownThenGap.utf8)]), tracker: gapTracker) {
                yieldedBeforeGap.append(event)
            }
        } catch let err as ReplyError {
            gapCaught = err
        }
        try expectEqual(yieldedBeforeGap.count, 1, "yielded seq 1 before gap")
        try expectEqual(
            gapCaught,
            .sequenceGap(expected: 3, received: 4, position: ReplyPosition(lastSequence: 2, lastCursor: 20), skipped: 1),
            "unknown-then-gap error"
        )
        try expectEqual(gapTracker.position, ReplyPosition(lastSequence: 2, lastCursor: 20), "gap must not advance position")
        try expectEqual(gapTracker.skipped, 1, "gap must not increment skipped")

        let gapTurn = try await readReply(from: chunkStream([Array(unknownThenGap.utf8)]))
        try expectEqual(gapTurn.state, .needsResume, "readReply gap state")
        try expectEqualUTF8(gapTurn.text, "First ", "readReply gap text")
        try expectEqual(gapTurn.position, ReplyPosition(lastSequence: 2, lastCursor: 20), "readReply gap position")
        try expectEqual(gapTurn.skipped, 1, "readReply gap skipped")

        // Gap still returns .needsResume even when stopped == true.
        let gapStoppedTurn = try await readReply(from: chunkStream([Array(unknownThenGap.utf8)]), stopped: true)
        try expectEqual(gapStoppedTurn.state, .needsResume, "gap with stopped=true still returns needsResume")

        // skipped saturates at Int.max without trapping on repeat or unknown events.
        let satPayload = Array(
            ("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"A\"}\n" +
             "{\"type\":\"palette\",\"sequence\":2,\"cursor\":20}\n" +
             "{\"type\":\"done\",\"sequence\":3,\"cursor\":30,\"data\":{\"text\":\"Ok\"}}\n").utf8
        )
        let satResume = ReplyTurn(
            state: .needsResume,
            text: "A",
            position: ReplyPosition(lastSequence: 1, lastCursor: 10),
            skipped: Int.max
        )
        let satTurn = try await readReply(from: chunkStream([satPayload]), resume: satResume)
        try expectEqual(satTurn.state, .complete, "Int.max skipped completes without trap")
        try expectEqual(satTurn.skipped, Int.max, "Int.max skipped saturates")

        let satTracker = ReplyStreamState()
        for try await _ in replyEvents(
            from: chunkStream([satPayload]),
            startingAt: ReplyPosition(lastSequence: 1, lastCursor: 10),
            initialSkipped: Int.max,
            tracker: satTracker
        ) {}
        try expectEqual(satTracker.skipped, Int.max, "replyEvents Int.max skipped saturates")

        // 5. Unknown event or withdrawal arriving over a gap is STILL a gap!
        let withdrawOverGap =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Draft\"}\n" +
            "{\"type\":\"error\",\"sequence\":3,\"cursor\":30,\"error\":\"Removed\",\"code\":\"reply-withdrawn\"}\n"
        let wgTurn = try await readReply(from: chunkStream([Array(withdrawOverGap.utf8)]))
        try expectEqual(wgTurn.state, .needsResume, "withdrawal over gap is gap")
        try expectEqualUTF8(wgTurn.text, "Draft", "draft kept on gap")
        try expectEqual(wgTurn.position, ReplyPosition(lastSequence: 1, lastCursor: 10), "position kept on gap")
        try expectEqual(wgTurn.skipped, 0, "skipped kept on gap")

        let unknownOverGap =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Draft\"}\n" +
            "{\"type\":\"palette\",\"sequence\":3,\"cursor\":30}\n"
        let ugTurn = try await readReply(from: chunkStream([Array(unknownOverGap.utf8)]))
        try expectEqual(ugTurn.state, .needsResume, "unknown over gap is gap")
        try expectEqual(ugTurn.position, ReplyPosition(lastSequence: 1, lastCursor: 10), "unknown over gap pos")
        try expectEqual(ugTurn.skipped, 0, "unknown over gap skipped")

        // 6. Duplicate ignored WITHOUT cursor check or type-field validation.
        let dupBroken =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"A\"}\n" +
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":1,\"delta\":12345}\n" +
            "{\"type\":\"done\",\"sequence\":2,\"cursor\":20,\"data\":{\"text\":\"A!\"}}\n"
        let dupTurn = try await readReply(from: chunkStream([Array(dupBroken.utf8)]))
        try expectEqual(dupTurn.state, .complete, "dup broken state")
        try expectEqualUTF8(dupTurn.text, "A!", "dup broken text")
        try expectEqual(dupTurn.skipped, 1, "dup broken skipped")

        // 7. Cursor monotonicity checked BEFORE gap: both faults -> cursorDidNotAdvance, not needsResume!
        let cursorAndGap =
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"A\"}\n" +
            "{\"type\":\"text\",\"sequence\":4,\"cursor\":10,\"delta\":\"B\"}\n"
        let curTracker = ReplyStreamState()
        var curErr: ReplyError? = nil
        do {
            for try await _ in replyEvents(from: chunkStream([Array(cursorAndGap.utf8)]), tracker: curTracker) {}
        } catch let err as ReplyError {
            curErr = err
        }
        try expectEqual(curErr, .cursorDidNotAdvance(lastCursor: 10, received: 10), "cursor before gap")
        try expectEqual(curTracker.position, ReplyPosition(lastSequence: 1, lastCursor: 10), "cursor err leaves pos")
        try expectEqual(curTracker.skipped, 0, "cursor err leaves skipped")

        var readCurErr: ReplyError? = nil
        do {
            _ = try await readReply(from: chunkStream([Array(cursorAndGap.utf8)]))
        } catch let err as ReplyError {
            readCurErr = err
        }
        try expectEqual(readCurErr, .cursorDidNotAdvance(lastCursor: 10, received: 10), "readReply throws cursor err")

        // 8. Atomic rejection of bad required fields without mutating tracker position or skipped.
        let badRequiredPayloads = [
            "{\"type\":\"status\",\"sequence\":2,\"cursor\":20,\"text\":false}",
            "{\"type\":\"text\",\"sequence\":2,\"cursor\":20}",
            "{\"type\":\"done\",\"sequence\":2,\"cursor\":20,\"data\":{\"text\":1}}",
            "{\"type\":\"done\",\"sequence\":2,\"cursor\":20,\"data\":[]}",
            "{\"type\":\"error\",\"sequence\":2,\"cursor\":20,\"error\":null}",
            "{\"type\":\"error\",\"sequence\":2,\"cursor\":20,\"error\":\"Failed\",\"code\":1}",
            "{\"type\":\"error\",\"sequence\":2,\"cursor\":20,\"error\":\"Failed\",\"code\":null}",
            "{\"type\":\"\",\"sequence\":2,\"cursor\":20}",
            "{\"type\":\"text\",\"sequence\":0,\"cursor\":20,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":1.5,\"cursor\":20,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":true,\"cursor\":20,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":false,\"cursor\":20,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":2,\"cursor\":true,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":2,\"cursor\":9007199254740992,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":9007199254740992,\"cursor\":20,\"delta\":\"x\"}",
            "{\"type\":\"text\",\"sequence\":2,\"cursor\":99999999999999999999,\"delta\":\"x\"}",
        ]
        let prefixLine = "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"A\"}\n"
        for bad in badRequiredPayloads {
            let payload = Array((prefixLine + bad + "\n").utf8)
            let t = ReplyStreamState()
            var threwInvalidLine = false
            do {
                for try await _ in replyEvents(from: chunkStream([payload]), tracker: t) {}
            } catch ReplyError.invalidLine {
                threwInvalidLine = true
            }
            try expect(threwInvalidLine, "Expected invalidLine for: \(bad)")
            try expectEqual(t.position, ReplyPosition(lastSequence: 1, lastCursor: 10), "atomic pos for: \(bad)")
            try expectEqual(t.skipped, 0, "atomic skipped for: \(bad)")
        }
    }

    public static func testStrictJSONAndUTF8EdgeCases() async throws {
        // Exact float/exponent integers (1.0, 1e1) and huge ignored number (1e400).
        let expLine = "{\"type\":\"done\",\"sequence\":1.0,\"cursor\":1e1,\"extra\":1e400,\"data\":{\"text\":\"ok\"}}\n"
        let expTurn = try await readReply(from: chunkStream([Array(expLine.utf8)]))
        try expectEqual(expTurn.state, .complete, "1.0/1e1/1e400 state")
        try expectEqual(expTurn.lastSequence, 1, "1.0 seq")
        try expectEqual(expTurn.lastCursor, 10, "1e1 cursor")
        try expectEqualUTF8(expTurn.text, "ok", "1.0/1e1 text")

        // Duplicate object keys: last wins (never traps).
        let dupKey = "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"old\",\"delta\":\"new\"}\n"
        let dupKeyTurn = try await readReply(from: chunkStream([Array(dupKey.utf8)]))
        try expectEqualUTF8(dupKeyTurn.text, "new", "duplicate key last wins")

        // Valid UTF-16 surrogate pair in \uXXXX decodes to 4-byte emoji.
        let paired = "{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"\\uD83C\\uDF0A\"}}\n"
        let pairedTurn = try await readReply(from: chunkStream([Array(paired.utf8)]))
        try expectEqualUTF8(pairedTurn.text, "🌊", "surrogate pair decodes to wave emoji")

        // Lone surrogates MUST throw invalidJSON (never write U+FFFD). Known JS/Swift difference.
        for badSurrogate in [
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"\\ud83c\"}\n",
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"\\udf0a\"}\n",
            "{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"\\ud83cabc\"}\n",
        ] {
            var threwJSON = false
            do {
                _ = try await readReply(from: chunkStream([Array(badSurrogate.utf8)]))
            } catch ReplyError.invalidJSON {
                threwJSON = true
            }
            try expect(threwJSON, "Expected invalidJSON for lone surrogate: \(badSurrogate)")
        }

        // Unescaped control character in JSON string throws invalidJSON.
        let ctrlBytes: [UInt8] = Array("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"a".utf8)
            + [0x01] + Array("b\"}\n".utf8)
        var threwCtrl = false
        do {
            _ = try await readReply(from: chunkStream([ctrlBytes]))
        } catch ReplyError.invalidJSON {
            threwCtrl = true
        }
        try expect(threwCtrl, "Expected invalidJSON for unescaped control byte")

        // Deep nesting beyond maxDepth throws invalidJSON cleanly.
        let deep = String(repeating: "[", count: StrictJSON.defaultMaxDepth + 2)
            + String(repeating: "]", count: StrictJSON.defaultMaxDepth + 2)
        var threwDepth = false
        do {
            _ = try StrictJSON.parse(deep)
        } catch ReplyError.invalidJSON {
            threwDepth = true
        }
        try expect(threwDepth, "Expected invalidJSON for excessive nesting depth")

        // Composed vs decomposed UTF-8 bytes preserved strictly in string values;
        // Swift Dictionary keys follow Unicode canonical equivalence (documented Swift/JS difference).
        guard case .object(let canonObj) = try StrictJSON.parse("{\"\\u00e9\":1,\"e\\u0301\":2}") else {
            throw TestFailure("expected object for canonical key test")
        }
        try expectEqual(canonObj.count, 1, "Swift String keys collapse canonically equivalent forms")
        try expectEqual(canonObj["\u{00E9}"], .integer(2), "last value wins for canonically equivalent key")

        let composed = "{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"caf\\u00e9\"}}\n"
        let decomposed = "{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"cafe\\u0301\"}}\n"
        let t1 = try await readReply(from: chunkStream([Array(composed.utf8)]))
        let t2 = try await readReply(from: chunkStream([Array(decomposed.utf8)]))
        try expect(Array(t1.text.utf8) != Array(t2.text.utf8), "Composed and decomposed UTF-8 bytes must stay distinct")
        try expectEqual(Array(t1.text.utf8), [0x63, 0x61, 0x66, 0xC3, 0xA9], "composed café bytes")
        try expectEqual(Array(t2.text.utf8), [0x63, 0x61, 0x66, 0x65, 0xCC, 0x81], "decomposed café bytes")

        // Invalid UTF-8 byte sequences on complete lines throw invalidUTF8.
        let invalidUTF8Lines: [[UInt8]] = [
            [0xFF, 0xFE, 0x0A],
            [0xC0, 0xAF, 0x0A],             // overlong '/'
            [0xED, 0xA0, 0x80, 0x0A],       // UTF-8 encoded surrogate U+D800
            [0xF0, 0x9F, 0x0A],             // truncated 4-byte emoji before LF
        ]
        for bad in invalidUTF8Lines {
            var threwUTF8 = false
            do {
                _ = try await readReply(from: chunkStream([bad]))
            } catch ReplyError.invalidUTF8 {
                threwUTF8 = true
            }
            try expect(threwUTF8, "Expected invalidUTF8 for bytes \(bad)")
        }

        // Half an emoji at EOF (no LF) is discarded cleanly as needsResume, NOT invalidUTF8!
        let halfEmojiEOF: [UInt8] = Array("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Hi\"}\n{\"type\":\"text\",\"sequence\":2,\"cursor\":20,\"delta\":\"".utf8) + [0xF0, 0x9F]
        let halfTurn = try await readReply(from: chunkStream([halfEmojiEOF]))
        try expectEqual(halfTurn.state, .needsResume, "half emoji at EOF state")
        try expectEqualUTF8(halfTurn.text, "Hi", "half emoji at EOF text")
        try expectEqual(halfTurn.lastSequence, 1, "half emoji at EOF seq")

        // Single BOM per line stripped; double BOM rejected; NBSP is not blank.
        let oneBom: [UInt8] = [0xEF, 0xBB, 0xBF]
            + Array("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"A\"}\n".utf8)
            + [0xEF, 0xBB, 0xBF]
            + Array("{\"type\":\"done\",\"sequence\":2,\"cursor\":20,\"data\":{\"text\":\"BOM ok\"}}\n".utf8)
        let bomTurn = try await readReply(from: chunkStream([oneBom]))
        try expectEqualUTF8(bomTurn.text, "BOM ok", "single BOM per line stripped")

        let twoBom: [UInt8] = [0xEF, 0xBB, 0xBF, 0xEF, 0xBB, 0xBF]
            + Array("{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"no\"}}\n".utf8)
        var threwDoubleBom = false
        do {
            _ = try await readReply(from: chunkStream([twoBom]))
        } catch ReplyError.invalidJSON {
            threwDoubleBom = true
        }
        try expect(threwDoubleBom, "double BOM must throw invalidJSON")

        let nbspLine: [UInt8] = [0xC2, 0xA0, 0x0A]
        var threwNbsp = false
        do {
            _ = try await readReply(from: chunkStream([nbspLine]))
        } catch ReplyError.invalidJSON {
            threwNbsp = true
        }
        try expect(threwNbsp, "NBSP is not blank and must throw invalidJSON")

        // maxLineBytes exact boundary (limit passes; limit + 1 fails both with LF and with no LF).
        let exactBytes = Array("{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"ok\"}}\n".utf8)
        let limit = exactBytes.count - 1
        let okLimit = try await readReply(from: chunkStream([exactBytes]), maxLineBytes: limit)
        try expectEqual(okLimit.state, .complete, "exact maxLineBytes succeeds")

        var threwLF = false
        do {
            _ = try await readReply(from: chunkStream([exactBytes]), maxLineBytes: limit - 1)
        } catch ReplyError.lineTooLong(let reported) {
            threwLF = (reported == limit - 1)
        }
        try expect(threwLF, "maxLineBytes + 1 with LF must throw lineTooLong")

        var threwNoLF = false
        do {
            _ = try await readReply(
                from: chunkStream([Array(repeating: 0x20, count: limit + 1)]),
                maxLineBytes: limit
            )
        } catch ReplyError.lineTooLong(let reported) {
            threwNoLF = (reported == limit)
        }
        try expect(threwNoLF, "maxLineBytes + 1 without LF must throw lineTooLong")

        // Post-terminal trailing bad UTF-8 and oversized line in the SAME chunk are never decoded.
        let donePlusGarbage = Array("{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"Stop here\"}}\n".utf8)
            + [0xFF, 0xFE, 0x80] + Array(repeating: 0x41, count: 1000) + [0x0A]
        let shortCircuit = try await readReply(from: chunkStream([donePlusGarbage]), maxLineBytes: 120)
        try expectEqual(shortCircuit.state, .complete, "post-terminal short-circuit state")
        try expectEqualUTF8(shortCircuit.text, "Stop here", "post-terminal short-circuit text")

        // Verify replyEvents (chunked AND single-byte) also stops immediately after terminal event.
        var layerAChunkEvents: [ReplyEvent] = []
        for try await event in replyEvents(from: chunkStream([donePlusGarbage]), maxLineBytes: 120) {
            layerAChunkEvents.append(event)
        }
        try expectEqual(layerAChunkEvents.count, 1, "replyEvents chunked stops at terminal")
        var layerAByteEvents: [ReplyEvent] = []
        for try await event in replyEvents(from: singleByteStream(donePlusGarbage), maxLineBytes: 120) {
            layerAByteEvents.append(event)
        }
        try expectEqual(layerAByteEvents.count, 1, "replyEvents single-byte stops at terminal")

        // Saved terminal turn returns immediately without touching source.
        let untouched = UntouchedSequence()
        let returned = try await readReply(from: untouched, resume: shortCircuit)
        try expectEqual(returned, shortCircuit, "saved terminal returns unchanged")
        try expect(!untouched.touched, "saved terminal must not touch source")
    }

    public static func testPullBasedNoRunAheadWithdrawalTransportAndCancellation() async throws {
        // 1. Slow onUpdate with many events in ONE chunk: position & text MUST match at every update!
        var lines = ""
        for i in 1...15 {
            lines += "{\"type\":\"text\",\"sequence\":\(i),\"cursor\":\(i * 10),\"delta\":\"\(i),\"}\n"
        }
        lines += "{\"type\":\"done\",\"sequence\":16,\"cursor\":160,\"data\":{\"text\":\"final\"}}\n"
        let singleBigChunk = Array(lines.utf8)

        let recorder = UpdateRecorder()
        let turn = try await readReply(from: chunkStream([singleBigChunk])) { update in
            try? await Task.sleep(nanoseconds: 1_000_000) // 1 ms slow UI render
            await recorder.record(update)
        }
        try expectEqual(turn.state, .complete, "slow onUpdate final state")
        let updates = await recorder.all()
        try expectEqual(updates.count, 16, "slow onUpdate count")
        var expectedPrefix = ""
        for i in 1...15 {
            expectedPrefix += "\(i),"
            let (seq, cur, state, textBytes, _, _, _) = updates[i - 1]
            try expectEqual(seq, Int64(i), "update \(i) seq")
            try expectEqual(cur, Int64(i * 10), "update \(i) cursor")
            try expectEqual(state, .needsResume, "update \(i) in-flight state")
            try expectEqual(textBytes, Array(expectedPrefix.utf8), "update \(i) exact matching text")
        }
        try expectEqual(updates[15].0, 16, "final update seq")
        try expectEqual(updates[15].2, .complete, "final update state")
        try expectEqual(updates[15].3, Array("final".utf8), "final update text")

        // Verify pull-based replyEvents tracker NEVER runs ahead of consumer iteration.
        let pullTracker = ReplyStreamState()
        var seenCount = 0
        for try await event in replyEvents(from: chunkStream([singleBigChunk]), tracker: pullTracker) {
            try await Task.sleep(nanoseconds: 500_000)
            try expectEqual(pullTracker.position, event.position, "pull tracker matches yielded event exactly")
            seenCount += 1
        }
        try expectEqual(seenCount, 16, "pull stream yielded all 16 events")

        // 2. Withdrawal passes scrubbed turn to onUpdate and clears every field.
        let withdrawalBytes = Array(
            ("{\"type\":\"status\",\"sequence\":1,\"cursor\":10,\"text\":\"Working\"}\n" +
             "{\"type\":\"attempt\",\"sequence\":2,\"cursor\":20,\"attempt\":1}\n" +
             "{\"type\":\"surface.started\",\"sequence\":3,\"cursor\":30,\"data\":{\"title\":\"Card\"}}\n" +
             "{\"type\":\"text\",\"sequence\":4,\"cursor\":40,\"delta\":\"Secret draft\"}\n" +
             "{\"type\":\"error\",\"sequence\":5,\"cursor\":50,\"error\":\"Removed\",\"code\":\"reply-withdrawn\"}\n").utf8
        )
        let wRec = UpdateRecorder()
        let wTurn = try await readReply(from: chunkStream([withdrawalBytes])) { u in
            await wRec.record(u)
        }
        try expectEqual(wTurn.state, .withdrawn, "withdrawn state")
        try expectEqualUTF8(wTurn.text, "", "withdrawn empty text")
        try expect(wTurn.status == nil && wTurn.attempt == nil && wTurn.surface == nil, "withdrawn scrubbed")
        let wUpdates = await wRec.all()
        guard let lastW = wUpdates.last else { throw TestFailure("missing withdrawal onUpdate") }
        try expectEqual(lastW.2, .withdrawn, "withdrawal onUpdate state")
        try expectEqual(lastW.3, [], "withdrawal onUpdate empty text")
        try expect(lastW.4 == nil && lastW.5 == nil && lastW.6 == nil, "withdrawal onUpdate scrubbed optional fields")

        // 3. Transport/source error (dropped connection) returns .needsResume (or .unfinished when stopped).
        let dropChunks = [
            Array("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Part 1\"}\n{\"type\":\"text\",\"sequence\":2".utf8)
        ]
        let dropped = try await readReply(
            from: droppingStream(chunks: dropChunks, error: SimulatedTransportError())
        )
        try expectEqual(dropped.state, .needsResume, "transport drop returns needsResume")
        try expectEqualUTF8(dropped.text, "Part 1", "transport drop keeps complete lines")
        try expectEqual(dropped.position, ReplyPosition(lastSequence: 1, lastCursor: 10), "transport drop position")

        let droppedStopped = try await readReply(
            from: droppingStream(chunks: dropChunks, error: SimulatedTransportError()),
            stopped: true
        )
        try expectEqual(droppedStopped.state, .unfinished, "transport drop with stopped=true returns unfinished")
        try expectEqualUTF8(droppedStopped.text, "Part 1", "stopped drop text")

        // replyEvents propagates the transport error directly to Layer A callers.
        var layerAThrewTransport = false
        do {
            for try await _ in replyEvents(from: droppingStream(chunks: dropChunks, error: SimulatedTransportError())) {}
        } catch is SimulatedTransportError {
            layerAThrewTransport = true
        }
        try expect(layerAThrewTransport, "replyEvents propagates transport error")

        // 4. Deterministic two-iterator concurrent consumer guard on replyEvents (chunked & single-byte).
        let doneBytes = Array("{\"type\":\"done\",\"sequence\":1,\"cursor\":10,\"data\":{\"text\":\"ok\"}}\n".utf8)
        let chunkGate = SuspendGate()
        let sharedChunkEvents = replyEvents(
            from: GatedChunkSequence(gate: chunkGate, payload: doneBytes, throwErrorOnRelease: false)
        )
        var cIter1 = sharedChunkEvents.makeAsyncIterator()
        var cIter2 = sharedChunkEvents.makeAsyncIterator()
        let firstChunkPull = Task<ReplyEvent?, any Error> {
            try await cIter1.next()
        }
        await chunkGate.waitUntilEntered()
        var chunkConcurrentThrew = false
        do {
            _ = try await cIter2.next()
        } catch ReplyError.concurrentConsumer {
            chunkConcurrentThrew = true
        }
        try expect(chunkConcurrentThrew, "overlapping chunk iterator pull must throw concurrentConsumer")
        await chunkGate.release()
        let firstChunkEvent = try await firstChunkPull.value
        try expectEqual(firstChunkEvent, ReplyEvent(sequence: 1, cursor: 10, kind: .done(text: "ok")), "first chunk pull completes cleanly")

        let byteGate = SuspendGate()
        let sharedByteEvents = replyEvents(
            from: GatedByteSequence(gate: byteGate, payload: doneBytes)
        )
        var bIter1 = sharedByteEvents.makeAsyncIterator()
        var bIter2 = sharedByteEvents.makeAsyncIterator()
        let firstBytePull = Task<ReplyEvent?, any Error> {
            try await bIter1.next()
        }
        await byteGate.waitUntilEntered()
        var byteConcurrentThrew = false
        do {
            _ = try await bIter2.next()
        } catch ReplyError.concurrentConsumer {
            byteConcurrentThrew = true
        }
        try expect(byteConcurrentThrew, "overlapping byte iterator pull must throw concurrentConsumer")
        await byteGate.release()
        let firstByteEvent = try await firstBytePull.value
        try expectEqual(firstByteEvent, ReplyEvent(sequence: 1, cursor: 10, kind: .done(text: "ok")), "first byte pull completes cleanly")

        // 5. Deterministic task cancellation tests (NEVER reports .complete or masks cancellation as .needsResume).
        // (a) Task ALREADY cancelled before entering readReply on a complete buffer.
        let preCancelGate = SuspendGate()
        let preCancelled = Task<ReplyTurn, any Error> {
            await preCancelGate.signalEnteredAndWaitRelease()
            return try await readReply(from: chunkStream([doneBytes]))
        }
        await preCancelGate.waitUntilEntered()
        preCancelled.cancel()
        await preCancelGate.release()
        var threwPreCancel = false
        do {
            let result = try await preCancelled.value
            throw TestFailure("Pre-cancelled readReply returned \(result.state) instead of throwing CancellationError")
        } catch is CancellationError {
            threwPreCancel = true
        }
        try expect(threwPreCancel, "Pre-cancelled readReply must throw CancellationError")

        // (b) Cancelled while suspended in iterator.next() when source returns nil (as AsyncStream does on cancel).
        let nilCancelGate = SuspendGate()
        let nilCancelTask = Task<ReplyTurn, any Error> {
            try await readReply(from: GatedChunkSequence(gate: nilCancelGate, payload: nil, throwErrorOnRelease: false))
        }
        await nilCancelGate.waitUntilEntered()
        nilCancelTask.cancel()
        await nilCancelGate.release()
        var threwNilCancel = false
        do {
            let result = try await nilCancelTask.value
            throw TestFailure("Cancelled nil-return readReply returned \(result.state) instead of throwing CancellationError")
        } catch is CancellationError {
            threwNilCancel = true
        }
        try expect(threwNilCancel, "Cancelled nil-return readReply must throw CancellationError")

        // (c) Cancelled while suspended in iterator.next() when source throws a transport error.
        let errCancelGate = SuspendGate()
        let errCancelTask = Task<ReplyTurn, any Error> {
            try await readReply(from: GatedChunkSequence(gate: errCancelGate, payload: doneBytes, throwErrorOnRelease: true))
        }
        await errCancelGate.waitUntilEntered()
        errCancelTask.cancel()
        await errCancelGate.release()
        var threwErrCancel = false
        do {
            let result = try await errCancelTask.value
            throw TestFailure("Cancelled transport-error readReply returned \(result.state) instead of throwing CancellationError")
        } catch is CancellationError {
            threwErrCancel = true
        }
        try expect(threwErrCancel, "Cancelled transport-error readReply must throw CancellationError")

        // (d) Cancelled INSIDE non-terminal onUpdate before done -> throws CancellationError, never returns .complete.
        let midBox = TaskCancelBox()
        let midReady = SuspendGate()
        let midThenDone = Array(
            ("{\"type\":\"text\",\"sequence\":1,\"cursor\":10,\"delta\":\"Part\"}\n" +
             "{\"type\":\"done\",\"sequence\":2,\"cursor\":20,\"data\":{\"text\":\"Finished\"}}\n").utf8
        )
        let midCancelTask = Task<ReplyTurn, any Error> {
            await midReady.waitUntilReleased()
            return try await readReply(from: chunkStream([midThenDone])) { update in
                if update.lastSequence == 1 {
                    await midBox.cancel()
                }
            }
        }
        await midBox.set(midCancelTask)
        await midReady.release()
        var threwMidCancel = false
        do {
            let result = try await midCancelTask.value
            throw TestFailure("readReply cancelled in non-terminal onUpdate returned \(result.state)")
        } catch is CancellationError {
            threwMidCancel = true
        }
        try expect(threwMidCancel, "readReply cancelled before terminal line must throw CancellationError")

        // (e) Cancelled INSIDE terminal .done onUpdate -> terminal line was already applied, so .complete is returned.
        let doneBox = TaskCancelBox()
        let doneReady = SuspendGate()
        let doneCancelTask = Task<ReplyTurn, any Error> {
            await doneReady.waitUntilReleased()
            return try await readReply(from: chunkStream([doneBytes])) { update in
                if update.state == .complete {
                    await doneBox.cancel()
                }
            }
        }
        await doneBox.set(doneCancelTask)
        await doneReady.release()
        let appliedTerminal = try await doneCancelTask.value
        try expectEqual(appliedTerminal.state, .complete, "applied terminal turn is returned even if onUpdate cancels")
        try expectEqualUTF8(appliedTerminal.text, "ok", "applied terminal turn text")
    }

    public static func runAll(
        randomCuts: Int = 100_000,
        fixtureDir: URL = defaultFixtureDirectory()
    ) async throws -> VerificationReport {
        let fixtureCount = try await testSharedFixtures(fixtureDir: fixtureDir)
        try await testUnknownVsGapAndProtocolRules()
        try await testStrictJSONAndUTF8EdgeCases()
        try await testPullBasedNoRunAheadWithdrawalTransportAndCancellation()
        let (splits, truncateResumes) = try await testCutAnywhereEveryByte(fixtureDir: fixtureDir)
        let (randCount, randMs) = try await testRandomMultiCuts(count: randomCuts, fixtureDir: fixtureDir)
        return VerificationReport(
            fixtureCount: fixtureCount,
            everyByteSplitCount: splits,
            everyByteTruncateResumeCount: truncateResumes,
            randomMultiCutCount: randCount,
            randomMultiCutMillis: randMs
        )
    }
}
