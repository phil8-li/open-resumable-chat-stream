#if canImport(os)
import os
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

/// Thread-safe, iOS 15+/macOS 12+/Linux compatible tracker for live stream position and skip count.
public final class ReplyStreamState: @unchecked Sendable {
    private struct Storage {
        var position: ReplyPosition
        var skipped: Int
    }

    #if canImport(os)
    private let lock: UnsafeMutablePointer<os_unfair_lock>
    #elseif canImport(Glibc) || canImport(Musl)
    private let lock: UnsafeMutablePointer<pthread_mutex_t>
    #endif
    private var storage: Storage

    public init(position: ReplyPosition = .zero, skipped: Int = 0) {
        self.storage = Storage(position: position, skipped: skipped)
        #if canImport(os)
        self.lock = .allocate(capacity: 1)
        self.lock.initialize(to: os_unfair_lock())
        #elseif canImport(Glibc) || canImport(Musl)
        self.lock = .allocate(capacity: 1)
        self.lock.initialize(to: pthread_mutex_t())
        pthread_mutex_init(self.lock, nil)
        #endif
    }

    deinit {
        #if canImport(os)
        lock.deinitialize(count: 1)
        lock.deallocate()
        #elseif canImport(Glibc) || canImport(Musl)
        pthread_mutex_destroy(lock)
        lock.deinitialize(count: 1)
        lock.deallocate()
        #endif
    }

    private func withLock<R>(_ body: (inout Storage) -> R) -> R {
        #if canImport(os)
        os_unfair_lock_lock(lock)
        defer { os_unfair_lock_unlock(lock) }
        #elseif canImport(Glibc) || canImport(Musl)
        pthread_mutex_lock(lock)
        defer { pthread_mutex_unlock(lock) }
        #endif
        return body(&storage)
    }

    public var position: ReplyPosition {
        withLock { $0.position }
    }

    public var skipped: Int {
        withLock { $0.skipped }
    }

    public func snapshot() -> (position: ReplyPosition, skipped: Int) {
        withLock { ($0.position, $0.skipped) }
    }

    internal func update(position: ReplyPosition, skipped: Int) {
        withLock {
            $0.position = position
            $0.skipped = skipped
        }
    }
}

internal func validateStreamOptions(
    position: ReplyPosition,
    skipped: Int,
    maxLineBytes: Int
) throws {
    guard maxLineBytes >= 1 else {
        throw ReplyError.invalidOptions(reason: "maxLineBytes must be at least 1.")
    }
    guard (0...replyMaxSafeInteger).contains(position.lastSequence) else {
        throw ReplyError.invalidOptions(reason: "lastSequence is out of safe range.")
    }
    guard (0...replyMaxSafeInteger).contains(position.lastCursor) else {
        throw ReplyError.invalidOptions(reason: "lastCursor is out of safe range.")
    }
    guard skipped >= 0 else {
        throw ReplyError.invalidOptions(reason: "skipped must be non-negative.")
    }
}

internal func safePositiveInteger(_ value: JSONValue?) -> Int64? {
    guard let value else { return nil }
    switch value {
    case .integer(let n):
        return (1...replyMaxSafeInteger).contains(n) ? n : nil
    case .double(let d):
        guard d.isFinite, d >= 1, d <= Double(replyMaxSafeInteger), d.rounded(.towardZero) == d else {
            return nil
        }
        return Int64(d)
    case .null, .bool, .string, .array, .object:
        return nil
    }
}

internal struct ReplyLineProcessor {
    private(set) var position: ReplyPosition
    private(set) var skipped: Int
    private(set) var finished: Bool = false
    private let tracker: ReplyStreamState?

    init(position: ReplyPosition, skipped: Int, tracker: ReplyStreamState? = nil) {
        self.position = position
        self.skipped = skipped
        self.tracker = tracker
        tracker?.update(position: position, skipped: skipped)
    }

    private func syncTracker() {
        tracker?.update(position: position, skipped: skipped)
    }

    private mutating func commit(sequence: Int64, cursor: Int64) {
        position = ReplyPosition(lastSequence: sequence, lastCursor: cursor)
    }

    mutating func processLine(_ line: String) throws -> ReplyEvent? {
        let parsed = try StrictJSON.parse(line)
        guard case .object(let obj) = parsed else {
            throw ReplyError.invalidLine(reason: "Reply line must be a JSON object.")
        }
        guard case .string(let type) = obj["type"], !type.isEmpty else {
            throw ReplyError.invalidLine(reason: "Missing or empty type.")
        }
        guard let sequence = safePositiveInteger(obj["sequence"]) else {
            throw ReplyError.invalidLine(reason: "Invalid sequence.")
        }
        guard let cursor = safePositiveInteger(obj["cursor"]) else {
            throw ReplyError.invalidLine(reason: "Invalid cursor.")
        }

        // 1. Repeat: skip without checking cursor order or type-specific fields.
        if sequence <= position.lastSequence {
            skipped += 1
            syncTracker()
            return nil
        }

        // 2. Cursor monotonicity is checked BEFORE sequence gap.
        if cursor <= position.lastCursor {
            throw ReplyError.cursorDidNotAdvance(lastCursor: position.lastCursor, received: cursor)
        }

        // 3. Sequence gap: leave position and skipped unchanged.
        let expected = position.lastSequence + 1
        if sequence != expected {
            throw ReplyError.sequenceGap(
                expected: expected,
                received: sequence,
                position: position,
                skipped: skipped
            )
        }

        // 4. Type dispatch: validate required fields BEFORE committing position.
        switch type {
        case "status":
            guard case .string(let text) = obj["text"] else {
                throw ReplyError.invalidLine(reason: "status.text must be a string.")
            }
            commit(sequence: sequence, cursor: cursor)
            syncTracker()
            return ReplyEvent(sequence: sequence, cursor: cursor, kind: .status(text: text))

        case "text":
            guard case .string(let delta) = obj["delta"] else {
                throw ReplyError.invalidLine(reason: "text.delta must be a string.")
            }
            commit(sequence: sequence, cursor: cursor)
            syncTracker()
            return ReplyEvent(sequence: sequence, cursor: cursor, kind: .text(delta: delta))

        case "done":
            guard case .object(let data) = obj["data"], case .string(let text) = data["text"] else {
                throw ReplyError.invalidLine(reason: "done.data.text must be a string.")
            }
            commit(sequence: sequence, cursor: cursor)
            finished = true
            syncTracker()
            return ReplyEvent(sequence: sequence, cursor: cursor, kind: .done(text: text))

        case "error":
            guard case .string(let message) = obj["error"] else {
                throw ReplyError.invalidLine(reason: "error.error must be a string.")
            }
            let code: String?
            if let rawCode = obj["code"] {
                guard case .string(let s) = rawCode else {
                    throw ReplyError.invalidLine(reason: "error.code must be a string when present.")
                }
                code = s
            } else {
                code = nil
            }
            commit(sequence: sequence, cursor: cursor)
            finished = true
            syncTracker()
            if code == "reply-withdrawn" {
                return ReplyEvent(
                    sequence: sequence,
                    cursor: cursor,
                    kind: .withdrawn(message: replyWithdrawnMessage, action: replyWithdrawnAction)
                )
            }
            return ReplyEvent(sequence: sequence, cursor: cursor, kind: .error(message: message, code: code))

        case "attempt":
            commit(sequence: sequence, cursor: cursor)
            if let attemptNumber = safePositiveInteger(obj["attempt"]) {
                syncTracker()
                return ReplyEvent(sequence: sequence, cursor: cursor, kind: .attempt(attemptNumber))
            }
            skipped += 1
            syncTracker()
            return nil

        case "surface.started", "surface.updated", "surface.completed", "surface.failed":
            commit(sequence: sequence, cursor: cursor)
            if case .object(let data) = obj["data"], let surfaceType = SurfaceEventType(rawValue: type) {
                syncTracker()
                return ReplyEvent(
                    sequence: sequence,
                    cursor: cursor,
                    kind: .surface(ReplySurface(type: surfaceType, data: data))
                )
            }
            skipped += 1
            syncTracker()
            return nil

        default:
            // Unknown event type: advance position and count as skipped.
            commit(sequence: sequence, cursor: cursor)
            skipped += 1
            syncTracker()
            return nil
        }
    }
}

private final class ChunkEventPuller<Iterator: AsyncIteratorProtocol>: @unchecked Sendable
where Iterator.Element: Sequence<UInt8> {
    private var iterator: Iterator
    private var framer: NDJSONLineFramer
    private var processor: ReplyLineProcessor
    private let initialPosition: ReplyPosition
    private let initialSkipped: Int
    private let maxLineBytes: Int
    private var validatedOptions = false

    init(
        iterator: Iterator,
        initialPosition: ReplyPosition,
        initialSkipped: Int,
        maxLineBytes: Int,
        tracker: ReplyStreamState?
    ) {
        self.iterator = iterator
        self.framer = NDJSONLineFramer(maxLineBytes: maxLineBytes)
        self.processor = ReplyLineProcessor(
            position: initialPosition,
            skipped: initialSkipped,
            tracker: tracker
        )
        self.initialPosition = initialPosition
        self.initialSkipped = initialSkipped
        self.maxLineBytes = maxLineBytes
    }

    func next() async throws -> ReplyEvent? {
        if !validatedOptions {
            try validateStreamOptions(
                position: initialPosition,
                skipped: initialSkipped,
                maxLineBytes: maxLineBytes
            )
            validatedOptions = true
        }
        if processor.finished {
            return nil
        }
        while true {
            try Task.checkCancellation()
            if let line = try framer.nextLine() {
                if let event = try processor.processLine(line) {
                    return event
                }
                continue
            }
            guard let chunk = try await iterator.next() else {
                // Unterminated trailing bytes at EOF are discarded without decoding.
                return nil
            }
            framer.load(chunk)
        }
    }
}

private final class ByteEventPuller<Iterator: AsyncIteratorProtocol>: @unchecked Sendable
where Iterator.Element == UInt8 {
    private var iterator: Iterator
    private var framer: NDJSONLineFramer
    private var processor: ReplyLineProcessor
    private let initialPosition: ReplyPosition
    private let initialSkipped: Int
    private let maxLineBytes: Int
    private var validatedOptions = false

    init(
        iterator: Iterator,
        initialPosition: ReplyPosition,
        initialSkipped: Int,
        maxLineBytes: Int,
        tracker: ReplyStreamState?
    ) {
        self.iterator = iterator
        self.framer = NDJSONLineFramer(maxLineBytes: maxLineBytes)
        self.processor = ReplyLineProcessor(
            position: initialPosition,
            skipped: initialSkipped,
            tracker: tracker
        )
        self.initialPosition = initialPosition
        self.initialSkipped = initialSkipped
        self.maxLineBytes = maxLineBytes
    }

    func next() async throws -> ReplyEvent? {
        if !validatedOptions {
            try validateStreamOptions(
                position: initialPosition,
                skipped: initialSkipped,
                maxLineBytes: maxLineBytes
            )
            validatedOptions = true
        }
        if processor.finished {
            return nil
        }
        while true {
            try Task.checkCancellation()
            guard let byte = try await iterator.next() else {
                return nil
            }
            if let line = try framer.pushByte(byte) {
                if let event = try processor.processLine(line) {
                    return event
                }
            }
        }
    }
}

/// Layer A: pull-based typed event stream over byte-chunk `AsyncSequence`s.
///
/// Uses `AsyncThrowingStream(unfolding:)` so the producer never runs ahead of the consumer,
/// never buffers unboundedly, and never decodes bytes after a terminal event.
public func replyEvents<Bytes: AsyncSequence & Sendable>(
    from chunks: Bytes,
    startingAt initial: ReplyPosition = .zero,
    initialSkipped: Int = 0,
    maxLineBytes: Int = replyDefaultMaxLineBytes,
    tracker: ReplyStreamState? = nil
) -> AsyncThrowingStream<ReplyEvent, any Error>
where Bytes.Element: Sequence<UInt8> & Sendable {
    let puller = ChunkEventPuller(
        iterator: chunks.makeAsyncIterator(),
        initialPosition: initial,
        initialSkipped: initialSkipped,
        maxLineBytes: maxLineBytes,
        tracker: tracker
    )
    return AsyncThrowingStream {
        try await puller.next()
    }
}

/// Layer A overload for single-byte `AsyncSequence`s (`Element == UInt8`).
public func replyEvents<Bytes: AsyncSequence & Sendable>(
    from bytes: Bytes,
    startingAt initial: ReplyPosition = .zero,
    initialSkipped: Int = 0,
    maxLineBytes: Int = replyDefaultMaxLineBytes,
    tracker: ReplyStreamState? = nil
) -> AsyncThrowingStream<ReplyEvent, any Error>
where Bytes.Element == UInt8 {
    let puller = ByteEventPuller(
        iterator: bytes.makeAsyncIterator(),
        initialPosition: initial,
        initialSkipped: initialSkipped,
        maxLineBytes: maxLineBytes,
        tracker: tracker
    )
    return AsyncThrowingStream {
        try await puller.next()
    }
}
