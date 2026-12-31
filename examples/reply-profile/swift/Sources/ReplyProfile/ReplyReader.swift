/// Layer B: consumes a byte-chunk stream into one `ReplyTurn`, calling `onUpdate` as the reply grows.
///
/// - Terminal `resume` turns return immediately without touching `chunks`.
/// - Sequence gaps always return `.needsResume` (even when `stopped` is true).
/// - Transport/source errors and EOF before a terminal event return `.needsResume` (or `.unfinished` when `stopped` is true).
/// - Malformed UTF-8, invalid JSON, invalid required fields, cursor regressions, and oversized lines throw `ReplyError`.
/// - Cancellation before a terminal line throws `CancellationError`. Once a terminal line is applied, its turn is returned.
public func readReply<Bytes: AsyncSequence>(
    from chunks: Bytes,
    resume: ReplyTurn? = nil,
    stopped: Bool = false,
    maxLineBytes: Int = replyDefaultMaxLineBytes,
    onUpdate: (@Sendable (ReplyTurn) async -> Void)? = nil
) async throws -> ReplyTurn
where Bytes.Element: Sequence<UInt8> {
    guard maxLineBytes >= 1 else {
        throw ReplyError.invalidOptions(reason: "maxLineBytes must be at least 1.")
    }
    try Task.checkCancellation()
    if let saved = resume, saved.isTerminal {
        return saved
    }
    var turn = initialTurn(from: resume)
    try validateStreamOptions(
        position: turn.position,
        skipped: turn.skipped,
        maxLineBytes: maxLineBytes
    )

    var iterator = chunks.makeAsyncIterator()
    var framer = NDJSONLineFramer(maxLineBytes: maxLineBytes)
    var processor = ReplyLineProcessor(position: turn.position, skipped: turn.skipped)

    while true {
        try Task.checkCancellation()
        let nextChunk: Bytes.Element?
        do {
            nextChunk = try await iterator.next()
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            if Task.isCancelled {
                throw CancellationError()
            }
            // Dropped connection / transport error: keep last complete lines and ask to resume.
            turn.position = processor.position
            turn.skipped = processor.skipped
            turn.state = stopped ? .unfinished : .needsResume
            return turn
        }

        try Task.checkCancellation()
        guard let chunk = nextChunk else {
            // Unterminated partial bytes at EOF are discarded without decoding.
            turn.position = processor.position
            turn.skipped = processor.skipped
            turn.state = stopped ? .unfinished : .needsResume
            return turn
        }

        framer.load(chunk)
        while let line = try framer.nextLine() {
            try Task.checkCancellation()
            if let terminal = try await applyProcessedLine(
                line,
                processor: &processor,
                turn: &turn,
                onUpdate: onUpdate
            ) {
                return terminal
            }
        }
    }
}

/// Layer B overload for single-byte `AsyncSequence`s (`Element == UInt8`), including
/// Apple's `URLSession.AsyncBytes` on iOS 15+ and macOS 12+.
public func readReply<Bytes: AsyncSequence>(
    from bytes: Bytes,
    resume: ReplyTurn? = nil,
    stopped: Bool = false,
    maxLineBytes: Int = replyDefaultMaxLineBytes,
    onUpdate: (@Sendable (ReplyTurn) async -> Void)? = nil
) async throws -> ReplyTurn
where Bytes.Element == UInt8 {
    guard maxLineBytes >= 1 else {
        throw ReplyError.invalidOptions(reason: "maxLineBytes must be at least 1.")
    }
    try Task.checkCancellation()
    if let saved = resume, saved.isTerminal {
        return saved
    }
    var turn = initialTurn(from: resume)
    try validateStreamOptions(
        position: turn.position,
        skipped: turn.skipped,
        maxLineBytes: maxLineBytes
    )

    var iterator = bytes.makeAsyncIterator()
    var framer = NDJSONLineFramer(maxLineBytes: maxLineBytes)
    var processor = ReplyLineProcessor(position: turn.position, skipped: turn.skipped)

    while true {
        try Task.checkCancellation()
        let nextByte: UInt8?
        do {
            nextByte = try await iterator.next()
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            if Task.isCancelled {
                throw CancellationError()
            }
            turn.position = processor.position
            turn.skipped = processor.skipped
            turn.state = stopped ? .unfinished : .needsResume
            return turn
        }

        try Task.checkCancellation()
        guard let byte = nextByte else {
            turn.position = processor.position
            turn.skipped = processor.skipped
            turn.state = stopped ? .unfinished : .needsResume
            return turn
        }

        if let line = try framer.pushByte(byte) {
            try Task.checkCancellation()
            if let terminal = try await applyProcessedLine(
                line,
                processor: &processor,
                turn: &turn,
                onUpdate: onUpdate
            ) {
                return terminal
            }
        }
    }
}

private func initialTurn(from resume: ReplyTurn?) -> ReplyTurn {
    guard var saved = resume else {
        return .empty
    }
    saved.state = .needsResume
    return saved
}

private func applyProcessedLine(
    _ line: String,
    processor: inout ReplyLineProcessor,
    turn: inout ReplyTurn,
    onUpdate: (@Sendable (ReplyTurn) async -> Void)?
) async throws -> ReplyTurn? {
    let maybeEvent: ReplyEvent?
    do {
        maybeEvent = try processor.processLine(line)
    } catch ReplyError.sequenceGap(_, _, let pos, let skipped) {
        turn.position = pos
        turn.skipped = skipped
        turn.state = .needsResume
        return turn
    }

    guard let event = maybeEvent else {
        return nil
    }

    // Always bind the turn's position directly to the event being applied (never ahead of it).
    switch event.kind {
    case .status(let text):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.status = text
        await onUpdate?(turn)
        try Task.checkCancellation()
        return nil

    case .text(let delta):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.text += delta
        await onUpdate?(turn)
        try Task.checkCancellation()
        return nil

    case .attempt(let attemptNumber):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.attempt = attemptNumber
        await onUpdate?(turn)
        try Task.checkCancellation()
        return nil

    case .surface(let surface):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.surface = surface
        await onUpdate?(turn)
        try Task.checkCancellation()
        return nil

    case .done(let fullText):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.text = fullText
        turn.state = .complete
        await onUpdate?(turn)
        return turn

    case .error(let message, _):
        turn.position = event.position
        turn.skipped = processor.skipped
        turn.message = message
        turn.state = .failed
        await onUpdate?(turn)
        return turn

    case .withdrawn(let message, let action):
        let scrubbed = ReplyTurn.withdrawn(
            position: event.position,
            skipped: processor.skipped,
            message: message,
            action: action
        )
        await onUpdate?(scrubbed)
        return scrubbed
    }
}
