/// Maximum safe integer shared with JavaScript (2^53 - 1).
public let replyMaxSafeInteger: Int64 = 9_007_199_254_740_991

/// Default maximum UTF-8 bytes allowed on a single NDJSON line (excluding LF).
public let replyDefaultMaxLineBytes: Int = 8 * 1024 * 1024

/// Standard user-facing copy for a withdrawn reply.
public let replyWithdrawnMessage = "This answer was removed."
public let replyWithdrawnAction = "Ask again"

/// Strict RFC 8259 JSON value preserving exact booleans, integers, and doubles.
public enum JSONValue: Sendable, Equatable {
    case null
    case bool(Bool)
    case integer(Int64)
    case double(Double)
    case string(String)
    case array([JSONValue])
    case object([String: JSONValue])
}

/// Last accepted sequence and cursor position for one turn.
public struct ReplyPosition: Sendable, Hashable, Codable {
    public var lastSequence: Int64
    public var lastCursor: Int64

    public static let zero = ReplyPosition(lastSequence: 0, lastCursor: 0)

    public init(lastSequence: Int64 = 0, lastCursor: Int64 = 0) {
        self.lastSequence = lastSequence
        self.lastCursor = lastCursor
    }
}

/// Outcome of reading a turn.
public enum ReplyState: String, Sendable, Equatable, Codable {
    case complete
    case failed
    case withdrawn
    case needsResume = "needs-resume"
    case unfinished

    public var isTerminal: Bool {
        switch self {
        case .complete, .failed, .withdrawn:
            return true
        case .needsResume, .unfinished:
            return false
        }
    }
}

/// Optional surface lifecycle event types.
public enum SurfaceEventType: String, Sendable, Equatable, Codable {
    case started = "surface.started"
    case updated = "surface.updated"
    case completed = "surface.completed"
    case failed = "surface.failed"
}

/// Latest surface update carried by an optional `surface.*` event.
public struct ReplySurface: Sendable, Equatable {
    public let type: SurfaceEventType
    public let data: [String: JSONValue]

    public init(type: SurfaceEventType, data: [String: JSONValue]) {
        self.type = type
        self.data = data
    }
}

/// Typed payload of a single accepted reply event.
public enum ReplyEventKind: Sendable, Equatable {
    case status(text: String)
    case text(delta: String)
    case done(text: String)
    case error(message: String, code: String?)
    case withdrawn(message: String, action: String)
    case attempt(Int64)
    case surface(ReplySurface)
}

/// One validated event yielded by `replyEvents`.
public struct ReplyEvent: Sendable, Equatable {
    public let sequence: Int64
    public let cursor: Int64
    public let kind: ReplyEventKind

    public init(sequence: Int64, cursor: Int64, kind: ReplyEventKind) {
        self.sequence = sequence
        self.cursor = cursor
        self.kind = kind
    }

    public var position: ReplyPosition {
        ReplyPosition(lastSequence: sequence, lastCursor: cursor)
    }

    public var isTerminal: Bool {
        switch kind {
        case .done, .error, .withdrawn:
            return true
        case .status, .text, .attempt, .surface:
            return false
        }
    }
}

/// Accumulated state of one chat reply turn.
public struct ReplyTurn: Sendable, Equatable {
    public var state: ReplyState
    public var text: String
    public var position: ReplyPosition
    public var skipped: Int
    public var status: String?
    public var message: String?
    public var action: String?
    public var attempt: Int64?
    public var surface: ReplySurface?

    public var lastSequence: Int64 { position.lastSequence }
    public var lastCursor: Int64 { position.lastCursor }
    public var isTerminal: Bool { state.isTerminal }

    public static let empty = ReplyTurn()

    public init(
        state: ReplyState = .needsResume,
        text: String = "",
        position: ReplyPosition = .zero,
        skipped: Int = 0,
        status: String? = nil,
        message: String? = nil,
        action: String? = nil,
        attempt: Int64? = nil,
        surface: ReplySurface? = nil
    ) {
        self.state = state
        self.text = text
        self.position = position
        self.skipped = skipped
        self.status = status
        self.message = message
        self.action = action
        self.attempt = attempt
        self.surface = surface
    }

    /// Returns a fresh, scrubbed turn with no draft text, status, attempt, or surface.
    public static func withdrawn(
        position: ReplyPosition,
        skipped: Int,
        message: String = replyWithdrawnMessage,
        action: String = replyWithdrawnAction
    ) -> ReplyTurn {
        ReplyTurn(
            state: .withdrawn,
            text: "",
            position: position,
            skipped: skipped,
            status: nil,
            message: message,
            action: action,
            attempt: nil,
            surface: nil
        )
    }
}

/// Protocol and framing errors raised for malformed input or sequence gaps.
public enum ReplyError: Error, Sendable, Equatable {
    case invalidUTF8
    case lineTooLong(limit: Int)
    case invalidJSON
    case invalidLine(reason: String)
    case invalidOptions(reason: String)
    case cursorDidNotAdvance(lastCursor: Int64, received: Int64)
    case sequenceGap(expected: Int64, received: Int64, position: ReplyPosition, skipped: Int)
    case concurrentConsumer
}
