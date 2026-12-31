import ReplyProfile

// Core growing-reply function (15 nonblank lines including `import ReplyProfile` above):
// skips already-terminal saved turns, streams live updates, and clears cached state on withdrawal.
func showReply<Bytes: AsyncSequence>(
    from chunks: Bytes,
    saved: ReplyTurn? = nil,
    render: @escaping @Sendable (ReplyTurn) async -> Void,
    clearSaved: @Sendable () async -> Void
) async throws -> ReplyTurn where Bytes.Element: Sequence<UInt8> {
    if let saved, saved.isTerminal { return saved }
    let turn = try await readReply(from: chunks, resume: saved, onUpdate: render)
    if turn.state == .withdrawn {
        await clearSaved()
    } else if turn.state == .needsResume {
        print("Resume from seq=\(turn.lastSequence) cursor=\(turn.lastCursor)")
    }
    return turn
}

// Demo harness exercising showReply on a cut-and-resumed turn with 4-byte UTF-8 emoji.
private func byteChunks(_ text: String, chunkSize: Int) -> AsyncStream<[UInt8]> {
    let bytes = Array(text.utf8)
    return AsyncStream { continuation in
        var offset = 0
        while offset < bytes.count {
            let end = min(offset + chunkSize, bytes.count)
            continuation.yield(Array(bytes[offset..<end]))
            offset = end
        }
        continuation.finish()
    }
}

@main
struct ReplyProfileExampleMain {
    static func main() async throws {
        let firstConnection =
            "{\"type\":\"status\",\"sequence\":1,\"cursor\":10,\"text\":\"Checking tide 🌊\"}\n" +
            "{\"type\":\"text\",\"sequence\":2,\"cursor\":20,\"delta\":\"The tide \"}\n" +
            "{\"type\":\"text\",\"sequence\":3,\"cursor\":30,\"del"

        let first = try await showReply(
            from: byteChunks(firstConnection, chunkSize: 7),
            render: { update in
                print("[\(update.lastSequence)] status=\(update.status ?? "-") text=\"\(update.text)\"")
            },
            clearSaved: {}
        )
        precondition(first.state == .needsResume && first.lastSequence == 2 && first.lastCursor == 20)

        let secondConnection =
            "{\"type\":\"text\",\"sequence\":3,\"cursor\":35,\"delta\":\"is low 🌊.\"}\n" +
            "{\"type\":\"done\",\"sequence\":4,\"cursor\":42,\"data\":{\"text\":\"The tide is low 🌊.\"}}\n"

        let finalTurn = try await showReply(
            from: byteChunks(secondConnection, chunkSize: 5),
            saved: first,
            render: { update in
                print("[\(update.lastSequence)] state=\(update.state.rawValue) text=\"\(update.text)\"")
            },
            clearSaved: {}
        )
        precondition(finalTurn.state == .complete && Array(finalTurn.text.utf8) == Array("The tide is low 🌊.".utf8))
        print("Final: \(finalTurn.state.rawValue) seq=\(finalTurn.lastSequence) cursor=\(finalTurn.lastCursor)")
    }
}
