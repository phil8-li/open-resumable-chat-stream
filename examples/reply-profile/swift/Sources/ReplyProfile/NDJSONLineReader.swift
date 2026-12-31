/// Pull-driven byte-stream NDJSON line framer.
///
/// Buffers raw UTF-8 bytes across arbitrary chunk boundaries until LF (`0x0A`),
/// strips at most one preceding CR (`0x0D`) and at most one leading UTF-8 BOM
/// (`0xEF 0xBB 0xBF`) per line, skips blank lines containing only space/tab/CR,
/// enforces `maxLineBytes` incrementally, validates UTF-8 strictly on complete
/// lines, and discards any unterminated trailing bytes at EOF.
internal struct NDJSONLineFramer {
    let maxLineBytes: Int
    private var buffer: [UInt8] = []
    private var chunk: [UInt8] = []
    private var offset: Int = 0

    init(maxLineBytes: Int) {
        self.maxLineBytes = maxLineBytes
    }

    var hasPendingChunkBytes: Bool {
        offset < chunk.count
    }

    mutating func load<S: Sequence>(_ bytes: S) where S.Element == UInt8 {
        if let array = bytes as? [UInt8] {
            chunk = array
        } else {
            chunk = Array(bytes)
        }
        offset = 0
    }

    /// Scans forward in the currently loaded chunk for at most ONE complete non-blank line.
    /// Does not decode bytes past that line's LF so callers can stop immediately on terminal events.
    mutating func nextLine() throws -> String? {
        while offset < chunk.count {
            var nl = offset
            while nl < chunk.count && chunk[nl] != 0x0A {
                nl += 1
            }
            if nl == chunk.count {
                let remaining = chunk.count - offset
                if remaining > maxLineBytes - buffer.count {
                    throw ReplyError.lineTooLong(limit: maxLineBytes)
                }
                buffer.append(contentsOf: chunk[offset..<chunk.count])
                chunk.removeAll(keepingCapacity: true)
                offset = 0
                return nil
            }

            let partStart = offset
            offset = nl + 1
            let partCount = nl - partStart
            if buffer.isEmpty {
                if partCount > maxLineBytes {
                    throw ReplyError.lineTooLong(limit: maxLineBytes)
                }
                if let decoded = try finalizeLine(chunk[partStart..<nl]) {
                    return decoded
                }
            } else {
                if partCount > maxLineBytes - buffer.count {
                    throw ReplyError.lineTooLong(limit: maxLineBytes)
                }
                if partCount > 0 {
                    buffer.append(contentsOf: chunk[partStart..<nl])
                }
                let result = try finalizeLine(buffer[...])
                clearPartialBuffer()
                if let decoded = result {
                    return decoded
                }
            }
        }
        return nil
    }

    /// Feeds one byte (for single-byte sequences such as `URLSession.AsyncBytes`).
    mutating func pushByte(_ byte: UInt8) throws -> String? {
        if byte != 0x0A {
            if buffer.count >= maxLineBytes {
                throw ReplyError.lineTooLong(limit: maxLineBytes)
            }
            buffer.append(byte)
            return nil
        }
        let result = try finalizeLine(buffer[...])
        clearPartialBuffer()
        return result
    }

    private mutating func clearPartialBuffer() {
        buffer.removeAll(keepingCapacity: buffer.capacity <= 65_536)
    }

    private func finalizeLine(_ rawSlice: ArraySlice<UInt8>) throws -> String? {
        var line = rawSlice
        if line.last == 0x0D {
            line = line.dropLast()
        }
        if line.count >= 3 {
            let i0 = line.startIndex
            let i1 = line.index(after: i0)
            let i2 = line.index(after: i1)
            if line[i0] == 0xEF && line[i1] == 0xBB && line[i2] == 0xBF {
                line = line.dropFirst(3)
            }
        }
        if line.allSatisfy({ $0 == 0x20 || $0 == 0x09 || $0 == 0x0D }) {
            return nil
        }
        return try decodeStrictUTF8(line)
    }
}
