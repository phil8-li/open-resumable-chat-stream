/// Decodes UTF-8 strictly without OS-version-gated APIs, rejecting any byte sequence that
/// would otherwise be replaced with U+FFFD.
internal func decodeStrictUTF8(_ bytes: ArraySlice<UInt8>) throws -> String {
    let decoded = String(decoding: bytes, as: UTF8.self)
    guard decoded.utf8.elementsEqual(bytes) else {
        throw ReplyError.invalidUTF8
    }
    return decoded
}

/// Zero-dependency strict RFC 8259 JSON parser over validated UTF-8 bytes.
///
/// Differences from JavaScript `JSON.parse`:
/// - Unpaired UTF-16 surrogate escapes (`\uD800`..`\uDFFF`) throw `ReplyError.invalidJSON`
///   instead of producing invalid UTF-8 or `U+FFFD`.
/// - Container nesting is bounded by `maxDepth` (default 128) to avoid stack overflow.
/// - Duplicate object keys keep the last value, matching `JSON.parse`.
public enum StrictJSON {
    public static let defaultMaxDepth = 128

    public static func parse(
        _ string: String,
        maxDepth: Int = defaultMaxDepth
    ) throws -> JSONValue {
        let bytes = Array(string.utf8)
        return try parseValidatedUTF8(bytes[...], maxDepth: maxDepth)
    }

    internal static func parseValidatedUTF8(
        _ bytes: ArraySlice<UInt8>,
        maxDepth: Int = defaultMaxDepth
    ) throws -> JSONValue {
        var parser = JSONByteParser(bytes: bytes, maxDepth: maxDepth)
        parser.skipWhitespace()
        let value = try parser.parseValue(depth: 0)
        parser.skipWhitespace()
        guard parser.isAtEnd else {
            throw ReplyError.invalidJSON
        }
        return value
    }
}

private struct JSONByteParser {
    private let bytes: ArraySlice<UInt8>
    private var index: ArraySlice<UInt8>.Index
    private let end: ArraySlice<UInt8>.Index
    private let maxDepth: Int

    init(bytes: ArraySlice<UInt8>, maxDepth: Int) {
        self.bytes = bytes
        self.index = bytes.startIndex
        self.end = bytes.endIndex
        self.maxDepth = maxDepth
    }

    var isAtEnd: Bool { index == end }

    mutating func skipWhitespace() {
        while index < end {
            switch bytes[index] {
            case 0x20, 0x09, 0x0A, 0x0D:
                bytes.formIndex(after: &index)
            default:
                return
            }
        }
    }

    mutating func parseValue(depth: Int) throws -> JSONValue {
        guard index < end else { throw ReplyError.invalidJSON }
        switch bytes[index] {
        case 0x7B: // '{'
            return try parseObject(depth: depth + 1)
        case 0x5B: // '['
            return try parseArray(depth: depth + 1)
        case 0x22: // '"'
            return .string(try parseString())
        case 0x74: // 't'
            try expectLiteral(0x74, 0x72, 0x75, 0x65)
            return .bool(true)
        case 0x66: // 'f'
            try expectLiteral(0x66, 0x61, 0x6C, 0x73, 0x65)
            return .bool(false)
        case 0x6E: // 'n'
            try expectLiteral(0x6E, 0x75, 0x6C, 0x6C)
            return .null
        case 0x2D, 0x30...0x39:
            return try parseNumber()
        default:
            throw ReplyError.invalidJSON
        }
    }

    private mutating func parseObject(depth: Int) throws -> JSONValue {
        guard depth <= maxDepth else { throw ReplyError.invalidJSON }
        bytes.formIndex(after: &index) // consume '{'
        skipWhitespace()
        var result: [String: JSONValue] = [:]
        if index < end && bytes[index] == 0x7D { // '}'
            bytes.formIndex(after: &index)
            return .object(result)
        }
        while true {
            skipWhitespace()
            guard index < end && bytes[index] == 0x22 else {
                throw ReplyError.invalidJSON
            }
            let key = try parseString()
            skipWhitespace()
            guard index < end && bytes[index] == 0x3A else { // ':'
                throw ReplyError.invalidJSON
            }
            bytes.formIndex(after: &index)
            skipWhitespace()
            let value = try parseValue(depth: depth)
            // Duplicate keys: last value wins, matching JSON.parse.
            result[key] = value
            skipWhitespace()
            guard index < end else { throw ReplyError.invalidJSON }
            let next = bytes[index]
            if next == 0x7D { // '}'
                bytes.formIndex(after: &index)
                return .object(result)
            }
            guard next == 0x2C else { // ','
                throw ReplyError.invalidJSON
            }
            bytes.formIndex(after: &index)
        }
    }

    private mutating func parseArray(depth: Int) throws -> JSONValue {
        guard depth <= maxDepth else { throw ReplyError.invalidJSON }
        bytes.formIndex(after: &index) // consume '['
        skipWhitespace()
        var result: [JSONValue] = []
        if index < end && bytes[index] == 0x5D { // ']'
            bytes.formIndex(after: &index)
            return .array(result)
        }
        while true {
            skipWhitespace()
            result.append(try parseValue(depth: depth))
            skipWhitespace()
            guard index < end else { throw ReplyError.invalidJSON }
            let next = bytes[index]
            if next == 0x5D { // ']'
                bytes.formIndex(after: &index)
                return .array(result)
            }
            guard next == 0x2C else { // ','
                throw ReplyError.invalidJSON
            }
            bytes.formIndex(after: &index)
        }
    }

    private mutating func parseString() throws -> String {
        bytes.formIndex(after: &index) // consume opening '"'
        let plainStart = index
        // Fast path for strings without escapes.
        while index < end {
            let b = bytes[index]
            if b == 0x22 { // '"'
                let str = String(decoding: bytes[plainStart..<index], as: UTF8.self)
                bytes.formIndex(after: &index)
                return str
            }
            if b == 0x5C { // '\\'
                break
            }
            if b < 0x20 {
                throw ReplyError.invalidJSON
            }
            bytes.formIndex(after: &index)
        }
        guard index < end else { throw ReplyError.invalidJSON }

        var out: [UInt8] = Array(bytes[plainStart..<index])
        while index < end {
            let b = bytes[index]
            if b == 0x22 { // '"'
                bytes.formIndex(after: &index)
                return String(decoding: out, as: UTF8.self)
            }
            if b < 0x20 {
                throw ReplyError.invalidJSON
            }
            if b != 0x5C {
                out.append(b)
                bytes.formIndex(after: &index)
                continue
            }
            bytes.formIndex(after: &index) // consume '\\'
            guard index < end else { throw ReplyError.invalidJSON }
            let esc = bytes[index]
            bytes.formIndex(after: &index)
            switch esc {
            case 0x22: out.append(0x22) // \"
            case 0x5C: out.append(0x5C) // \\
            case 0x2F: out.append(0x2F) // \/
            case 0x62: out.append(0x08) // \b
            case 0x66: out.append(0x0C) // \f
            case 0x6E: out.append(0x0A) // \n
            case 0x72: out.append(0x0D) // \r
            case 0x74: out.append(0x09) // \t
            case 0x75: // \uXXXX
                let unit = try parseHex4()
                if (0xD800...0xDBFF).contains(unit) {
                    // Must be immediately followed by a low surrogate \uDC00..\uDFFF.
                    guard index < end && bytes[index] == 0x5C else {
                        throw ReplyError.invalidJSON
                    }
                    bytes.formIndex(after: &index)
                    guard index < end && bytes[index] == 0x75 else {
                        throw ReplyError.invalidJSON
                    }
                    bytes.formIndex(after: &index)
                    let low = try parseHex4()
                    guard (0xDC00...0xDFFF).contains(low) else {
                        throw ReplyError.invalidJSON
                    }
                    let codePoint = 0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00)
                    guard let scalar = Unicode.Scalar(codePoint) else {
                        throw ReplyError.invalidJSON
                    }
                    out.append(contentsOf: scalar.utf8)
                } else if (0xDC00...0xDFFF).contains(unit) {
                    throw ReplyError.invalidJSON
                } else {
                    guard let scalar = Unicode.Scalar(unit) else {
                        throw ReplyError.invalidJSON
                    }
                    out.append(contentsOf: scalar.utf8)
                }
            default:
                throw ReplyError.invalidJSON
            }
        }
        throw ReplyError.invalidJSON
    }

    private mutating func parseHex4() throws -> UInt32 {
        var value: UInt32 = 0
        for _ in 0..<4 {
            guard index < end else { throw ReplyError.invalidJSON }
            let b = bytes[index]
            bytes.formIndex(after: &index)
            let digit: UInt32
            switch b {
            case 0x30...0x39: digit = UInt32(b - 0x30)
            case 0x41...0x46: digit = UInt32(b - 0x41 + 10)
            case 0x61...0x66: digit = UInt32(b - 0x61 + 10)
            default: throw ReplyError.invalidJSON
            }
            value = (value << 4) | digit
        }
        return value
    }

    private mutating func parseNumber() throws -> JSONValue {
        let start = index
        var hasFractionOrExponent = false

        if bytes[index] == 0x2D { // '-'
            bytes.formIndex(after: &index)
            guard index < end else { throw ReplyError.invalidJSON }
        }

        if bytes[index] == 0x30 { // '0'
            bytes.formIndex(after: &index)
            if index < end && (0x30...0x39).contains(bytes[index]) {
                throw ReplyError.invalidJSON // leading zero not allowed
            }
        } else if (0x31...0x39).contains(bytes[index]) {
            bytes.formIndex(after: &index)
            while index < end && (0x30...0x39).contains(bytes[index]) {
                bytes.formIndex(after: &index)
            }
        } else {
            throw ReplyError.invalidJSON
        }

        if index < end && bytes[index] == 0x2E { // '.'
            hasFractionOrExponent = true
            bytes.formIndex(after: &index)
            guard index < end && (0x30...0x39).contains(bytes[index]) else {
                throw ReplyError.invalidJSON
            }
            while index < end && (0x30...0x39).contains(bytes[index]) {
                bytes.formIndex(after: &index)
            }
        }

        if index < end && (bytes[index] == 0x65 || bytes[index] == 0x45) { // 'e' or 'E'
            hasFractionOrExponent = true
            bytes.formIndex(after: &index)
            if index < end && (bytes[index] == 0x2B || bytes[index] == 0x2D) { // '+' or '-'
                bytes.formIndex(after: &index)
            }
            guard index < end && (0x30...0x39).contains(bytes[index]) else {
                throw ReplyError.invalidJSON
            }
            while index < end && (0x30...0x39).contains(bytes[index]) {
                bytes.formIndex(after: &index)
            }
        }

        let token = String(decoding: bytes[start..<index], as: UTF8.self)
        if !hasFractionOrExponent {
            if token == "-0" {
                return .double(-0.0)
            }
            if let intVal = Int64(token) {
                return .integer(intVal)
            }
        }
        guard let doubleVal = Double(token) else {
            throw ReplyError.invalidJSON
        }
        return .double(doubleVal)
    }

    private mutating func expectLiteral(_ expected: UInt8...) throws {
        for byte in expected {
            guard index < end && bytes[index] == byte else {
                throw ReplyError.invalidJSON
            }
            bytes.formIndex(after: &index)
        }
    }
}
