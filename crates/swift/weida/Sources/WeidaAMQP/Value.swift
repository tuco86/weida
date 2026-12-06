// The AMQP values the library carries as encoded bytes and interprets none
// of (annotations, the footer, application property values, terminus
// filters and node properties, a default outcome, an amqp-value or
// amqp-sequence body), as Swift types: the port of the Python package's
// _amqp_value with a case per AMQP type (docs/libraries/amqp-swift.md §6.1).

import Foundation
import WeidaCore

/// One AMQP value (Part 1 section 1.6), a case per type: what the codec
/// encodes (`encoded(symbolKeys:)`) and decodes (`decode(_:)`).
///
/// The literals of Swift spell the common ones: a string literal is a
/// `.string`, an integer literal a `.long`, a float literal a `.double`,
/// `true` a `.bool`, an array literal a `.list` and a dictionary literal a
/// `.map`, so `["x-opt-key": 1]` is an annotations map (whose string keys
/// an annotation-like section encodes as symbols).
public indirect enum AMQPValue: Sendable, Hashable, CustomStringConvertible {
    case null
    case bool(Bool)
    case ubyte(UInt8)
    case ushort(UInt16)
    case uint(UInt32)
    case ulong(UInt64)
    case byte(Int8)
    case short(Int16)
    case int(Int32)
    case long(Int64)
    case float(Float)
    case double(Double)
    /// The decimals as their IEEE 754 octets (4, 8 and 16), which the
    /// codec carries and does not interpret.
    case decimal32(Data)
    case decimal64(Data)
    case decimal128(Data)
    /// One UTF-32 code point.
    case char(Unicode.Scalar)
    /// Milliseconds since the epoch on the wire, rounded to the nearest.
    case timestamp(Date)
    case uuid(UUID)
    case binary(Data)
    /// UTF-8 text.
    case string(String)
    /// ASCII text that encodes as a symbol.
    case symbol(String)
    /// A list; an AMQP array decodes as one too (the elements of a
    /// described array each `.described`).
    case list([AMQPValue])
    /// A map in the order of its encoding.
    case map(AMQPMap)
    /// A descriptor (a `.symbol` or a `.ulong`) and the value it describes,
    /// as filters and outcomes are.
    case described(AMQPValue, AMQPValue)

    public var description: String {
        switch self {
        case .null: "null"
        case .bool(let v): "\(v)"
        case .ubyte(let v): "ubyte(\(v))"
        case .ushort(let v): "ushort(\(v))"
        case .uint(let v): "uint(\(v))"
        case .ulong(let v): "ulong(\(v))"
        case .byte(let v): "byte(\(v))"
        case .short(let v): "short(\(v))"
        case .int(let v): "int(\(v))"
        case .long(let v): "\(v)"
        case .float(let v): "float(\(v))"
        case .double(let v): "\(v)"
        case .decimal32(let v): "decimal32(\(v.map { String(format: "%02x", $0) }.joined()))"
        case .decimal64(let v): "decimal64(\(v.map { String(format: "%02x", $0) }.joined()))"
        case .decimal128(let v): "decimal128(\(v.map { String(format: "%02x", $0) }.joined()))"
        case .char(let v): "char(\(v))"
        case .timestamp(let v): "timestamp(\(v))"
        case .uuid(let v): "uuid(\(v))"
        case .binary(let v): "binary(\(v.count) octets)"
        case .string(let v): "\"\(v)\""
        case .symbol(let v): "symbol(\(v))"
        case .list(let v): "[\(v.map(\.description).joined(separator: ", "))]"
        case .map(let v): v.description
        case .described(let d, let v): "described(\(d), \(v))"
        }
    }

    /// The text of a `.string` or a `.symbol`; nil otherwise.
    public var text: String? {
        switch self {
        case .string(let s), .symbol(let s): s
        default: nil
        }
    }

    /// The value of `key` when this is a `.map` that has it (a `.string`
    /// and a `.symbol` of the same text are the same key); nil otherwise.
    public subscript(map key: AMQPValue) -> AMQPValue? {
        guard case .map(let map) = self else {
            return nil
        }
        return map[key]
    }

    /// The canonical encoding of the value. `symbolKeys` encodes the
    /// `.string` keys of every map as symbols: what message and delivery
    /// annotations, a footer, a filter and a modified outcome's annotations
    /// have (Python's `symbol_keys`). A symbol that is not ASCII and a
    /// decimal of the wrong width are `.invalidArgument` naming why.
    public func encoded(symbolKeys: Bool = false) throws -> Data {
        var out = Data()
        try encode(into: &out, symbolKeys: symbolKeys)
        return out
    }

    /// The one value `octets` encodes, in the cases `encoded` writes: each
    /// AMQP type as its case (a smalluint a `.uint`, a smalllong a
    /// `.long`), a list and an array as `.list`, a map as `.map` in the order
    /// of the encoding. Octets that are not exactly one value (cut short,
    /// followed by more, an unknown constructor, a map of an odd count, a
    /// string that is not UTF-8) are `.decode` naming why.
    public static func decode(_ octets: Data) throws -> AMQPValue {
        var decoder = ValueReader(Array(octets))
        let value = try decoder.value()
        if decoder.at != decoder.bytes.count {
            throw AMQPError.decode("octets follow the value")
        }
        return value
    }

    private func encode(into out: inout Data, symbolKeys: Bool) throws {
        switch self {
        case .null:
            out.append(0x40)
        case .bool(let v):
            out.append(v ? 0x41 : 0x42)
        case .ubyte(let v):
            out.append(contentsOf: [0x50, v])
        case .ushort(let v):
            out.append(0x60)
            out.append(bigEndian: v)
        case .uint(let v):
            out.append(0x70)
            out.append(bigEndian: v)
        case .ulong(let v):
            out.append(0x80)
            out.append(bigEndian: v)
        case .byte(let v):
            out.append(contentsOf: [0x51, UInt8(bitPattern: v)])
        case .short(let v):
            out.append(0x61)
            out.append(bigEndian: UInt16(bitPattern: v))
        case .int(let v):
            out.append(0x71)
            out.append(bigEndian: UInt32(bitPattern: v))
        case .long(let v):
            out.append(0x81)
            out.append(bigEndian: UInt64(bitPattern: v))
        case .float(let v):
            out.append(0x72)
            out.append(bigEndian: v.bitPattern)
        case .double(let v):
            out.append(0x82)
            out.append(bigEndian: v.bitPattern)
        case .decimal32(let v):
            try AMQPValue.fixed(&out, 0x74, v, 4, "a decimal32")
        case .decimal64(let v):
            try AMQPValue.fixed(&out, 0x84, v, 8, "a decimal64")
        case .decimal128(let v):
            try AMQPValue.fixed(&out, 0x94, v, 16, "a decimal128")
        case .char(let v):
            out.append(0x73)
            out.append(bigEndian: v.value)
        case .timestamp(let v):
            out.append(0x83)
            out.append(bigEndian: UInt64(bitPattern: milliseconds(v)))
        case .uuid(let v):
            out.append(0x98)
            withUnsafeBytes(of: v.uuid) { out.append(contentsOf: $0) }
        case .binary(let v):
            AMQPValue.variable(&out, 0xA0, 0xB0, v)
        case .string(let v):
            AMQPValue.variable(&out, 0xA1, 0xB1, Data(v.utf8))
        case .symbol(let v):
            guard v.unicodeScalars.allSatisfy(\.isASCII) else {
                throw Lib.inval("the symbol \"\(v)\" is not ASCII")
            }
            AMQPValue.variable(&out, 0xA3, 0xB3, Data(v.utf8))
        case .list(let items):
            if items.isEmpty {
                out.append(0x45)
                return
            }
            var body = Data()
            for item in items {
                try item.encode(into: &body, symbolKeys: symbolKeys)
            }
            AMQPValue.compound(&out, 0xD0, items.count, body)
        case .map(let map):
            var body = Data()
            for entry in map.entries {
                var key = entry.key
                if symbolKeys, case .string(let text) = key {
                    key = .symbol(text)
                }
                try key.encode(into: &body, symbolKeys: symbolKeys)
                try entry.value.encode(into: &body, symbolKeys: symbolKeys)
            }
            AMQPValue.compound(&out, 0xD1, 2 * map.entries.count, body)
        case .described(let descriptor, let value):
            out.append(0x00)
            try descriptor.encode(into: &out, symbolKeys: symbolKeys)
            try value.encode(into: &out, symbolKeys: symbolKeys)
        }
    }

    private static func fixed(_ out: inout Data, _ code: UInt8, _ octets: Data, _ width: Int, _ what: String) throws {
        guard octets.count == width else {
            throw Lib.inval("\(what) is \(width) octets, not \(octets.count)")
        }
        out.append(code)
        out.append(octets)
    }

    private static func variable(_ out: inout Data, _ small: UInt8, _ large: UInt8, _ octets: Data) {
        if octets.count < 256 {
            out.append(contentsOf: [small, UInt8(octets.count)])
        } else {
            out.append(large)
            out.append(bigEndian: UInt32(octets.count))
        }
        out.append(octets)
    }

    /// A list32 or map32 of `count` elements.
    private static func compound(_ out: inout Data, _ code: UInt8, _ count: Int, _ body: Data) {
        out.append(code)
        out.append(bigEndian: UInt32(body.count + 4))
        out.append(bigEndian: UInt32(count))
        out.append(body)
    }
}

/// `date` in whole milliseconds since the epoch, rounded to the nearest.
func milliseconds(_ date: Date) -> Int64 {
    let ms = (date.timeIntervalSince1970 * 1000).rounded()
    if ms >= 9.2e18 {
        return .max
    }
    if ms <= -9.2e18 {
        return .min
    }
    return Int64(ms)
}

/// The date `ms` milliseconds after the epoch.
func date(milliseconds ms: Int64) -> Date {
    Date(timeIntervalSince1970: Double(ms) / 1000)
}

extension AMQPValue: ExpressibleByStringLiteral, ExpressibleByIntegerLiteral, ExpressibleByFloatLiteral,
    ExpressibleByBooleanLiteral, ExpressibleByArrayLiteral, ExpressibleByDictionaryLiteral
{
    public init(stringLiteral value: String) {
        self = .string(value)
    }

    public init(integerLiteral value: Int64) {
        self = .long(value)
    }

    public init(floatLiteral value: Double) {
        self = .double(value)
    }

    public init(booleanLiteral value: Bool) {
        self = .bool(value)
    }

    public init(arrayLiteral elements: AMQPValue...) {
        self = .list(elements)
    }

    public init(dictionaryLiteral elements: (AMQPValue, AMQPValue)...) {
        self = .map(AMQPMap(elements.map { AMQPMap.Entry(key: $0.0, value: $0.1) }))
    }
}

/// An AMQP map in the order of its encoding: any value is a key, a binary
/// or a list too. A `.string` and a `.symbol` of the same text are the same
/// key for the subscript, as a Python dict has it; every other key compares
/// as a value.
public struct AMQPMap: Sendable, Hashable, ExpressibleByDictionaryLiteral, CustomStringConvertible {
    /// One entry.
    public struct Entry: Sendable, Hashable {
        public var key: AMQPValue
        public var value: AMQPValue

        public init(key: AMQPValue, value: AMQPValue) {
            self.key = key
            self.value = value
        }
    }

    /// The entries, in order.
    public var entries: [Entry]

    public init(_ entries: [Entry] = []) {
        self.entries = entries
    }

    public init(dictionaryLiteral elements: (AMQPValue, AMQPValue)...) {
        entries = elements.map { Entry(key: $0.0, value: $0.1) }
    }

    /// The value of `key`, nil when the map has none. Setting replaces the
    /// value of the entry the key finds, or appends one; nil removes it.
    public subscript(key: AMQPValue) -> AMQPValue? {
        get {
            entries.first { AMQPMap.same($0.key, key) }?.value
        }
        set {
            let index = entries.firstIndex { AMQPMap.same($0.key, key) }
            switch (index, newValue) {
            case (let index?, let value?):
                entries[index].value = value
            case (let index?, nil):
                entries.remove(at: index)
            case (nil, let value?):
                entries.append(Entry(key: key, value: value))
            case (nil, nil):
                break
            }
        }
    }

    /// The keys, in order.
    public var keys: [AMQPValue] {
        entries.map(\.key)
    }

    public var count: Int {
        entries.count
    }

    public var isEmpty: Bool {
        entries.isEmpty
    }

    public var description: String {
        "{" + entries.map { "\($0.key): \($0.value)" }.joined(separator: ", ") + "}"
    }

    private static func same(_ a: AMQPValue, _ b: AMQPValue) -> Bool {
        if let at = a.text, let bt = b.text {
            return at == bt
        }
        return a == b
    }
}

/// Reads one value front to back.
private struct ValueReader {
    let bytes: [UInt8]
    var at = 0

    init(_ bytes: [UInt8]) {
        self.bytes = bytes
    }

    static let short = AMQPError.decode("a value is cut short")

    mutating func take(_ n: Int) throws -> ArraySlice<UInt8> {
        guard n >= 0, n <= bytes.count - at else {
            throw ValueReader.short
        }
        defer { at += n }
        return bytes[at..<at + n]
    }

    mutating func byte() throws -> UInt8 {
        try take(1).first!
    }

    mutating func value() throws -> AMQPValue {
        let code = try byte()
        if code == 0x00 {
            let descriptor = try value()
            return .described(descriptor, try value())
        }
        return try value(of: code)
    }

    /// The octets of the fixed-width constructors.
    static let width: [UInt8: Int] = [
        0x50: 1, 0x51: 1, 0x52: 1, 0x53: 1, 0x54: 1, 0x55: 1, 0x56: 1,
        0x60: 2, 0x61: 2,
        0x70: 4, 0x71: 4, 0x72: 4, 0x73: 4, 0x74: 4,
        0x80: 8, 0x81: 8, 0x82: 8, 0x83: 8, 0x84: 8,
        0x94: 16, 0x98: 16,
    ]

    /// The value of the constructor `code`, whose octets follow.
    mutating func value(of code: UInt8) throws -> AMQPValue {
        switch code {
        case 0x40: return .null
        case 0x41: return .bool(true)
        case 0x42: return .bool(false)
        case 0x43: return .uint(0)
        case 0x44: return .ulong(0)
        case 0x45: return .list([])
        default: break
        }
        if let n = ValueReader.width[code] {
            return try ValueReader.fixed(code, Array(try take(n)))
        }
        switch code {
        case 0xA0, 0xA1, 0xA3, 0xB0, 0xB1, 0xB3:
            let n = try size(wide: code >= 0xB0)
            let octets = Data(try take(n))
            switch code {
            case 0xA0, 0xB0:
                return .binary(octets)
            default:
                guard let text = String(data: octets, encoding: .utf8) else {
                    throw AMQPError.decode("a string is not UTF-8")
                }
                return code == 0xA1 || code == 0xB1 ? .string(text) : .symbol(text)
            }
        case 0xC0, 0xC1, 0xD0, 0xD1:
            return try compound(code)
        case 0xE0, 0xF0:
            return try array(wide: code == 0xF0)
        default:
            throw AMQPError.decode("the constructor 0x\(String(format: "%02x", code)) is not an AMQP type")
        }
    }

    static func fixed(_ code: UInt8, _ b: [UInt8]) throws -> AMQPValue {
        func be<T: FixedWidthInteger>(_: T.Type) -> T {
            b.reduce(T.zero) { $0 << 8 | T($1) }
        }
        switch code {
        case 0x50: return .ubyte(b[0])
        case 0x51: return .byte(Int8(bitPattern: b[0]))
        case 0x52: return .uint(UInt32(b[0]))
        case 0x53: return .ulong(UInt64(b[0]))
        case 0x54: return .int(Int32(Int8(bitPattern: b[0])))
        case 0x55: return .long(Int64(Int8(bitPattern: b[0])))
        case 0x56: return .bool(b[0] != 0)
        case 0x60: return .ushort(be(UInt16.self))
        case 0x61: return .short(Int16(bitPattern: be(UInt16.self)))
        case 0x70: return .uint(be(UInt32.self))
        case 0x71: return .int(Int32(bitPattern: be(UInt32.self)))
        case 0x72: return .float(Float(bitPattern: be(UInt32.self)))
        case 0x73:
            guard let scalar = Unicode.Scalar(be(UInt32.self)) else {
                throw AMQPError.decode("a char is not a Unicode scalar")
            }
            return .char(scalar)
        case 0x74: return .decimal32(Data(b))
        case 0x80: return .ulong(be(UInt64.self))
        case 0x81: return .long(Int64(bitPattern: be(UInt64.self)))
        case 0x82: return .double(Double(bitPattern: be(UInt64.self)))
        case 0x83: return .timestamp(date(milliseconds: Int64(bitPattern: be(UInt64.self))))
        case 0x84: return .decimal64(Data(b))
        case 0x94: return .decimal128(Data(b))
        default:
            let uuid = b.withUnsafeBytes { $0.loadUnaligned(as: uuid_t.self) }
            return .uuid(UUID(uuid: uuid))
        }
    }

    /// A one- or four-octet size or count.
    mutating func size(wide: Bool) throws -> Int {
        if !wide {
            return Int(try byte())
        }
        let n = try take(4).reduce(0) { $0 << 8 | Int($1) }
        guard n <= bytes.count else {
            throw ValueReader.short
        }
        return n
    }

    /// The octets of a compound or an array (its size counts the count and
    /// the elements) and its count.
    mutating func body(wide: Bool) throws -> (ValueReader, Int) {
        let n = try size(wide: wide)
        var inner = ValueReader(Array(try take(n)))
        let count = try inner.size(wide: wide)
        return (inner, count)
    }

    mutating func compound(_ code: UInt8) throws -> AMQPValue {
        var (inner, count) = try body(wide: code >= 0xD0)
        var items: [AMQPValue] = []
        items.reserveCapacity(min(count, inner.bytes.count))
        for _ in 0..<count {
            items.append(try inner.value())
        }
        if inner.at != inner.bytes.count {
            throw AMQPError.decode("a compound's size is not its elements'")
        }
        if code == 0xC0 || code == 0xD0 {
            return .list(items)
        }
        if count % 2 != 0 {
            throw AMQPError.decode("a map holds an odd number of values")
        }
        return .map(AMQPMap(stride(from: 0, to: count, by: 2).map { AMQPMap.Entry(key: items[$0], value: items[$0 + 1]) }))
    }

    mutating func array(wide: Bool) throws -> AMQPValue {
        var (inner, count) = try body(wide: wide)
        var element = try inner.byte()
        var descriptor: AMQPValue?
        if element == 0x00 {
            descriptor = try inner.value()
            element = try inner.byte()
        }
        var items: [AMQPValue] = []
        items.reserveCapacity(min(count, inner.bytes.count))
        for _ in 0..<count {
            let item = try inner.value(of: element)
            items.append(descriptor.map { .described($0, item) } ?? item)
        }
        if inner.at != inner.bytes.count {
            throw AMQPError.decode("an array's size is not its elements'")
        }
        return .list(items)
    }
}

extension Data {
    mutating func append<T: FixedWidthInteger>(bigEndian value: T) {
        Swift.withUnsafeBytes(of: value.bigEndian) { append(contentsOf: $0) }
    }
}

/// `value`'s encoding for the argument `name` of a C call, its string keys
/// symbols when `symbolKeys`; a refusal names the argument.
func encodedArgument(_ name: String, _ value: AMQPValue, symbolKeys: Bool) throws -> Data {
    do {
        return try value.encoded(symbolKeys: symbolKeys)
    } catch let failure as AMQPError {
        throw AMQPError(code: failure.code, message: "\(name): \(failure.message)")
    }
}

/// The value of octets a getter returned, nil for none.
func decoded(_ octets: Data?) throws -> AMQPValue? {
    try octets.map(AMQPValue.decode)
}

/// The map octets a getter returned encode, nil for none.
func decodedMap(_ octets: Data?) throws -> AMQPMap? {
    guard let value = try decoded(octets) else {
        return nil
    }
    guard case .map(let map) = value else {
        throw AMQPError.decode("a \(value) where a map belongs")
    }
    return map
}
