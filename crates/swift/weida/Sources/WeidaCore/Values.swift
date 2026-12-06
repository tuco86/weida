// Values between Swift and the C ABI (docs/c/README.md R2, R7): strings and
// bytes in and out, string arrays, durations, lists, optional outs, owned
// text handles. Call a C function in a statement of its own and read what
// it wrote after it, never in the same expression.

import Foundation

extension Library {
    /// Runs `body` with `string` as a C string for one call. A string with a
    /// NUL in it is EINVAL naming `argument` ("a topic holds a NUL byte"),
    /// where C would see it cut short.
    package static func withCString<T>(
        _ string: String,
        argument: String = "a string",
        _ body: (UnsafePointer<CChar>) throws -> T
    ) throws -> T {
        if string.utf8.contains(0) {
            throw inval("\(argument) holds a NUL byte")
        }
        return try string.withCString(body)
    }

    /// `withCString` for an optional string in: NULL for nil.
    package static func withOptionalCString<T>(
        _ string: String?,
        argument: String = "a string",
        _ body: (UnsafePointer<CChar>?) throws -> T
    ) throws -> T {
        guard let string else {
            return try body(nil)
        }
        return try withCString(string, argument: argument) { try body($0) }
    }

    /// Runs `body` with `strings` as a `const char *const *` and its count
    /// (mqtt's unsubscribe, weida's names); a NUL in one is EINVAL naming
    /// `argument`.
    package static func withCStrings<T>(
        _ strings: [String],
        argument: String = "a string",
        _ body: (UnsafePointer<UnsafePointer<CChar>?>?, Int) throws -> T
    ) throws -> T {
        if strings.contains(where: { $0.utf8.contains(0) }) {
            throw inval("\(argument) holds a NUL byte")
        }
        let copies = strings.map { strdup($0) }
        defer { copies.forEach { free($0) } }
        return try copies.map { UnsafePointer($0) }.withUnsafeBufferPointer {
            try body($0.baseAddress, $0.count)
        }
    }

    /// Runs `body` with the file system path of the file URL `url`; a URL
    /// that is not a file URL is EINVAL.
    package static func withFilePath<T>(_ url: URL, _ body: (UnsafePointer<CChar>) throws -> T) throws -> T {
        guard url.isFileURL else {
            throw inval("\(url) is not a file URL")
        }
        return try url.withUnsafeFileSystemRepresentation { path in
            guard let path else {
                throw inval("\(url) has no file system representation")
            }
            return try body(path)
        }
    }

    /// `duration` in whole milliseconds, rounded to the nearest, for a
    /// library's `_ms` argument; the longest for one beyond it. A negative
    /// duration is EINVAL naming `argument`.
    package static func millis(_ duration: Duration, argument: String) throws -> Int64 {
        let (seconds, attoseconds) = duration.components
        if seconds < 0 || attoseconds < 0 {
            throw inval("\(argument) is negative")
        }
        let (whole, over) = seconds.multipliedReportingOverflow(by: 1000)
        let (total, overAgain) = whole.addingReportingOverflow(
            (attoseconds + 500_000_000_000_000) / 1_000_000_000_000_000)
        return over || overAgain ? .max : total
    }

    /// `millis` for an optional duration in: -1 (R7: none) for nil.
    package static func optionalMillis(_ duration: Duration?, argument: String) throws -> Int64 {
        guard let duration else {
            return -1
        }
        return try millis(duration, argument: argument)
    }
}

/// A library's `_us` value out as a duration.
package func micros(_ us: UInt64) -> Duration {
    .microseconds(us)
}

/// Copies a string a handle lends (R7: its exact length written to
/// `len_out`) or the text an out-parameter points to; nil for NULL.
package func string(_ pointer: UnsafePointer<CChar>?, _ length: Int) -> String? {
    guard let pointer else {
        return nil
    }
    return String(decoding: UnsafeRawBufferPointer(start: pointer, count: length), as: UTF8.self)
}

/// Copies `length` bytes at `pointer` (bytes a handle lends, or an
/// out-parameter such as zmq's `const uint8_t **`) into a Data; empty for
/// NULL.
package func bytes(_ pointer: UnsafePointer<UInt8>?, _ length: Int) -> Data {
    guard let pointer, length > 0 else {
        return Data()
    }
    return Data(bytes: pointer, count: length)
}

/// Copies optional bytes a handle lends (R7: NULL when absent, a non-NULL
/// pointer with length 0 for an empty value): nil for NULL, so an empty
/// value stays empty and not absent.
package func optionalBytes(_ pointer: UnsafePointer<UInt8>?, _ length: Int) -> Data? {
    pointer.map { bytes($0, length) }
}

/// Runs `body` with `data`'s bytes and count for a C call that only reads
/// them for that call (R7: bytes in). An empty `data` is a non-NULL pointer
/// with count 0, which R7 tells from NULL, none.
package func withBytes<T>(_ data: Data, _ body: (UnsafePointer<UInt8>?, Int) throws -> T) rethrows -> T {
    try data.withUnsafeBytes { raw in
        if let base = raw.bindMemory(to: UInt8.self).baseAddress {
            return try body(base, raw.count)
        }
        return try withUnsafePointer(to: UInt8(0)) { try body($0, 0) }
    }
}

/// `withBytes` for optional bytes in: NULL and 0 for nil (R7: none), as
/// `withBytes` for a value, an empty one included.
package func withOptionalBytes<T>(_ data: Data?, _ body: (UnsafePointer<UInt8>?, Int) throws -> T) rethrows -> T {
    guard let data else {
        return try body(nil, 0)
    }
    return try withBytes(data, body)
}

/// The `count` items `at(i)` returns, in order: a list handle read whole
/// (zmq's byte lists, http's field lists, nng's pipe infos, weida's peer
/// chain).
package func list<T>(_ count: Int, _ at: (Int) throws -> T) rethrows -> [T] {
    var items: [T] = []
    items.reserveCapacity(count)
    for i in 0..<count {
        items.append(try at(i))
    }
    return items
}

/// An optional value out (R2: 1 and `*out` when present, 0 when absent):
/// what `get` writes into `initial`'s place when it answers 1, else nil.
package func present<V>(_ initial: V, _ get: (UnsafeMutablePointer<V>) -> Int32) -> V? {
    var value = initial
    let status = get(&value)
    return status == 1 ? value : nil
}

/// The text an owned text handle holds (mqtt's and http's `text`), copied,
/// and the handle dropped: `takeString(t, data: weida_mqtt_text_data, drop:
/// weida_mqtt_text_drop)`. "" for NULL text.
package func takeString(
    _ handle: OpaquePointer?,
    data: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<CChar>?,
    drop: (OpaquePointer?) -> Void
) -> String {
    defer { drop(handle) }
    var length = 0
    let pointer = data(handle, &length)
    return string(pointer, length) ?? ""
}

/// The bytes an owned bytes handle holds (amqp's `bytes`), copied, and the
/// handle dropped.
package func takeBytes(
    _ handle: OpaquePointer?,
    data: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<UInt8>?,
    drop: (OpaquePointer?) -> Void
) -> Data {
    defer { drop(handle) }
    var length = 0
    let pointer = data(handle, &length)
    return bytes(pointer, length)
}
