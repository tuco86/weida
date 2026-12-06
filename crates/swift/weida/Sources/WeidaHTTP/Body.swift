import CWeida
import Foundation
import WeidaCore

/// A body that arrives (`BodyReader`): a response's or an exchange's, the
/// chunks as they were read off the connection. Read it by call (`next()`),
/// as an `AsyncSequence` (`for try await chunk in body`), or whole under a
/// cap (`read(max:)`); they may be mixed, and none loses a byte another
/// took. Close it when done: a body closed unread tells the connection the
/// caller is not reading it.
///
/// A `next()` whose task is cancelled loses nothing: the take stays in
/// flight in the library, its last attempt returns a chunk that arrived in
/// that instant, and otherwise the next call gets it. A `read(max:)` whose
/// task is cancelled, or a failure of the transport or the peer, leaves the
/// body unusable.
public final class Body: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Data

    let handle: Handle
    /// The length the sender declared; nil when it declared none (a
    /// chunked or close-delimited body). A body with nothing in it declares
    /// 0. Read when the body is taken: a take in flight lends the body away.
    public let contentLength: UInt64?

    init(_ pointer: OpaquePointer?) {
        contentLength = present(UInt64(0)) { weida_http_body_reader_content_length(pointer, $0) }
        handle = Handle(pointer) { weida_http_body_reader_drop($0) }
    }

    /// The next chunk (`BodyReader::chunk`): a copy of the bytes as they
    /// arrived, never empty; nil at the end of the body, and again after it.
    /// A failure of the transport or the peer is its `HTTPError`, after which
    /// the body is unusable.
    public func next() async throws -> Data? {
        let taken: Piece = try await handle.take(fd: weida_http_body_reader_fd) { r in
            var out: OpaquePointer?
            let status = weida_http_body_reader_chunk(r, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            guard let chunk = out else {
                return .end
            }
            return .chunk(takeChunk(chunk))
        }
        switch taken {
        case .chunk(let data): return data
        case .end: return nil
        }
    }

    /// The rest of the body, collected under the cap `max` bytes
    /// (`BodyReader::collect`); nil is no cap, said by name, as Python's
    /// `read(None)`. A rest that is, or turns out to be, longer is
    /// `.tooLarge` with the cap as `max`, refused from a declared length
    /// before anything is read. What a `next()` that was cancelled left in
    /// flight is the start of the result, so switching from chunks to a
    /// whole loses no byte.
    public func read(max: Int?) async throws -> Data {
        let cap: UInt64
        if let max {
            guard max >= 0 else {
                throw Lib.inval("the cap is negative")
            }
            cap = UInt64(max)
        } else {
            cap = .max
        }
        var op: OpaquePointer?
        try handle.call { try check(weida_http_body_reader_collect($0, cap, &op)) }
        defer { weida_http_body_reader_collect_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_http_body_reader_collect_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_http_body_reader_collect_op_wait(op, 0, &out)
            return try pending(status).map { _ in takeChunk(out) }
        }
    }

    /// The trailer fields once the body ended with some
    /// (`BodyReader::trailers`); nil before the end, while a `next()` is in
    /// flight, and for a body that ended with none.
    public var trailers: Fields? {
        get throws {
            try handle.call { r in
                var out: OpaquePointer?
                let status = weida_http_body_reader_trailers(r, &out)
                try check(status)
                return status == 1 ? Fields(taking: out) : nil
            }
        }
    }

    /// The chunks, over `next()`: the sequence ends at the end of the body
    /// and throws the failure that ended it otherwise. Leaving the loop
    /// loses nothing and leaves the body usable.
    public func makeAsyncIterator() -> AsyncThrowingStream<Data, any Error>.Iterator {
        stream { [self] in try await next() }.makeAsyncIterator()
    }

    /// Releases the body: a wait on it throws `.closed`, and a body not read
    /// to its end tells the connection the caller is not reading it.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Body()"
    }

    /// What one take yields: a chunk, or the end of the body.
    enum Piece: Sendable {
        case chunk(Data)
        case end
    }
}

/// Copies a chunk out and drops it; empty for NULL.
func takeChunk(_ chunk: OpaquePointer?) -> Data {
    defer { weida_http_chunk_drop(chunk) }
    var length = 0
    let data = weida_http_chunk_data(chunk, &length)
    return bytes(data, length)
}

/// A body that is sent (`BodyWriter`): a response's, made by
/// `Exchange.respondStream`. Its writes run in order, each returning once
/// its part reached the connection (waiting while there is no room or, on
/// HTTP/2 and HTTP/3, no flow-control credit), which is the backpressure.
/// Writing more than a declared `content-length`, finishing short of it, or
/// closing the writer unfinished aborts the message: on HTTP/1.1 the
/// connection is closed, on HTTP/2 and HTTP/3 the stream is reset, so the
/// peer sees an incomplete message rather than a complete wrong one. A write
/// or a finish that fails or whose task is cancelled leaves it unusable.
public final class BodyWriter: Sendable, CustomStringConvertible {
    let handle: Handle

    init(_ pointer: OpaquePointer) {
        handle = Handle(pointer) { weida_http_body_writer_drop($0) }
    }

    /// Sends `data` as the next part of the body (`BodyWriter::write`;
    /// copied now). `.protocolError` for a body on a message that has none
    /// (a response to HEAD, a 204, a 304) or past the declared
    /// `content-length`, which aborts the message; `.connectionClosed` once
    /// the connection is gone or the body was finished. An empty `data`
    /// sends nothing.
    public func write(_ data: Data) async throws {
        var op: OpaquePointer?
        try withBytes(data) { bytes, count in
            try handle.call { try check(weida_http_body_writer_write($0, bytes, count, &op)) }
        }
        defer { weida_http_body_writer_write_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_http_body_writer_write_op_fd(op, fd) }) {
            try pending(weida_http_body_writer_write_op_wait(op, 0))
        }
    }

    /// Ends the body, with `trailers` when not nil (`BodyWriter::finish`,
    /// `finish_with_trailers`; on HTTP/1.1 only a chunked body carries
    /// them, `.unsupported` otherwise). The writer is spent: a later `write`
    /// or `finish` is `.connectionClosed`. `.protocolError` short of a
    /// declared `content-length`.
    public func finish(trailers: Fields? = nil) async throws {
        var op: OpaquePointer?
        try withFields(trailers) { fields in
            try handle.call { w in
                if let fields {
                    try check(weida_http_body_writer_finish_with_trailers(w, fields, &op))
                } else {
                    try check(weida_http_body_writer_finish(w, &op))
                }
            }
        }
        defer { weida_http_body_writer_finish_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_http_body_writer_finish_op_fd(op, fd) }) {
            try pending(weida_http_body_writer_finish_op_wait(op, 0))
        }
    }

    /// Releases the writer; a body not finished is aborted.
    public func close() {
        handle.close()
    }

    public var description: String {
        "BodyWriter()"
    }
}
