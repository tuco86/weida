import CWeida
import Foundation
import WeidaCore

/// A raw socket of one protocol (`NNG_OPT_RAW`): the protocol header is the
/// application's. It takes and gives `Message` values, header and body,
/// names a pipe by its id, and has no contexts. It is the building block of
/// a forwarder: `device(_:_:)` forwards between two of them.
public final class RawSocket: Socket, @unchecked Sendable {
    /// Opens a raw socket of `protocol` on `context`; nil options are the
    /// defaults.
    public init(_ context: Context, protocol: SPProtocol, options: SocketOptions? = nil) throws {
        try super.init(context, rawKind, options) { c, o, out in
            weida_nng_raw_socket_open(c, `protocol`.rawValue, o, out)
        }
    }

    /// Sends `message` to whichever pipe the protocol picks and returns that
    /// pipe's id.
    @discardableResult
    public func send(_ message: Message) async throws -> UInt32 {
        var op: OpaquePointer?
        do {
            let built = try message.build()
            defer { weida_nng_message_drop(built) }
            try handle.call { try check(weida_nng_raw_socket_send($0, built, &op)) }
        }
        defer { weida_nng_raw_socket_send_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_nng_raw_socket_send_op_fd(op, fd) }) {
            var pipe: UInt32 = 0
            let status = weida_nng_raw_socket_send_op_wait(op, 0, &pipe)
            return try pending(status).map { _ in pipe }
        }
    }

    /// Sends `message` to the pipe named `pipe`.
    public func send(_ message: Message, to pipe: UInt32) async throws {
        var op: OpaquePointer?
        do {
            let built = try message.build()
            defer { weida_nng_message_drop(built) }
            try handle.call { try check(weida_nng_raw_socket_send_to($0, pipe, built, &op)) }
        }
        defer { weida_nng_raw_socket_send_to_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_nng_raw_socket_send_to_op_fd(op, fd) }) {
            try pending(weida_nng_raw_socket_send_to_op_wait(op, 0))
        }
    }

    /// Sends a copy of `message` to every pipe and reports what became of
    /// them. It never waits.
    @discardableResult
    public func sendToAll(_ message: Message) throws -> Broadcast {
        try toAll(message) { s, m, queued, dropped in weida_nng_raw_socket_send_to_all(s, m, queued, dropped) }
    }

    /// `sendToAll` to every pipe but `pipe`, which is what a forwarder wants
    /// for a message it just received on it.
    @discardableResult
    public func sendToAll(_ message: Message, excluding pipe: UInt32) throws -> Broadcast {
        try toAll(message) { s, m, queued, dropped in
            weida_nng_raw_socket_send_to_all_excluding(s, pipe, m, queued, dropped)
        }
    }

    private func toAll(
        _ message: Message,
        _ send: (OpaquePointer, OpaquePointer, UnsafeMutablePointer<Int>, UnsafeMutablePointer<Int>) -> Int32
    ) throws -> Broadcast {
        let built = try message.build()
        defer { weida_nng_message_drop(built) }
        var queued = 0
        var dropped = 0
        try handle.call { try check(send($0, built, &queued, &dropped)) }
        return Broadcast(queued: queued, dropped: dropped)
    }

    /// Receives the next message whole and the pipe it came in on: the body
    /// exactly as it arrived, the protocol's header words in front of it. A
    /// cancelled receive loses nothing.
    public func recv() async throws -> (pipe: UInt32, message: Message) {
        let (pipe, received): (UInt32, OpaquePointer) = try await handle.wait(fd: weida_nng_raw_socket_recv_fd) { s in
            var pipe: UInt32 = 0
            var out: OpaquePointer?
            let status = weida_nng_raw_socket_recv(s, 0, &pipe, &out)
            return try pending(status).map { _ in (pipe, out!) }
        }
        return (pipe, Message(taking: received))
    }
}

/// Forwards messages between two raw sockets until either is closed
/// (`closeSocket()`) or the task is cancelled, which stops the forwarding,
/// and returns how many messages it forwarded and dropped. The tag stack is
/// passed through and the PAIR v1 hop count bounded by `maxTTL`; `.notSup`
/// when the protocols do not pair. The device holds both sockets while it
/// runs: releasing a socket's Swift object does not stop it.
public func device(_ first: RawSocket, _ second: RawSocket) async throws -> (forwarded: UInt64, dropped: UInt64) {
    var op: OpaquePointer?
    try Handle.callAll([first.handle, second.handle]) { pointers in
        try check(weida_nng_device(pointers[0], pointers[1], &op))
    }
    defer {
        weida_nng_device_op_drop(op)
        withExtendedLifetime((first, second)) {}
    }
    return try await Lib.wait(owner: nil, fd: { _, fd in weida_nng_device_op_fd(op, fd) }) {
        var forwarded: UInt64 = 0
        var dropped: UInt64 = 0
        let status = weida_nng_device_op_wait(op, 0, &forwarded, &dropped)
        return try pending(status).map { _ in (forwarded, dropped) }
    }
}
