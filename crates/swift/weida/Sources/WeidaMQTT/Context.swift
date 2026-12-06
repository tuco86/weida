import CWeida
import Foundation
import WeidaCore

/// Owns a reactor, the library's, on which every connection made from it
/// runs; no Swift task drives it. The reactor shuts down in the background
/// once the context and every client, events and authenticator made from it
/// are released (R13), so closing the context first is fine.
public final class Context: Sendable, CustomStringConvertible {
    let handle: Handle

    /// A context owning a reactor of `workerThreads` threads, one per
    /// active processor for nil; fewer than one is `.invalidArgument`.
    public init(workerThreads: Int? = nil) throws {
        let threads = workerThreads ?? ProcessInfo.processInfo.activeProcessorCount
        if threads < 1 {
            throw Lib.inval("the worker threads are at least one")
        }
        var out: OpaquePointer?
        try check(weida_mqtt_context_owned(UInt64(threads), &out))
        handle = Handle(out) { weida_mqtt_context_drop($0) }
    }

    /// Always throws `.runtime`: libweida_mqtt owns its reactor and has no
    /// constructor that joins an ambient one, and a Swift program has none
    /// to join. Kept so that a caller who looks for it learns why.
    public static func current() throws -> Context {
        throw MQTTError(code: .runtime, reason: -1, message: "there is no ambient reactor: a Context owns its own")
    }

    /// Connects to `address` (`host:port` or `[v6]:port`), sends CONNECT
    /// and returns the client and its events once the CONNACK arrived.
    ///
    /// Without `session` the connection runs on a session of its own, which
    /// `Client.session` hands out for a later connect to resume. With one
    /// the caller holds, a later reconnect on it is a resumption: the
    /// unacknowledged QoS 1 and 2 exchanges are the session's, so they
    /// survive the connection and are retransmitted on the next one, once,
    /// just after a CONNACK with Session Present 1 ([MQTT-4.4.0-1]). There is
    /// no retry timer. Reconnect with the same options (`cleanStart` false
    /// and a `sessionExpiry`).
    ///
    /// `authenticator` answers the server's AUTH rounds when `options` name
    /// an `authenticationMethod`; its requests must be served while this
    /// waits (`Authenticator`). The connect then fails with
    /// `.authenticationFailed` when a round is refused, its `cause` the
    /// authenticator's; a connect that fails closes the authenticator.
    ///
    /// The options are built and validated before anything starts.
    /// Cancelling the task aborts the connect after one last attempt.
    public func connect(
        _ address: String,
        session: Session? = nil,
        options: ConnectOptions = ConnectOptions(),
        authenticator: Authenticator? = nil
    ) async throws -> (Client, Events) {
        let built = try options.build()
        defer { weida_mqtt_connect_options_drop(built) }
        var op: OpaquePointer?
        try Lib.withCString(address, argument: "the address") { caddress in
            try authenticator?.claim()
            do {
                let handles = [handle] + [session?.handle, authenticator?.queue.handle].compactMap { $0 }
                try Handle.callAll(handles) { pointers in
                    var rest = pointers.dropFirst()
                    let s = session == nil ? nil : rest.popFirst()
                    let a = authenticator == nil ? nil : rest.popFirst()
                    try check(weida_mqtt_client_connect_full(pointers[0], caddress, built, s, a, &op))
                }
            } catch {
                authenticator?.close()
                throw error
            }
        }
        defer { weida_mqtt_client_connect_op_drop(op) }
        let connected: (client: OpaquePointer, events: OpaquePointer)
        do {
            connected = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_connect_op_fd(op, fd) }) {
                var client: OpaquePointer?
                var events: OpaquePointer?
                let status = weida_mqtt_client_connect_op_wait(op, 0, &client, &events)
                return try pending(status).map { _ in (client!, events!) }
            }
        } catch {
            authenticator?.close()
            throw authenticator?.caused(error) ?? error
        }
        let events = Events(connected.events)
        do {
            let client = try Client(connected.client, session: session, authenticator: authenticator)
            return (client, events)
        } catch {
            events.close()
            authenticator?.close()
            throw error
        }
    }

    /// Releases the caller's reference to the reactor, which lives on while
    /// anything made from it does; a connect started afterwards throws
    /// `.closed`, and so does one waiting on it.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Context()"
    }
}
