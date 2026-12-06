import CWeida
import Foundation
import WeidaCore

/// A socket's connection lifecycle (`zmq_socket_monitor`) as an
/// `AsyncSequence` of typed events: `for try await event in monitor`.
///
/// It ends when its socket is closed or gone, which is the end of the
/// sequence and not a failure (the library's `ENOTSOCK`, after a last
/// `.monitorStopped` where the mask asks for it). A monitor not read fast
/// enough holds `monitorCapacity` events and drops the oldest: the receive
/// that finds it throws the library's `EAGAIN` (`errno` `"EAGAIN"`), and the
/// sequence continues after it. A cancelled receive loses nothing.
public final class Monitor: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = MonitorEvent

    let handle: Handle

    init(_ pointer: OpaquePointer) {
        handle = Handle(pointer) { weida_zmq_monitor_drop($0) }
    }

    /// What one take yields: an event, or the end of the stream.
    enum Taken: Sendable {
        case event(MonitorEvent)
        case end
    }

    /// The next event, suspending until one arrives; nil once the monitored
    /// socket is gone.
    public func recv() async throws -> MonitorEvent? {
        let taken: Taken = try await handle.take(fd: weida_zmq_monitor_fd) { m in try Monitor.attempt(m, wait: true) }
        return Monitor.event(taken)
    }

    /// `ZMQ_DONTWAIT`: the next event if one is queued, `EAGAIN` if not; nil
    /// once the monitored socket is gone.
    public func recvNowait() throws -> MonitorEvent? {
        let taken: Taken = try handle.call { m in try Monitor.attempt(m, wait: false)! }
        return Monitor.event(taken)
    }

    /// A try of the stream: nil for "not yet" when `wait`, `EAGAIN` thrown
    /// otherwise.
    private static func attempt(_ m: OpaquePointer, wait: Bool) throws -> Taken? {
        var out: OpaquePointer?
        let status = weida_zmq_monitor_recv(m, 0, &out)
        if status == -WEIDA_ZMQ_ENOTSOCK {
            return .end
        }
        if wait {
            guard try pending(status) != nil else {
                return nil
            }
        } else {
            try check(status)
        }
        return .event(MonitorEvent(taking: out!))
    }

    private static func event(_ taken: Taken) -> MonitorEvent? {
        switch taken {
        case .event(let event): event
        case .end: nil
        }
    }

    /// The events, over `recv()`: each `next()` receives on the consuming
    /// task, so leaving the loop loses nothing and leaves the monitor usable.
    public func makeAsyncIterator() -> AsyncThrowingStream<MonitorEvent, any Error>.Iterator {
        stream { [self] in try await recv() }.makeAsyncIterator()
    }

    /// A second receiver of the same stream, which sees the events published
    /// from now on.
    public func resubscribe() throws -> Monitor {
        let made: OpaquePointer = try handle.call { m in
            var out: OpaquePointer?
            try check(weida_zmq_monitor_resubscribe(m, &out))
            return out!
        }
        return Monitor(made)
    }

    /// Writes the same events onto `pair` in libzmq's two-frame `inproc://`
    /// form (what the zguide's Espresso recipe reads; `MonitorEvent(decoding:)`
    /// reads it), until the monitored socket is gone, and returns then. It
    /// serves what is published from this call on. It holds `pair` while it
    /// runs, so plain calls on `pair` wait for it; cancelling the task gives
    /// `pair` back, and closing the monitor ends it with `.closed`.
    public func servePair(_ pair: PairSocket) async throws {
        let (op, mark) = try await pair.start { p, out in
            try handle.call { m in weida_zmq_monitor_serve_pair(m, p, out) }
        }
        defer {
            weida_zmq_monitor_serve_pair_op_drop(op)
            mark.end()
        }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_zmq_monitor_serve_pair_op_fd(op, fd) }) {
            try pending(weida_zmq_monitor_serve_pair_op_wait(op, 0))
        }
    }

    /// Releases the monitor: a receive waiting on it throws `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Monitor()"
    }
}
