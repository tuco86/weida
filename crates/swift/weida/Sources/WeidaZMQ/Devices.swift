// zmq_proxy and zmq_proxy_steerable over the sockets of this module. The
// loop is the library's: both directions, one message at a time, a capture
// socket that gets a copy of every message, and PAUSE, RESUME, TERMINATE and
// STATISTICS on a control socket. This file only gets the sockets into
// weida_zmq_proxy as the device ends the library makes of them.

import CWeida
import Foundation
import WeidaCore

/// `zmq_proxy`: moves messages both ways between `frontend` and `backend`,
/// one at a time, copying every message that crosses in either direction to
/// `capture` when one is given (the zguide's Espresso recipe), and returns
/// the counters it reached.
///
/// It runs until a socket goes away, a device's ordinary end: closing any of
/// its sockets (`close()`) ends it with `ENOTSOCK` at once, a side it only
/// writes to and the capture as well. Cancelling the task ends the device
/// and gives the sockets back (`CancellationError`). A side that does not
/// receive (a PUSH, a PUB) is never read, so a streamer, PULL in and PUSH
/// out, forwards. The sockets are held while it runs: a plain call on one of
/// them waits for the device to end. One socket cannot be two ends (`EINVAL`).
public func proxy(
    _ frontend: any DeviceEnd,
    _ backend: any DeviceEnd,
    capture: (any DeviceEnd)? = nil
) async throws -> ProxyStatistics {
    try await runDevice([frontend, backend, capture]) { devices, out in
        weida_zmq_proxy(devices[0], devices[1], devices[2], out)
    }
}

/// `zmq_proxy_steerable`: `proxy` with libzmq's control socket.
/// `ProxyControl.pause` sent to `control` stops reading both data sockets,
/// `.resume` reads again, `.statistics` is answered on `control` with the
/// eight counters (`ProxyStatistics(decoding:)`), and `.terminate` ends the
/// device, which returns its counters then. Only `STATISTICS` is answered:
/// the other three are told, not asked. libzmq takes a PAIR or a REP as the
/// control socket; REP is no device end here, so it is a PAIR.
public func proxySteerable(
    _ frontend: any DeviceEnd,
    _ backend: any DeviceEnd,
    control: any DeviceEnd,
    capture: (any DeviceEnd)? = nil
) async throws -> ProxyStatistics {
    try await runDevice([frontend, backend, capture, control]) { devices, out in
        weida_zmq_proxy_steerable(devices[0], devices[1], devices[2], devices[3], out)
    }
}

/// Makes a device end of every socket of `ends` (nil stays NULL), starts the
/// device with `start`, counts it on every socket it holds and waits for it.
private func runDevice(
    _ ends: [(any DeviceEnd)?],
    _ start: ([OpaquePointer?], UnsafeMutablePointer<OpaquePointer?>) -> Int32
) async throws -> ProxyStatistics {
    var devices: [OpaquePointer?] = []
    defer { devices.forEach { weida_zmq_device_drop($0) } }
    for end in ends {
        devices.append(try await end?.device())
    }
    var op: OpaquePointer?
    try check(start(devices, &op))
    // The device holds every socket it runs over: a plain call on one waits
    // for its end (Handle.access).
    let marks = ends.compactMap { $0?.handle.opStarted() }
    defer {
        weida_zmq_proxy_op_drop(op)
        marks.forEach { $0.end() }
    }
    return try await Lib.wait(owner: nil, fd: { _, fd in weida_zmq_proxy_op_fd(op, fd) }) {
        var out = weida_zmq_proxy_statistics()
        let status = weida_zmq_proxy_op_wait(op, 0, &out)
        return try pending(status).map { _ in ProxyStatistics(out) }
    }
}
