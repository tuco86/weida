// weida's ZeroMQ (ZMTP 3.1) for Swift: the module WeidaZMQ over the C ABI
// libweida_zmq (docs/c/zmq.md), whose functions it links from libweida_full.a
// through the C module CWeida, with no libzmq in it. Its API is the Python
// package weida_zmq's in Swift's idiom (docs/libraries/zmq-swift.md): a
// Context owns the reactor, eleven socket classes and the ten halves `split`
// makes have what their pattern has (a PubSocket has no `recv`), every method
// that waits is `async throws`, a monitor is an AsyncSequence of typed events,
// and a failure is a ZMQError whose `kind` is the Python package's exception
// class, libzmq's errno name.
//
//     let context = try Context()
//     let server = try RepSocket(context)
//     let client = try ReqSocket(context)
//     let endpoint = try await server.bind("tcp://127.0.0.1:0")   // the chosen port
//     try await client.connect(endpoint)
//     try await client.send(Multipart(Data("Hello".utf8)))
//     let request = try await server.recv()
//     _ = try await server.send(Multipart(Data("World".utf8)))
//     let reply = try await client.recv()
//
// No call blocks in C: every C call only tries, and a call that would block
// suspends its task on the handle's readiness descriptor until the next try
// can succeed, the task is cancelled, or the socket is closed (WeidaCore).

import CWeida
import WeidaCore

/// libweida_zmq as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_zmq"

    static func failure(status: Int32) -> ZMQError {
        ZMQError(status: status)
    }

    static func failure(code: Int32, message: String?) -> ZMQError {
        let code = ZMQError.Code(rawValue: code)
        return ZMQError(code: code, errno: nil, message: message ?? code.description)
    }

    /// "Not yet" is `-WEIDA_ZMQ_EAGAIN` with no errno name in the record: a
    /// try or an op that would block, a plain call on a socket an op holds.
    /// The library's own EAGAIN (an expired `ZMQ_RCVTIMEO` or
    /// `ZMQ_SNDTIMEO`, a `ZMQ_DONTWAIT` call that found no room, a monitor
    /// that dropped events) names `EAGAIN` and is the failure it is.
    static func notYet(_ status: Int32) -> Bool {
        status == -ABI.again && weida_zmq_last_error_errno() == nil
    }
}

/// A libweida_zmq handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil for "not yet" (the next try may wait), the status
/// when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_zmq, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_zmq_version())
}

/// `ZMQ_LINGER` as a finite budget: how long a context's shutdown waits for
/// its sockets, by default (libzmq's is infinite).
public let defaultCloseBudget = Duration.milliseconds(WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS)

/// `ZMQ_MAXMSGSIZE`'s default, in bytes: finite, where libzmq's is "no limit".
public let defaultMaxMessageSize = Int(WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE)

/// `ZMQ_MAX_SOCKETS`'s default.
public let defaultMaxSockets = Int(WEIDA_ZMQ_DEFAULT_MAX_SOCKETS)

/// The events a monitor holds before it drops the oldest.
public let monitorCapacity = Int(WEIDA_ZMQ_MONITOR_CAPACITY)

/// Where a ZAP handler binds its REP socket (27/ZAP):
/// `inproc://zeromq.zap.01`.
public let zapEndpoint = String(cString: weida_zmq_zap_endpoint())
