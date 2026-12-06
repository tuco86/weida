// nanomsg/NNG's Scalability Protocols for Swift: the module WeidaNNG over the
// C ABI libweida_nng (docs/c/nng.md), whose functions it links from
// libweida_full.a through the C module CWeida. Its API is the Python package
// weida_nng's in Swift's idiom (docs/libraries/nng-swift.md): a Context owns
// the reactor, the eleven socket types and their contexts have the methods
// of what their protocol does, every method that waits is `async throws`,
// the pipe events are an AsyncSequence of questions the caller answers, and
// a failure is an NNGError whose `kind` is the Python package's exception
// class.
//
//     let context = try Context()
//     let server = try RepSocket(context)
//     let client = try ReqSocket(context)
//     let url = try await server.listen("tcp://127.0.0.1:0")   // the chosen port
//     try await client.dial(url)
//     try await client.send(Data("Hello".utf8))
//     let request = try await server.recv()
//     try await server.send(Data("World".utf8))
//     let reply = try await client.recv()
//
// No call blocks in C: every C call only tries, and a call that would block
// suspends its task on the handle's or op's readiness descriptor until the
// next try can succeed, the task is cancelled, or the handle is closed
// (WeidaCore).

import CWeida
import WeidaCore

/// libweida_nng as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_nng"

    static func failure(status: Int32) -> NNGError {
        NNGError(status: status)
    }

    static func failure(code: Int32, message: String?) -> NNGError {
        let code = NNGError.Code(rawValue: code)
        return NNGError(code: code, message: message ?? code.description, condition: nil)
    }
}

/// A libweida_nng handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_NNG_EAGAIN` (the next try may wait),
/// the status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_nng, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_nng_version())
}
