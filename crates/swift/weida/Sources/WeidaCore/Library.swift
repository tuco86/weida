// WeidaCore: what every Swift target of the package shares (README.md
// beside this file is the contract a target follows). Each target binds one
// C library of the archive libweida_full.a (weida, weida_mqtt, ...) and
// names it to WeidaCore through a type conforming to `Library`.

import CWeida
import Foundation

/// The status codes of the C ABI's own, the same in every library of the
/// archive (docs/c/README.md R9), positive.
package enum ABI {
    package static let again = WEIDA_EAGAIN
    package static let intr = WEIDA_EINTR
    package static let inval = WEIDA_EINVAL
    package static let closed = WEIDA_ECLOSED
    package static let panic = WEIDA_EPANIC
}

/// One C library of the archive as WeidaCore sees it: how a status of its
/// becomes the target's error. A target declares one conforming type
/// (`enum Lib: Library`) and passes it to every generic part of WeidaCore;
/// its metatype crosses tasks with the waits and queues that name it.
package protocol Library: SendableMetatype {
    /// The target's public error type.
    associatedtype Failure: Error

    /// The library's prefix (`weida`, `weida_mqtt`), for the messages of
    /// WeidaCore's own failures.
    static var name: String { get }

    /// The failure `status` (negative) stands for, with the record this
    /// thread holds (R9). Called right after the failing C call, in the same
    /// synchronous function, so that no other call on this thread replaced
    /// the record.
    static func failure(status: Int32) -> Failure

    /// A failure the Swift side finds itself, with the positive ABI code
    /// `code` (`ABI.inval`, `ABI.closed`) and `message`, nil for the code's
    /// description.
    static func failure(code: Int32, message: String?) -> Failure

    /// Whether `status` is the ABI's "not yet": `-EAGAIN` from a try or an
    /// op wait that would block. By default every `-EAGAIN`; libweida_zmq's
    /// own EAGAIN (an expired `ZMQ_RCVTIMEO`, a `ZMQ_DONTWAIT` that found
    /// nothing) carries libzmq's errno name and is a failure, so zmq's
    /// target answers false when `weida_zmq_last_error_errno()` names one.
    static func notYet(_ status: Int32) -> Bool

    /// The failure of a certificate that does not parse: EINVAL by default;
    /// weida's is `.tls`.
    static func badCertificate(_ message: String) -> Failure

    /// The failure of a system call of WeidaCore's own (duplicating a
    /// readiness descriptor): a `POSIXError` by default; weida's is `.io`.
    static func systemFailure(_ message: String, errno: Int32) -> any Error
}

extension Library {
    package static func notYet(_ status: Int32) -> Bool {
        status == -ABI.again
    }

    package static func badCertificate(_ message: String) -> Failure {
        inval(message)
    }

    package static func systemFailure(_ message: String, errno code: Int32) -> any Error {
        POSIXError(
            POSIXErrorCode(rawValue: code) ?? .EIO,
            userInfo: [NSLocalizedDescriptionKey: "\(name): \(message): errno \(code)"])
    }

    /// The ECLOSED of a handle closed or consumed before the call.
    package static var closed: Failure {
        failure(code: ABI.closed, message: nil)
    }

    /// An EINVAL the Swift side finds itself (a NUL in a string, a negative
    /// duration, arguments that exclude each other).
    package static func inval(_ message: String) -> Failure {
        failure(code: ABI.inval, message: message)
    }

    /// Throws the failure of `status` when it is negative.
    package static func check(_ status: Int32) throws {
        if status < 0 {
            throw failure(status: status)
        }
    }

    /// One try's status: nil for "not yet" (`notYet`: the next try may
    /// wait), the status when it is not negative, otherwise thrown with the
    /// record.
    package static func pending(_ status: Int32) throws -> Int32? {
        if notYet(status) {
            return nil
        }
        try check(status)
        return status
    }
}
