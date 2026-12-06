import CWeida
import WeidaCore

/// libweida as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida"

    static func failure(status: Int32) -> WeidaError {
        WeidaError(status: status)
    }

    static func failure(code: Int32, message: String?) -> WeidaError {
        guard let code = WeidaError.Code(rawValue: code) else {
            preconditionFailure("WeidaCore named the unknown code \(code)")
        }
        return WeidaError(code, message)
    }

    static func badCertificate(_ message: String) -> WeidaError {
        WeidaError(.tls, message)
    }

    static func systemFailure(_ message: String, errno: Int32) -> any Error {
        WeidaError(.io, "\(message): errno \(errno)")
    }
}

/// A libweida handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_EAGAIN` (the next try may wait), the
/// status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}
