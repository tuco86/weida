import CWeida
import WeidaCore

/// A failure of libweida_nng, with the record the failing call left on its
/// thread (docs/c/README.md R9).
///
/// `kind` is what failed, named as the Python package's exception class for
/// it, which is NNG's errno (docs/libraries/nng-py.md): a caller branches on
/// it where Python writes `except weida_nng.ESTATE`, `catch let e as NNGError
/// where e.kind == .state`. `code` is the library's status code.
public struct NNGError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_nng, positive: the 23 variants of the
    /// library's error in declaration order (docs/c/nng.md, "Errors"), then
    /// the ABI's own five codes. Four variants are named like an ABI code and
    /// mean something else: `objectClosed` is NNG's ECLOSED (the socket was
    /// closed by `closeSocket()` or a shutdown) where `closed` is the ABI's
    /// (the handle was released), `invalidValue` NNG's EINVAL where `inval` is
    /// a value refused before the library saw it, `wouldBlock` NNG's EAGAIN
    /// where `again` is a wait giving up, and `interrupted` NNG's EINTR where
    /// `intr` is a signal. A struct rather than an enum, so that a code of a
    /// newer library is a value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let state = Code(rawValue: WEIDA_NNG_ESTATE)
        public static let timedOut = Code(rawValue: WEIDA_NNG_ETIMEDOUT)
        public static let objectClosed = Code(rawValue: WEIDA_NNG_EOBJECT_CLOSED)
        public static let msgSize = Code(rawValue: WEIDA_NNG_EMSGSIZE)
        public static let connRefused = Code(rawValue: WEIDA_NNG_ECONNREFUSED)
        public static let connAborted = Code(rawValue: WEIDA_NNG_ECONNABORTED)
        public static let connReset = Code(rawValue: WEIDA_NNG_ECONNRESET)
        public static let unreachable = Code(rawValue: WEIDA_NNG_EUNREACHABLE)
        public static let addrInUse = Code(rawValue: WEIDA_NNG_EADDRINUSE)
        public static let addrInval = Code(rawValue: WEIDA_NNG_EADDRINVAL)
        public static let notSup = Code(rawValue: WEIDA_NNG_ENOTSUP)
        public static let invalidValue = Code(rawValue: WEIDA_NNG_EINVALID_VALUE)
        public static let wouldBlock = Code(rawValue: WEIDA_NNG_EWOULD_BLOCK)
        public static let proto = Code(rawValue: WEIDA_NNG_EPROTO)
        public static let peerAuth = Code(rawValue: WEIDA_NNG_EPEERAUTH)
        public static let perm = Code(rawValue: WEIDA_NNG_EPERM)
        public static let noEnt = Code(rawValue: WEIDA_NNG_ENOENT)
        public static let readOnly = Code(rawValue: WEIDA_NNG_EREADONLY)
        public static let writeOnly = Code(rawValue: WEIDA_NNG_EWRITEONLY)
        public static let canceled = Code(rawValue: WEIDA_NNG_ECANCELED)
        public static let interrupted = Code(rawValue: WEIDA_NNG_EINTERRUPTED)
        public static let noFiles = Code(rawValue: WEIDA_NNG_ENOFILES)
        public static let sysErr = Code(rawValue: WEIDA_NNG_ESYSERR)
        /// The ABI's own codes (R9).
        public static let again = Code(rawValue: WEIDA_NNG_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_NNG_EINTR)
        public static let inval = Code(rawValue: WEIDA_NNG_EINVAL)
        public static let closed = Code(rawValue: WEIDA_NNG_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_NNG_EPANIC)

        /// The 28 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .state, .timedOut, .objectClosed, .msgSize, .connRefused, .connAborted, .connReset, .unreachable,
            .addrInUse, .addrInval, .notSup, .invalidValue, .wouldBlock, .proto, .peerAuth, .perm, .noEnt,
            .readOnly, .writeOnly, .canceled, .interrupted, .noFiles, .sysErr,
            .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_nng_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_nng_strerror(rawValue))
        }

        /// What a failure of this code is, Python's `_errors` table: the 19
        /// variants NNG names as NNG names them, the four named like ABI
        /// codes as NNG's names, the ABI's EAGAIN (the caller's own wait
        /// giving up) `.timedOut`, its EINTR `.interrupted`, and the other
        /// three of the ABI's own; `.nngError` for a code this package does
        /// not know.
        public var kind: Kind {
            NNGError.kinds[self] ?? .nngError
        }
    }

    /// What failed, named as the Python package's exception class for it
    /// (`rawValue`): NNG's errno for each of the library's 23 variants, three
    /// for the ABI's own codes that have no NNG name, and `nngError`, the
    /// base, for a code this package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        case state = "ESTATE"
        case timedOut = "ETIMEDOUT"
        case objectClosed = "ECLOSED"
        case msgSize = "EMSGSIZE"
        case connRefused = "ECONNREFUSED"
        case connAborted = "ECONNABORTED"
        case connReset = "ECONNRESET"
        case unreachable = "EUNREACHABLE"
        case addrInUse = "EADDRINUSE"
        case addrInval = "EADDRINVAL"
        case notSup = "ENOTSUP"
        case invalidValue = "EINVAL"
        case wouldBlock = "EAGAIN"
        case proto = "EPROTO"
        case peerAuth = "EPEERAUTH"
        case perm = "EPERM"
        case noEnt = "ENOENT"
        case readOnly = "EREADONLY"
        case writeOnly = "EWRITEONLY"
        case canceled = "ECANCELED"
        case interrupted = "EINTR"
        case noFiles = "ENOFILES"
        case sysErr = "ESYSERR"
        // The ABI's own codes that have no NNG name.
        case invalidArgument = "InvalidArgument"
        case closed = "Closed"
        case panic = "Panic"
        /// The base: a code this package does not know.
        case nngError = "NngError"
    }

    /// The kind of every code (`Code.kind`).
    static let kinds: [Code: Kind] = [
        .state: .state,
        .timedOut: .timedOut,
        .objectClosed: .objectClosed,
        .msgSize: .msgSize,
        .connRefused: .connRefused,
        .connAborted: .connAborted,
        .connReset: .connReset,
        .unreachable: .unreachable,
        .addrInUse: .addrInUse,
        .addrInval: .addrInval,
        .notSup: .notSup,
        .invalidValue: .invalidValue,
        .wouldBlock: .wouldBlock,
        .proto: .proto,
        .peerAuth: .peerAuth,
        .perm: .perm,
        .noEnt: .noEnt,
        .readOnly: .readOnly,
        .writeOnly: .writeOnly,
        .canceled: .canceled,
        .interrupted: .interrupted,
        .noFiles: .noFiles,
        .sysErr: .sysErr,
        .again: .timedOut,
        .intr: .interrupted,
        .inval: .invalidArgument,
        .closed: .closed,
        .panic: .panic,
    ]

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// The library's text without the `NNG_E...: ` it starts with, which is
    /// `condition` (Python's `cause`), or the code's description when the
    /// failure has none.
    public let message: String
    /// NNG's name for the failure (`"NNG_ESTATE"`); nil for the ABI's own
    /// codes and a failure the package found itself (Python's `condition`).
    public let condition: String?
    /// For a dial or listen whose pipe the socket's pipe-event gate refused
    /// because the loop serving it went away, why it went away
    /// (`PipeEventsStopped`, `CancellationError`, the failure that ended
    /// it): Python's `__cause__`.
    public internal(set) var cause: (any Error)?

    /// The error of the code `code` with the library's text and its
    /// condition; the text loses the `<condition>: ` it starts with.
    init(code: Code, message: String, condition: String?) {
        self.code = code
        kind = code.kind
        var text = message
        if let condition, text.hasPrefix(condition + ": ") {
            text.removeFirst(condition.count + 2)
        }
        self.message = text.isEmpty ? code.description : text
        self.condition = condition.flatMap { $0.isEmpty ? nil : $0 }
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let message = weida_nng_last_error_message().map { String(cString: $0) } ?? ""
        let condition = weida_nng_last_error_condition().map { String(cString: $0) }
        self.init(code: Code(rawValue: -status), message: message, condition: condition)
    }

    /// NNG's EAGAIN, for a `recvNowait` that found nothing (the ABI's own
    /// EAGAIN is a wait giving up, which `recvNowait` does not wait for).
    static var wouldBlock: NNGError {
        NNGError(code: .wouldBlock, message: "the operation would block", condition: "NNG_EAGAIN")
    }

    public var description: String {
        if let condition {
            return "weida_nng: \(condition): \(message)"
        }
        return "weida_nng: \(message)"
    }

    /// Equal in everything but `cause`, which is any error.
    public static func == (lhs: NNGError, rhs: NNGError) -> Bool {
        lhs.code == rhs.code && lhs.kind == rhs.kind && lhs.message == rhs.message && lhs.condition == rhs.condition
    }
}

/// The cause of a dial or listen whose pipe the gate rejected because the
/// loop serving the socket's pipe events stopped (a `break`, a `return` or a
/// `throw` out of its body) while it held a question it had not answered,
/// or before the question came.
public typealias PipeEventsStopped = ServingStopped
