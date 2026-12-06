import CWeida
import WeidaCore

/// A failure of libweida_zmq, with the record the failing call left on its
/// thread (docs/c/README.md R9).
///
/// `kind` is what failed, named as the Python package's exception class for
/// it (docs/libraries/zmq-py.md): libzmq's errno name for each of the
/// library's codes, four for the C ABI's own. A caller branches on it where
/// Python writes `except weida_zmq.EFSM`: `catch let e as ZMQError where
/// e.kind == .EFSM`. `code` is the library's status code.
public struct ZMQError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_zmq, positive: the 18 codes of the
    /// library's error in declaration order (docs/c/zmq.md, "Errors"), then
    /// the ABI's own five. A struct rather than an enum, so that a code of a
    /// newer library is a value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let fsm = Code(rawValue: WEIDA_ZMQ_EFSM)
        public static let term = Code(rawValue: WEIDA_ZMQ_ETERM)
        public static let hostUnreach = Code(rawValue: WEIDA_ZMQ_EHOSTUNREACH)
        public static let mfile = Code(rawValue: WEIDA_ZMQ_EMFILE)
        /// The library's `EINVAL`: an endpoint, an option or a value it
        /// refuses (`WEIDA_ZMQ_EINVALID_VALUE`).
        public static let invalidValue = Code(rawValue: WEIDA_ZMQ_EINVALID_VALUE)
        public static let protoNoSupport = Code(rawValue: WEIDA_ZMQ_EPROTONOSUPPORT)
        public static let noCompatProto = Code(rawValue: WEIDA_ZMQ_ENOCOMPATPROTO)
        public static let acces = Code(rawValue: WEIDA_ZMQ_EACCES)
        public static let addrInUse = Code(rawValue: WEIDA_ZMQ_EADDRINUSE)
        public static let addrNotAvail = Code(rawValue: WEIDA_ZMQ_EADDRNOTAVAIL)
        public static let notSock = Code(rawValue: WEIDA_ZMQ_ENOTSOCK)
        /// The library's `EINTR`: a call the operating system interrupted
        /// (`WEIDA_ZMQ_EINTERRUPTED`).
        public static let interrupted = Code(rawValue: WEIDA_ZMQ_EINTERRUPTED)
        public static let mthread = Code(rawValue: WEIDA_ZMQ_EMTHREAD)
        public static let msgSize = Code(rawValue: WEIDA_ZMQ_EMSGSIZE)
        public static let notSup = Code(rawValue: WEIDA_ZMQ_ENOTSUP)
        public static let timedOut = Code(rawValue: WEIDA_ZMQ_ETIMEDOUT)
        public static let noEnt = Code(rawValue: WEIDA_ZMQ_ENOENT)
        public static let io = Code(rawValue: WEIDA_ZMQ_EIO)
        /// The ABI's own codes (R9): "would block" (the library's own
        /// EAGAIN too, with an errno name), a signal, a caller's mistake, a
        /// closed handle, a panic.
        public static let again = Code(rawValue: WEIDA_ZMQ_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_ZMQ_EINTR)
        public static let inval = Code(rawValue: WEIDA_ZMQ_EINVAL)
        public static let closed = Code(rawValue: WEIDA_ZMQ_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_ZMQ_EPANIC)

        /// The 23 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .fsm, .term, .hostUnreach, .mfile, .invalidValue, .protoNoSupport, .noCompatProto, .acces,
            .addrInUse, .addrNotAvail, .notSock, .interrupted, .mthread, .msgSize, .notSup, .timedOut,
            .noEnt, .io, .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_zmq_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_zmq_strerror(rawValue))
        }
    }

    /// What failed, named as the Python package's exception class
    /// (`rawValue`): libzmq's errno name for each of the library's codes and
    /// its would-block, the four classes of the C ABI's own codes, and
    /// `zmqError`, the base, for a code this package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        // The 19 errno names: the library's 18 codes and EAGAIN.
        case EAGAIN
        case EFSM
        case ETERM
        case EHOSTUNREACH
        case EMFILE
        case EINVAL
        case EPROTONOSUPPORT
        case ENOCOMPATPROTO
        case EACCES
        case EADDRINUSE
        case EADDRNOTAVAIL
        case ENOTSOCK
        case EINTR
        case EMTHREAD
        case EMSGSIZE
        case ENOTSUP
        case ETIMEDOUT
        case ENOENT
        case EIO
        // The ABI's own codes.
        /// `WEIDA_ZMQ_EINVAL`: a value the ABI refuses before the library
        /// sees it (a string with a NUL in it).
        case invalidArgument = "InvalidArgument"
        /// `WEIDA_ZMQ_ECLOSED`: the object was closed or consumed.
        case closed = "Closed"
        /// `WEIDA_ZMQ_EPANIC`: the library caught a panic.
        case panic = "Panic"
        /// `WEIDA_ZMQ_EINTR`: a signal reached a waiting thread.
        case interrupted = "Interrupted"
        /// The base: a code this package does not know.
        case zmqError = "ZmqError"
    }

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// libzmq's errno name the record carries (`weida_zmq_last_error_errno`):
    /// `"EAGAIN"` for the library's own would-block, nil for a failure of
    /// the ABI's own (a plain call that found its socket held by an op, a
    /// closed handle, a NUL in a string).
    public let errno: String?
    /// The library's text without its leading errno name (Python's
    /// `cause`), or the code's description when the failure has none.
    public let message: String

    /// The error of the code `code` with the record's errno name and text.
    init(code: Code, errno: String?, message: String) {
        self.code = code
        kind = ZMQError.kinds[code] ?? .zmqError
        self.errno = errno
        var text = message
        if let errno, text.hasPrefix(errno + ": ") {
            text.removeFirst(errno.count + 2)
        }
        self.message = text.isEmpty ? code.description : text
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let message = weida_zmq_last_error_message().map { String(cString: $0) } ?? ""
        let errno = weida_zmq_last_error_errno().map { String(cString: $0) }
        self.init(code: Code(rawValue: -status), errno: errno, message: message)
    }

    /// The library's `EINVAL` for a value its rules refuse that this
    /// package finds before calling C (an empty prefix list, an option
    /// value of the wrong kind), with a message naming the argument.
    static func invalidValue(_ message: String) -> ZMQError {
        ZMQError(code: .invalidValue, errno: "EINVAL", message: message)
    }

    /// The `ENOTSOCK` of a socket that was closed or split, as libzmq
    /// answers a call on a closed socket.
    static func notSock(_ message: String) -> ZMQError {
        ZMQError(code: .notSock, errno: "ENOTSOCK", message: message)
    }

    public var description: String {
        "weida_zmq: \(kind.rawValue): \(message)"
    }

    /// The kind of each code (Python's `_errors.class_of`): the library's
    /// codes by their errno name, `WEIDA_ZMQ_EINVALID_VALUE` and
    /// `WEIDA_ZMQ_EINTERRUPTED` as `EINVAL` and `EINTR`, the ABI's own five
    /// as their classes, its EAGAIN as `EAGAIN`.
    static let kinds: [Code: Kind] = [
        .fsm: .EFSM,
        .term: .ETERM,
        .hostUnreach: .EHOSTUNREACH,
        .mfile: .EMFILE,
        .invalidValue: .EINVAL,
        .protoNoSupport: .EPROTONOSUPPORT,
        .noCompatProto: .ENOCOMPATPROTO,
        .acces: .EACCES,
        .addrInUse: .EADDRINUSE,
        .addrNotAvail: .EADDRNOTAVAIL,
        .notSock: .ENOTSOCK,
        .interrupted: .EINTR,
        .mthread: .EMTHREAD,
        .msgSize: .EMSGSIZE,
        .notSup: .ENOTSUP,
        .timedOut: .ETIMEDOUT,
        .noEnt: .ENOENT,
        .io: .EIO,
        .again: .EAGAIN,
        .intr: .interrupted,
        .inval: .invalidArgument,
        .closed: .closed,
        .panic: .panic,
    ]
}
