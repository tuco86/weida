// The values of libweida_nng that are no handle: the constants, the
// protocols, a broadcast's counts, a raw message, what is known of a pipe,
// and the option table of nng_options(5). Each is copied out of the library
// in the call that made it.

import CWeida
import Foundation
import WeidaCore

// The numbers a caller compares a configuration against, the library's own
// (docs/c/nng.md, "Constants"); durations as Duration.

/// How many sockets a context admits by default.
public let defaultMaxSockets = Int(WEIDA_NNG_DEFAULT_MAX_SOCKETS)
/// How many pipes a socket admits by default.
public let defaultMaxPipes = Int(WEIDA_NNG_DEFAULT_MAX_PIPES)
/// The default `recvMaxSize`, 1 MiB (NNG's is unlimited).
public let defaultRecvMaxSize = UInt64(WEIDA_NNG_DEFAULT_RECV_MAX_SIZE)
/// The largest `sendDepth` or `recvDepth`.
public let maxQueueDepth = Int(WEIDA_NNG_MAX_QUEUE_DEPTH)
/// The largest hop ceiling NNG's own source accepts.
public let nngMaxTTL = Int(WEIDA_NNG_NNG_MAX_TTL)
/// The largest hop ceiling the manual documents.
public let specMaxTTL = Int(WEIDA_NNG_SPEC_MAX_TTL)
/// The longest endpoint URL, in bytes (`NNG_MAXADDRLEN`).
public let maxAddrLen = Int(WEIDA_NNG_MAXADDRLEN)
/// How many told pipe events a gate holds unread before it drops them.
public let pipeQueueCapacity = Int(WEIDA_NNG_PIPE_QUEUE_CAPACITY)
/// How long a shutdown waits for the open sockets by default.
public let defaultCloseBudget = Duration.milliseconds(WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS)
/// A survey's deadline by default.
public let defaultSurveyTime = Duration.milliseconds(WEIDA_NNG_DEFAULT_SURVEY_TIME_MS)
/// How long a REQ waits for its reply before it resends, by default.
public let defaultResendTime = Duration.milliseconds(WEIDA_NNG_DEFAULT_RESEND_TIME_MS)
/// How long a connection's SP handshake may take by default, and how long a
/// pipe-event question waits for its answer by default.
public let defaultHandshakeTimeout = Duration.milliseconds(WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS)

/// An SP protocol, its raw value the library's wire constant (the 16-bit
/// type field of the SP header). Named `SPProtocol` rather than `Protocol`,
/// which the Objective-C runtime Foundation re-exports has.
public enum SPProtocol: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case pair0 = 16
    case pair1 = 17
    case pub = 32
    case sub = 33
    case req = 48
    case rep = 49
    case push = 80
    case pull = 81
    case surveyor = 98
    case respondent = 99
    case bus = 112

    /// The protocol of a name `name` gives, Python's `PROTOCOLS`; nil for
    /// none.
    public init?(name: String) {
        guard let found = SPProtocol.allCases.first(where: { $0.name == name }) else {
            return nil
        }
        self = found
    }

    /// What this package calls the protocol (`"req"`, `"pair0"`, ...), the
    /// Python package's name: NNG spells PAIR v0 `pair`, this package
    /// `pair0`.
    public var name: String {
        switch self {
        case .pair0: "pair0"
        case .pair1: "pair1"
        case .pub: "pub"
        case .sub: "sub"
        case .req: "req"
        case .rep: "rep"
        case .push: "push"
        case .pull: "pull"
        case .surveyor: "surveyor"
        case .respondent: "respondent"
        case .bus: "bus"
        }
    }

    /// The wire values of the library's protocols, in its order
    /// (`weida_nng_protocol_count`, `_at`), which the tests hold against
    /// `allCases`: Python's check at import.
    static var library: [Int32] {
        list(weida_nng_protocol_count()) { weida_nng_protocol_at($0) }
    }

    public var description: String {
        name
    }
}

/// The side of a pipe: the dialler's or the listener's.
public enum Role: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case dial = 0
    case listen = 1

    public var description: String {
        switch self {
        case .dial: "dial"
        case .listen: "listen"
        }
    }
}

/// What a broadcast became: how many peers took a copy and how many could
/// not. PUB, BUS and a raw socket's `sendToAll` are best effort and NNG's own
/// send reports success either way; this is the only place the second
/// number exists.
public struct Broadcast: Sendable, Hashable, CustomStringConvertible {
    public let queued: Int
    public let dropped: Int

    public init(queued: Int, dropped: Int) {
        self.queued = queued
        self.dropped = dropped
    }

    public var description: String {
        "Broadcast(queued: \(queued), dropped: \(dropped))"
    }
}

/// A message as a `RawSocket` sees it: a header and a body, which go out in
/// that order. The eleven cooked socket types take and give the body alone; a
/// raw receive returns the message exactly as it arrived, the protocol's
/// header words (a request id, a tag stack, a hop count) in front of the
/// body, with an empty header, and a raw send takes the header words either
/// in front of the body or as the header.
public struct Message: Sendable, Hashable, CustomStringConvertible {
    public var header: Data
    public var body: Data

    public init(_ body: Data = Data(), header: Data = Data()) {
        self.body = body
        self.header = header
    }

    public var description: String {
        "Message(header: \(header.count) bytes, body: \(body.count) bytes)"
    }

    /// The message as a C message for one call; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try withBytes(header) { h, hn in
            try withBytes(body) { b, bn in
                try check(weida_nng_message_from_parts(h, hn, b, bn, &out))
            }
        }
        return out!
    }

    /// The message `m` holds, copied out, and `m` dropped.
    init(taking m: OpaquePointer) {
        defer { weida_nng_message_drop(m) }
        var n = 0
        let header = weida_nng_message_header(m, &n)
        self.header = bytes(header, n)
        let body = weida_nng_message_body(m, &n)
        self.body = bytes(body, n)
    }
}

/// The body of a received message, copied out, and the message dropped.
func takeBody(_ m: OpaquePointer) -> Data {
    defer { weida_nng_message_drop(m) }
    var n = 0
    let body = weida_nng_message_body(m, &n)
    return bytes(body, n)
}

/// What is known of one pipe, copied out of the library when it arrived, so
/// holding one pins nothing of the connection. No field is a sender
/// identity: SP has none.
public struct PipeInfo: Sendable, Hashable, CustomStringConvertible {
    /// The pipe's number within its socket.
    public let id: UInt32
    public let role: Role
    /// The peer's protocol where the handshake told it.
    public let peer: SPProtocol?
    /// The endpoint the pipe belongs to.
    public let url: String
    /// The transport's own addresses, where it has them.
    public let localAddr: String?
    public let remoteAddr: String?
    /// What the kernel said about the peer of an `ipc://` pipe at connect
    /// time, what an allow-list authorizes on; nil on any other transport.
    public let uid: UInt32?
    public let gid: UInt32?
    /// The peer process of an `ipc://` pipe: an observation, never a basis
    /// for authorization; nil on any other transport or where the kernel
    /// did not say.
    public let pid: UInt32?
    /// On a `tls+tcp://` pipe, whether the peer presented a certificate that
    /// validated; nil on any other transport.
    public let tlsVerified: Bool?
    /// What the peer's certificate carried, for display and not for
    /// matching.
    public let tlsCommonName: String?
    public let tlsAltNames: [String]

    /// Copies the pipe info `p` out; the caller drops it.
    init(_ p: OpaquePointer) {
        id = weida_nng_pipe_info_id(p)
        role = Role(rawValue: weida_nng_pipe_info_role(p)) ?? .dial
        peer = present(Int32(0)) { weida_nng_pipe_info_peer(p, $0) }.flatMap(SPProtocol.init(rawValue:))
        var endpoint: OpaquePointer?
        let status = weida_nng_pipe_info_endpoint(p, &endpoint)
        if status == 0, let endpoint {
            var n = 0
            let text = weida_nng_endpoint_url(endpoint, &n)
            url = string(text, n) ?? ""
            weida_nng_endpoint_drop(endpoint)
        } else {
            url = ""
        }
        var n = 0
        let local = weida_nng_pipe_info_local_addr(p, &n)
        localAddr = string(local, n)
        let remote = weida_nng_pipe_info_remote_addr(p, &n)
        remoteAddr = string(remote, n)
        var u: UInt32 = 0
        var g: UInt32 = 0
        let credentials = weida_nng_pipe_info_credentials(p, &u, &g)
        uid = credentials == 1 ? u : nil
        gid = credentials == 1 ? g : nil
        pid = present(UInt32(0)) { weida_nng_pipe_info_credentials_pid(p, $0) }
        tlsVerified = present(Int32(0)) { weida_nng_pipe_info_tls_verified(p, $0) }.map { $0 != 0 }
        let common = weida_nng_pipe_info_tls_common_name(p, &n)
        tlsCommonName = string(common, n)
        tlsAltNames = list(weida_nng_pipe_info_tls_alt_name_count(p)) { i in
            var length = 0
            let name = weida_nng_pipe_info_tls_alt_name(p, i, &length)
            return string(name, length) ?? ""
        }
    }

    /// No pipe: the info of an event this package could not read, which
    /// ends the loop that took it before anyone sees the event.
    static let unread = PipeInfo()

    private init() {
        id = 0
        role = .dial
        peer = nil
        url = ""
        localAddr = nil
        remoteAddr = nil
        uid = nil
        gid = nil
        pid = nil
        tlsVerified = nil
        tlsCommonName = nil
        tlsAltNames = []
    }

    /// The pipes of a snapshot `l`, in id order, and `l` dropped.
    static func taking(_ l: OpaquePointer) throws -> [PipeInfo] {
        defer { weida_nng_pipe_infos_drop(l) }
        return try list(weida_nng_pipe_infos_len(l)) { i in
            var out: OpaquePointer?
            try check(weida_nng_pipe_infos_at(l, i, &out))
            defer { weida_nng_pipe_info_drop(out) }
            return PipeInfo(out!)
        }
    }

    public var description: String {
        "PipeInfo(id: \(id), role: \(role), url: \"\(url)\")"
    }
}

/// Where an NNG option applies.
public enum Scope: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case socket = 0
    case dialer = 1
    case listener = 2
    case pipe = 3
    case transport = 4

    public var description: String {
        switch self {
        case .socket: "socket"
        case .dialer: "dialer"
        case .listener: "listener"
        case .pipe: "pipe"
        case .transport: "transport"
        }
    }
}

/// One row of nng_options(5) as this library answers it (weida-nng's
/// optiontable.rs), the Python package's `NngOption`: the `name` NNG uses
/// (what a ported program greps for), the `scope`, whether it is `honoured`,
/// a `note` (what honours it, or what is missing), `honouredBy` (the Rust
/// item that carries it, nil when refused) and the `refusal`: why it is
/// refused, nil when it is honoured.
public struct NNGOption: Sendable, Hashable, CustomStringConvertible {
    public let name: String
    public let scope: Scope
    public let honoured: Bool
    public let note: String
    public let refusal: String?
    public let honouredBy: String?

    /// Every row of the table, in the library's order: the Python package's
    /// `OPTIONS`.
    public static let all: [NNGOption] = list(weida_nng_option_count(), row)

    /// The row of NNG's name for an option (`weida_nng_option_lookup`), nil
    /// for a name NNG does not have: the Python package's `option(name)`.
    public static func named(_ name: String) -> NNGOption? {
        var index = 0
        let status = (try? Lib.withCString(name, argument: "the option name") { weida_nng_option_lookup($0, &index) }) ?? 0
        return status == 1 ? all[index] : nil
    }

    /// Nothing for an option the library honours, the refusal (`.notSup`
    /// with its reason) for one NNG has and the library refuses, and
    /// `.invalidValue` for a name that is no NNG option
    /// (`weida_nng_option_require_honoured`): what a program ported from NNG
    /// asks before it relies on an option.
    public static func requireHonoured(_ name: String) throws {
        try Lib.withCString(name, argument: "the option name") { try check(weida_nng_option_require_honoured($0)) }
    }

    /// Row `i` of the library's table.
    private static func row(_ i: Int) -> NNGOption {
        var n = 0
        let name = weida_nng_option_name(i, &n)
        let nameText = string(name, n) ?? ""
        let note = weida_nng_option_note(i, &n)
        let noteText = string(note, n) ?? ""
        let by = weida_nng_option_honoured_by(i, &n)
        let byText = string(by, n)
        let honoured = weida_nng_option_is_honoured(i) == 1
        var refusal: String?
        if !honoured {
            do {
                try check(weida_nng_option_check(i))
            } catch let failure as NNGError {
                refusal = failure.message
            } catch {
            }
        }
        return NNGOption(
            name: nameText, scope: Scope(rawValue: weida_nng_option_scope(i)) ?? .socket, honoured: honoured,
            note: noteText, refusal: refusal, honouredBy: byText)
    }

    public var description: String {
        "NNGOption(\(name), \(honoured ? "honoured" : "refused"))"
    }
}
