// ZAP (27/ZAP) needs no callback: a handler is an ordinary RepSocket bound to
// `zapEndpoint` on the context whose sockets it serves. It receives a request
// (`ZapRequest(decoding:)` reads it) and sends back the frames
// `ZapReply.allowed` or `ZapReply.refused` make. A PLAIN server always asks the
// handler; NULL and CURVE servers ask when a ZAP domain is set. A refused
// connection never delivers a message: the server's monitor reports
// `.handshakeFailedAuth`.

import CWeida
import Foundation
import WeidaCore

/// A ZAP reply's status code: 200 allows, 300, 400 and 500 refuse. A struct
/// rather than an enum, so that the library's refusal of any other number is
/// a value too.
public struct ZapStatus: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
    public let rawValue: Int32

    public init(rawValue: Int32) {
        self.rawValue = rawValue
    }

    /// 200: the peer is authorized.
    public static let allowed = ZapStatus(rawValue: WEIDA_ZMQ_ZAP_STATUS_ALLOWED)
    /// 300: the handler could not decide now.
    public static let temporaryError = ZapStatus(rawValue: WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR)
    /// 400: the credentials were rejected.
    public static let authenticationFailure = ZapStatus(rawValue: WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE)
    /// 500: the handler broke.
    public static let internalError = ZapStatus(rawValue: WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR)

    /// The three octets the status is on the wire, `"200"` and so on
    /// (`weida_zmq_zap_status_code`).
    public var description: String {
        weida_zmq_zap_status_code(rawValue).map { String(cString: $0) } ?? "ZapStatus(\(rawValue))"
    }
}

/// One authorization question a handler reads off its REP socket.
public struct ZapRequest: Hashable, Sendable, CustomStringConvertible {
    /// The opaque blob the reply echoes.
    public let requestID: Data
    /// `ZMQ_ZAP_DOMAIN`, whose meaning is the application's.
    public let domain: String
    /// The peer's address: an IP for `tcp://`, empty for the local
    /// transports.
    public let address: String
    /// The peer's self-asserted Identity property, empty when it announced
    /// none.
    public let identity: Data
    /// `"NULL"`, `"PLAIN"` or `"CURVE"`.
    public let mechanism: String
    /// The mechanism's frames: PLAIN's user name and password, CURVE's
    /// client long-term public key (32 octets).
    public let credentials: [Data]
    /// A PLAIN request's user name and password, nil for another mechanism.
    public let plain: (username: Data, password: Data)?
    /// What the kernel attributes to an `ipc://` peer, nil for others.
    public let localPrincipal: Credentials?

    /// The request of the frames the library sent to the handler; a message
    /// that is not 27/ZAP's request is `ENOCOMPATPROTO`.
    public init(decoding message: Multipart) throws {
        var out: OpaquePointer?
        try message.withC { m in try check(weida_zmq_zap_request_decode(m, &out)) }
        let r = out!
        defer { weida_zmq_zap_request_drop(r) }
        var n = 0
        let id = weida_zmq_zap_request_request_id(r, &n)
        requestID = bytes(id, n)
        let domain = weida_zmq_zap_request_domain(r, &n)
        self.domain = string(domain, n) ?? ""
        let address = weida_zmq_zap_request_address(r, &n)
        self.address = string(address, n) ?? ""
        let identity = weida_zmq_zap_request_identity(r, &n)
        self.identity = bytes(identity, n)
        let mechanism = weida_zmq_zap_request_mechanism(r, &n)
        self.mechanism = string(mechanism, n) ?? ""
        credentials = list(weida_zmq_zap_request_credential_count(r)) { index in
            var length = 0
            let frame = weida_zmq_zap_request_credential(r, index, &length)
            return bytes(frame, length)
        }
        var user: UnsafePointer<UInt8>?
        var userLength = 0
        var password: UnsafePointer<UInt8>?
        var passwordLength = 0
        let isPlain = weida_zmq_zap_request_plain_credentials(r, &user, &userLength, &password, &passwordLength)
        try check(isPlain)
        plain = isPlain == 1 ? (bytes(user, userLength), bytes(password, passwordLength)) : nil
        var uid: UInt32 = 0
        var gid: UInt32 = 0
        var pid: Int64 = -1
        let isLocal = weida_zmq_zap_request_local_principal(r, &uid, &gid, &pid)
        try check(isLocal)
        localPrincipal = isLocal == 1 ? Credentials(uid: uid, gid: gid, pid: pid) : nil
    }

    public static func == (lhs: ZapRequest, rhs: ZapRequest) -> Bool {
        lhs.requestID == rhs.requestID && lhs.domain == rhs.domain && lhs.address == rhs.address
            && lhs.identity == rhs.identity && lhs.mechanism == rhs.mechanism && lhs.credentials == rhs.credentials
            && lhs.plain?.username == rhs.plain?.username && lhs.plain?.password == rhs.plain?.password
            && lhs.localPrincipal == rhs.localPrincipal
    }

    public func hash(into hasher: inout Hasher) {
        hasher.combine(requestID)
        hasher.combine(mechanism)
    }

    public var description: String {
        "ZapRequest(\(mechanism) domain: \"\(domain)\" address: \"\(address)\")"
    }
}

/// A handler's answer: what it sends back (`allowed`, `refused`), and what
/// a reply reads as (`init(decoding:)`).
public struct ZapReply: Hashable, Sendable {
    /// The request id the reply echoes.
    public let requestID: Data
    public let status: ZapStatus
    /// The status text, for the logs.
    public let text: String
    /// A 200's user id, nil when the reply carries none.
    public let userID: ZapUserID?
    /// The ZAP metadata block that goes to the peer.
    public let metadata: Data

    /// Whether the reply is a 200.
    public var allowed: Bool {
        status == .allowed
    }

    /// The frames of a 200 to the request `requestID` names: `userID` is
    /// what the connection is known by (`Peer.userID`), `metadata` the ZAP
    /// metadata block that goes to the peer (nil for none).
    public static func allowed(requestID: Data, userID: String, metadata: Data? = nil) throws -> Multipart {
        var out: OpaquePointer?
        try Lib.withCString(userID, argument: "the user id") { user in
            try withBytes(requestID) { id, idLength in
                try withOptionalBytes(metadata) { meta, metaLength in
                    try check(weida_zmq_zap_reply_allowed(id, idLength, user, meta, metaLength, &out))
                }
            }
        }
        return try encode(out!)
    }

    /// The frames of a refusal (`.temporaryError`,
    /// `.authenticationFailure`, `.internalError`) with a status text for
    /// the logs; `InvalidArgument` for a status that is none of them.
    public static func refused(requestID: Data, status: ZapStatus, text: String) throws -> Multipart {
        var out: OpaquePointer?
        try Lib.withCString(text, argument: "the status text") { ctext in
            try withBytes(requestID) { id, idLength in
                try check(weida_zmq_zap_reply_refused(id, idLength, status.rawValue, ctext, &out))
            }
        }
        return try encode(out!)
    }

    /// The reply's frames, the reply dropped.
    private static func encode(_ reply: OpaquePointer) throws -> Multipart {
        defer { weida_zmq_zap_reply_drop(reply) }
        var out: OpaquePointer?
        try check(weida_zmq_zap_reply_encode(reply, &out))
        return Multipart(taking: out!)
    }

    /// The reply of its frames; a message that is not 27/ZAP's reply is
    /// `ENOCOMPATPROTO`.
    public init(decoding message: Multipart) throws {
        var out: OpaquePointer?
        try message.withC { m in try check(weida_zmq_zap_reply_decode(m, &out)) }
        let r = out!
        defer { weida_zmq_zap_reply_drop(r) }
        status = ZapStatus(rawValue: weida_zmq_zap_reply_status(r))
        var n = 0
        let id = weida_zmq_zap_reply_request_id(r, &n)
        requestID = bytes(id, n)
        let text = weida_zmq_zap_reply_text(r, &n)
        self.text = string(text, n) ?? ""
        let user = weida_zmq_zap_reply_user_id(r, &n)
        userID = string(user, n).map { ZapUserID($0) }
        let metadata = weida_zmq_zap_reply_metadata(r, &n)
        self.metadata = bytes(metadata, n)
    }
}
