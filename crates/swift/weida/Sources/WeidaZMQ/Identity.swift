// The three ZeroMQ identities as three types that convert to nothing else
// (decision 0013 §4.4 item 6): a CURVE key, a routing id and a ZAP user id
// are different claims about different things, and none is a weida identity.
// And what a socket knows about its peers: the snapshot of one, the key a
// ROUTER addresses it by.

import CWeida
import Foundation
import WeidaCore

/// A CURVE key: 32 octets, taken as bytes or as 40 characters of Z85.
///
/// One type for both halves of a pair, as libzmq has one option type for
/// `ZMQ_CURVE_PUBLICKEY`, `_SECRETKEY` and `_SERVERKEY`: the octets do not
/// say which role they are for. So every key is treated as a secret: its
/// description, debug description and mirror show no octets (`bytes` and
/// `z85` are the deliberate way to write one down), its hash is Swift's
/// `Hasher`, seeded per process, and `==` looks at every octet however early
/// two keys differ.
public struct CurveKey: Hashable, Sendable, CustomStringConvertible, CustomDebugStringConvertible,
    CustomReflectable
{
    private let octets: [UInt8]

    /// The key of `data`: 32 octets, or the 40 characters of its Z85 form;
    /// `EINVAL` for anything else.
    public init(_ data: Data) throws {
        var out = [UInt8](repeating: 0, count: Int(WEIDA_ZMQ_CURVE_KEY_LEN))
        try withBytes(data) { pointer, n in try check(weida_zmq_curve_public_key_parse(pointer, n, &out)) }
        octets = out
    }

    /// The key of its 40 characters of Z85, as a configuration file holds
    /// it; `EINVAL` for anything else.
    public init(z85: String) throws {
        try self.init(Data(z85.utf8))
    }

    private init(octets: [UInt8]) {
        self.octets = octets
    }

    /// The 32 octets.
    public var bytes: Data {
        Data(octets)
    }

    /// The 40-character Z85 form.
    public var z85: String {
        var out = [CChar](repeating: 0, count: Int(WEIDA_ZMQ_CURVE_KEY_TEXT_LEN) + 1)
        let status = weida_zmq_curve_public_key_to_z85(octets, &out)
        precondition(status == 0, "weida_zmq_curve_public_key_to_z85 refused a key it parsed")
        return String(decoding: out.prefix(Int(WEIDA_ZMQ_CURVE_KEY_TEXT_LEN)).map { UInt8(bitPattern: $0) }, as: UTF8.self)
    }

    /// The public key these octets derive, **treating them as a secret
    /// key**: X25519 derives a public key from a secret one, which is why a
    /// CURVE server need not be told its own.
    public func publicKey() throws -> CurveKey {
        var out = [UInt8](repeating: 0, count: Int(WEIDA_ZMQ_CURVE_KEY_LEN))
        try check(weida_zmq_curve_secret_key_public_key(octets, octets.count, &out))
        return CurveKey(octets: out)
    }

    /// Equal when every octet is, compared in constant time.
    public static func == (lhs: CurveKey, rhs: CurveKey) -> Bool {
        var difference: UInt8 = 0
        for (a, b) in zip(lhs.octets, rhs.octets) {
            difference |= a ^ b
        }
        return difference == 0 && lhs.octets.count == rhs.octets.count
    }

    public func hash(into hasher: inout Hasher) {
        hasher.combine(octets)
    }

    public var description: String {
        "CurveKey(redacted)"
    }

    public var debugDescription: String {
        description
    }

    public var customMirror: Mirror {
        Mirror(self, children: [])
    }

    /// A fresh key pair, as `zmq_curve_keypair` makes it.
    static func pair() throws -> (public: CurveKey, secret: CurveKey) {
        var publicKey = [UInt8](repeating: 0, count: Int(WEIDA_ZMQ_CURVE_KEY_LEN))
        var secretKey = [UInt8](repeating: 0, count: Int(WEIDA_ZMQ_CURVE_KEY_LEN))
        try check(weida_zmq_curve_keypair(&publicKey, &secretKey))
        return (CurveKey(octets: publicKey), CurveKey(octets: secretKey))
    }
}

/// A fresh CURVE key pair, `(public, secret)`, as `zmq_curve_keypair` makes
/// it.
public func curveKeypair() throws -> (public: CurveKey, secret: CurveKey) {
    try CurveKey.pair()
}

/// `ZMQ_ROUTING_ID`: 1 to 255 octets a socket asserts about itself, the
/// first not zero (libzmq generates those itself). Not authenticated: a peer
/// picks its own.
public struct RoutingID: Hashable, Sendable, CustomStringConvertible {
    /// The octets, as they go on the wire.
    public let bytes: Data

    /// The routing id of `bytes`, checked by the library
    /// (`weida_zmq_routing_key_announced`): `EINVAL` for an empty one, one
    /// longer than 255 octets or one whose first octet is zero.
    public init(_ bytes: Data) throws {
        var out: OpaquePointer?
        try withBytes(bytes) { data, n in try check(weida_zmq_routing_key_announced(data, n, &out)) }
        weida_zmq_routing_key_drop(out)
        self.bytes = bytes
    }

    /// Wraps one the library produced, checked already.
    init(checked bytes: Data) {
        self.bytes = bytes
    }

    public var description: String {
        "RoutingID(\(String(decoding: bytes, as: UTF8.self)))"
    }
}

/// The user id a ZAP handler returned with a 200: a string the handler
/// chose, proving that it said yes and nothing else; not a key, not a
/// routing id.
public struct ZapUserID: Hashable, Sendable, CustomStringConvertible {
    /// The string itself.
    public let text: String

    public init(_ text: String) {
        self.text = text
    }

    public var description: String {
        text
    }

    /// Equal to the string the handler issued.
    public static func == (lhs: ZapUserID, rhs: String) -> Bool {
        lhs.text == rhs
    }
}

/// What the kernel says about a local (`ipc://`) peer: an observation, never
/// a reason to authorize.
public struct Credentials: Hashable, Sendable {
    public let uid: UInt32
    public let gid: UInt32
    /// The peer's process, nil where the kernel gives none (macOS).
    public let pid: Int64?

    init(uid: UInt32, gid: UInt32, pid: Int64) {
        self.uid = uid
        self.gid = gid
        self.pid = pid < 0 ? nil : pid
    }
}

/// One of a socket's peers, as a snapshot: what the peer announced, what a
/// ZAP handler said about it, and what the kernel says about a local one.
public struct Peer: Hashable, Sendable, CustomStringConvertible {
    /// The library's number of the peer.
    public let id: UInt64
    /// Whether a connection is up right now.
    public let connected: Bool
    /// Whether the handshake finished, which is when the routing id means
    /// anything.
    public let announced: Bool
    /// Connect attempts made for this peer.
    public let attempts: UInt64
    /// The endpoint this socket dialled, nil for a peer that arrived on a
    /// bound one.
    public let endpoint: String?
    /// The routing id the peer announced, if any.
    public let routingID: RoutingID?
    /// The user id a ZAP handler returned for this connection, if it was
    /// authorized.
    public let userID: ZapUserID?
    /// What the kernel says about an `ipc://` peer.
    public let credentials: Credentials?

    /// Copies a peer handle out; the caller drops it.
    init(_ p: OpaquePointer) throws {
        id = weida_zmq_peer_id(p)
        connected = weida_zmq_peer_connected(p) == 1
        announced = weida_zmq_peer_announced(p) == 1
        attempts = weida_zmq_peer_attempts(p)
        var e: OpaquePointer?
        let dialled = weida_zmq_peer_endpoint(p, &e)
        try check(dialled)
        endpoint = dialled == 1 ? endpointText(e) : nil
        var n = 0
        let identity = weida_zmq_peer_identity(p, &n)
        routingID = optionalBytes(identity, n).map { RoutingID(checked: $0) }
        let user = weida_zmq_peer_user_id(p, &n)
        userID = string(user, n).map { ZapUserID($0) }
        var uid: UInt32 = 0
        var gid: UInt32 = 0
        var pid: Int64 = -1
        let local = weida_zmq_peer_credentials(p, &uid, &gid, &pid)
        try check(local)
        credentials = local == 1 ? Credentials(uid: uid, gid: gid, pid: pid) : nil
    }

    public var description: String {
        "Peer(\(id) \(connected ? "connected" : "disconnected")\(userID.map { " user=\($0.text)" } ?? ""))"
    }

    /// The snapshot of a peer list, which is dropped.
    static func list(taking l: OpaquePointer) throws -> [Peer] {
        defer { weida_zmq_peers_drop(l) }
        return try WeidaCore.list(weida_zmq_peers_len(l)) { index in
            var out: OpaquePointer?
            try check(weida_zmq_peers_at(l, index, &out))
            defer { weida_zmq_peer_drop(out) }
            return try Peer(out!)
        }
    }
}

/// What a ROUTER addresses a peer by: the routing id the peer announced, or
/// one the socket generated for it.
public struct RoutingKey: Hashable, Sendable {
    /// The octets, the first frame of what the ROUTER receives from the
    /// peer and of what it sends to it.
    public let key: Data
    /// Whether the socket generated it (the peer announced none).
    public let isGenerated: Bool

    /// The keys of a list, which is dropped.
    static func list(taking l: OpaquePointer) throws -> [RoutingKey] {
        defer { weida_zmq_routing_keys_drop(l) }
        return try WeidaCore.list(weida_zmq_routing_keys_len(l)) { index in
            var out: OpaquePointer?
            try check(weida_zmq_routing_keys_at(l, index, &out))
            defer { weida_zmq_routing_key_drop(out) }
            var n = 0
            let data = weida_zmq_routing_key_data(out, &n)
            let key = bytes(data, n)
            return RoutingKey(key: key, isGenerated: weida_zmq_routing_key_is_generated(out) == 1)
        }
    }
}

/// The text of an endpoint handle, which is dropped.
func endpointText(_ e: OpaquePointer?) -> String {
    defer { weida_zmq_endpoint_drop(e) }
    var n = 0
    let text = weida_zmq_endpoint_text(e, &n)
    return string(text, n) ?? ""
}

/// The prefixes of a byte list, which is dropped.
func byteList(taking l: OpaquePointer) -> [Data] {
    defer { weida_zmq_byte_list_drop(l) }
    return list(weida_zmq_byte_list_len(l)) { index in
        var n = 0
        let data = weida_zmq_byte_list_at(l, index, &n)
        return bytes(data, n)
    }
}
