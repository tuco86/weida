// The eleven socket types and the ten halves `split` makes, and the families
// of methods they share. libzmq has one socket type and a constant to say what
// it is; this module has eleven classes, because the patterns are not
// interchangeable, and zmq_socket(3)'s table is the compiler's: a PubSocket
// has no `recv` because it cannot receive, rather than one that always fails.
//
// | Family | Socket types | What a full queue does |
// | --- | --- | --- |
// | `Transmitting` | REQ, DEALER, PUSH, PAIR | blocks, bounded by `ZMQ_SNDTIMEO`; never discards |
// | `Reporting` | REP, ROUTER | drops, and says so: the drop is the result (`Sent`) |
// | `Publishing` | PUB, XPUB, XSUB | fans out, dropping for a full subscriber; never blocks (`Published`) |
// | `Receiving` | all but PUB and PUSH | blocks, bounded by `ZMQ_RCVTIMEO` |
//
// No protocol behaviour is decided in Swift: REQ's alternation, the mute
// actions, ROUTER's routing table and the timeouts are the library's.

import CWeida
import Foundation
import WeidaCore

/// A socket of one of the eleven types: the endpoint surface every socket
/// has. Every call that needs the socket is `async`: an op in flight (a send
/// waiting for room, a bind, a device) holds the socket, and the call waits
/// for it to end (B-402); the `Nowait` calls never wait.
public class Socket: ZMQPort, @unchecked Sendable {
    /// The socket type this socket announces in its ZMTP `READY`.
    public let socketType: SocketType

    /// Opens the socket on `context`, against its `ZMQ_MAX_SOCKETS`
    /// ceiling (`EMFILE` when it is full, `ETERM` after its shutdown began),
    /// with `options`. Every option is honoured or refused here: one that
    /// means nothing for the socket type, a `ZMQ_SUBSCRIBE` on a type without
    /// subscriptions, fails with `EINVAL` naming it.
    init(kind: Kind, context: Context, options: SocketOptions?) throws {
        let built = try options?.build()
        defer { weida_zmq_socket_options_drop(built) }
        let new = kind.new!
        var out: OpaquePointer?
        try context.handle.call { c in try check(new(c, built, &out)) }
        guard let type = SocketType(rawValue: kind.socketType!(out)) else {
            kind.drop(out)
            throw ZMQError(code: .notSup, errno: "ENOTSUP", message: "\(kind.name) announces no socket type this package knows")
        }
        socketType = type
        super.init(kind: kind, pointer: out)
        if let subscriptions = options?.subscriptions, !subscriptions.isEmpty {
            guard let subscribe = kind.subscribe, let unsubscribe = kind.unsubscribe else {
                throw ZMQError.invalidValue(
                    "ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; \(kind.name) has no "
                        + "subscriptions, and libzmq refuses them here too")
            }
            try handle.call { p in
                for (prefix, add) in subscriptions {
                    try withBytes(prefix) { data, n in try check((add ? subscribe : unsubscribe)(p, data, n)) }
                }
            }
        }
    }

    /// Binds an endpoint and returns the one actually bound:
    /// `tcp://127.0.0.1:0` comes back with the port the kernel chose, the
    /// only way to learn a wildcard port (libzmq's `ZMQ_LAST_ENDPOINT`).
    public func bind(_ endpoint: String) async throws -> String {
        let bind = kind.bind!
        let functions = kind.bindOp!
        let (op, mark) = try await start { p, out in
            try Lib.withCString(endpoint, argument: "the endpoint") { bind(p, $0, out) }
        }
        let bound: OpaquePointer = try await finish(op, mark, functions) {
            var out: OpaquePointer?
            let status = functions.wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return endpointText(bound)
    }

    /// Connects an endpoint. Returns as soon as the peer exists, as
    /// `zmq_connect` does: the queue is there and the dialling happens
    /// behind it.
    public func connect(_ endpoint: String) async throws {
        let connect = kind.connect!
        try await plain { p in try Lib.withCString(endpoint, argument: "the endpoint") { connect(p, $0) } }
    }

    /// Stops accepting on an endpoint; peers accepted there keep their
    /// connections. `ENOENT` for one never bound.
    public func unbind(_ endpoint: String) async throws {
        let unbind = kind.unbind!
        try await plain { p in try Lib.withCString(endpoint, argument: "the endpoint") { unbind(p, $0) } }
    }

    /// Disconnects an endpoint, destroying its queue, and reports what it
    /// held. `ENOENT` for one never connected.
    public func disconnect(_ endpoint: String) async throws -> Discarded {
        let disconnect = kind.disconnect!
        return try await access { p in
            var out = weida_zmq_discarded()
            let status = try Lib.withCString(endpoint, argument: "the endpoint") { disconnect(p, $0, &out) }
            return try pending(status).map { _ in Discarded(out) }
        }
    }

    /// `ZMQ_LAST_ENDPOINT`: the last endpoint bound or connected, nil when
    /// there has been neither.
    public func lastEndpoint() async throws -> String? {
        let lastEndpoint = kind.lastEndpoint!
        return try await access { p -> String?? in
            var out: OpaquePointer?
            let status = lastEndpoint(p, &out)
            guard let found = try pending(status) else {
                return nil
            }
            return .some(found == 1 ? endpointText(out) : nil)
        }
    }

    /// The peers this socket may send to right now, honouring
    /// `ZMQ_IMMEDIATE`.
    public func peerCount() async throws -> Int {
        let peerCount = kind.peerCount!
        return try await access { p in
            var out: UInt64 = 0
            let status = peerCount(p, &out)
            return try pending(status).map { _ in Int(out) }
        }
    }

    /// Every connection this socket has, connected or not, as a snapshot:
    /// what the peer announced, what a ZAP handler said about it, and what
    /// the kernel says about a local one.
    public func peers() async throws -> [Peer] {
        try await made(kind.connections!) { try Peer.list(taking: $0) }
    }

    /// `zmq_socket_monitor`: this socket's connection lifecycle as an
    /// AsyncSequence of typed events, replacing any monitor installed
    /// before; `events` is the mask of the ones wanted, every one by default.
    public func monitor(_ events: MonitorEvents = .all) async throws -> Monitor {
        let monitor = kind.monitor!
        let made: OpaquePointer = try await access { p in
            var out: OpaquePointer?
            let status = monitor(p, events.rawValue, &out)
            return try pending(status).map { _ in out! }
        }
        return Monitor(made)
    }

    /// `zmq_close`: stops accepting and dialling and destroys every queue. A
    /// receive or a send waiting on the socket ends with `ENOTSOCK`, as every
    /// later call does, a device running over it ends with `ENOTSOCK`, and the
    /// socket's slot under `ZMQ_MAX_SOCKETS` is released with the handle.
    /// Never waits; a second close does nothing. A socket never closed is
    /// released with its last reference.
    public func close() {
        closeSocket()
    }

    public override var description: String {
        "\(kind.name)(\(socketType))"
    }
}

/// A half of a split socket: one direction of its connections, a handle
/// with a lock of its own, so a receive in flight on one half does not hold
/// up the other. A half has no endpoint surface.
public class Half: ZMQPort, @unchecked Sendable {
    /// Releases the half: a call afterwards, and a wait on it, throws
    /// `.closed` (a half has no `zmq_close`). The connections stay while the
    /// other half lives.
    public func close() {
        handle.close()
    }
}

// MARK: - The families

/// A socket or half that receives.
public protocol Receiving: ZMQPort {}

extension Receiving {
    /// The next message, whole, suspending until one arrives. Bounded by
    /// `ZMQ_RCVTIMEO` when it is set, whose expiry is the library's `EAGAIN`
    /// (`errno` `"EAGAIN"`). Cancelling the task ends the wait after one
    /// last attempt, whose message is returned: nothing is lost, and the
    /// socket stays usable.
    public func recv() async throws -> Multipart {
        try await receive(kind.recv!)
    }

    /// `ZMQ_DONTWAIT`: the message if one is queued, `EAGAIN` if not (and
    /// while an op holds the socket).
    public func recvNowait() throws -> Multipart {
        try receiveNow(kind.recv!)
    }

    /// The messages as an `AsyncSequence`, over `recv()`: each `next()`
    /// receives on the consuming task, so leaving the loop loses nothing.
    public var messages: AsyncThrowingStream<Multipart, any Error> {
        stream { [self] in try await recv() }
    }
}

/// A socket or half that sends and blocks for room rather than discarding
/// (REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR).
public protocol Transmitting: ZMQPort {}

extension Transmitting {
    /// Sends `message`, all frames or none, waiting for room (a peer whose
    /// queue has it), bounded by `ZMQ_SNDTIMEO` when it is set, whose expiry
    /// is the library's `EAGAIN` and leaves the message unsent. Cancelling
    /// the task withdraws a send not yet queued.
    public func send(_ message: Multipart) async throws {
        let send = kind.send!
        let functions = kind.sendOp!
        try await message.withCAsync { m in
            let (op, mark) = try await start { p, out in send(p, m, out) }
            _ = try await finish(op, mark, functions) { try pending(functions.wait(op, 0)) }
        }
    }

    /// `ZMQ_DONTWAIT`: queues the message or reports `EAGAIN` (no peer with
    /// room, or an op holding the socket).
    public func sendNowait(_ message: Multipart) throws {
        let trySend = kind.trySend!
        try message.withC { m in try now { p in try check(trySend(p, m)) } }
    }
}

/// A socket or half whose mute action is to drop, and which reports it
/// (REP, ROUTER, ROUTER's sending half).
public protocol Reporting: ZMQPort {}

extension Reporting {
    /// Sends `message` and reports what became of it: `.dropped` when the
    /// queue was full, the peer gone or the routing id unknown, which libzmq
    /// reports as success. With `ZMQ_ROUTER_MANDATORY` an unroutable message
    /// is `EHOSTUNREACH` instead.
    public func send(_ message: Multipart) async throws -> Sent {
        let send = kind.send!
        let functions = kind.reportOp!
        return try await message.withCAsync { m in
            let (op, mark) = try await start { p, out in send(p, m, out) }
            return try await finish(op, mark, functions) {
                var sent: Int32 = 0
                let status = functions.wait(op, 0, &sent)
                return try pending(status).map { _ in Sent(library: sent) }
            }
        }
    }
}

/// A reporting socket with a `ZMQ_DONTWAIT` form (ROUTER and its sending
/// half; a REP's reply never waits for room, so it has none).
public protocol ReportingNow: Reporting {}

extension ReportingNow {
    /// `ZMQ_DONTWAIT`, with the same report; `EAGAIN` while an op holds the
    /// socket.
    public func sendNowait(_ message: Multipart) throws -> Sent {
        let trySend = kind.trySendReport!
        return try message.withC { m in
            try now { p in
                var sent: Int32 = 0
                let status = trySend(p, m, &sent)
                try check(status)
                return Sent(library: sent)
            }
        }
    }
}

/// A socket or half that publishes: to every subscriber whose subscription
/// matches the first frame (PUB, XPUB, XPUB's publishing half), or upstream
/// (XSUB and its sending half). Never blocks.
public protocol Publishing: ZMQPort {}

extension Publishing {
    /// Publishes `message` and reports the subscribers that took a copy and
    /// the ones whose queue was full: a publisher never blocks, and this is
    /// the only place those numbers exist. Waits only for an op that holds
    /// the socket.
    public func send(_ message: Multipart) async throws -> Published {
        let publish = kind.publish!
        return try await message.withCAsync { m in
            try await access { p in
                var out = weida_zmq_published()
                let status = publish(p, m, &out)
                return try pending(status).map { _ in Published(out) }
            }
        }
    }

    /// The same without waiting: `EAGAIN` only if an op holds the socket.
    public func sendNowait(_ message: Multipart) throws -> Published {
        let publish = kind.publish!
        return try message.withC { m in
            try now { p in
                var out = weida_zmq_published()
                let status = publish(p, m, &out)
                try check(status)
                return Published(out)
            }
        }
    }
}

/// A socket or half that subscribes (SUB, XPUB, XSUB, XPUB's receiving and
/// XSUB's sending half).
public protocol Subscribing: ZMQPort {}

extension Subscribing {
    /// Subscribes to a prefix; an empty one matches everything.
    /// Subscriptions are additive and not idempotent (29/PUBSUB): two to one
    /// prefix need two cancellations. On an XPUB's receiving half it acts on
    /// the subscriber that spoke last.
    public func subscribe(_ prefix: Data) async throws {
        let subscribe = kind.subscribe!
        try await plain { p in withBytes(prefix) { subscribe(p, $0, $1) } }
    }

    /// Cancels one subscription to a prefix.
    public func unsubscribe(_ prefix: Data) async throws {
        let unsubscribe = kind.unsubscribe!
        try await plain { p in withBytes(prefix) { unsubscribe(p, $0, $1) } }
    }
}

/// A socket or half that holds its subscriptions (SUB, XSUB, XSUB's sending
/// half).
public protocol SubscriptionListing: ZMQPort {}

extension SubscriptionListing {
    /// The prefixes this socket subscribes to, each as often as it was.
    public func subscriptions() async throws -> [Data] {
        try await made(kind.subscriptions!) { byteList(taking: $0) }
    }
}

/// A publishing socket or half that knows its subscribers (PUB, XPUB,
/// XPUB's publishing half).
public protocol AudienceCounting: ZMQPort {}

extension AudienceCounting {
    /// The subscribers connected now.
    public func subscriberCount() async throws -> Int {
        let subscriberCount = kind.subscriberCount!
        return try await access { p in
            var out: UInt64 = 0
            let status = subscriberCount(p, &out)
            return try pending(status).map { _ in Int(out) }
        }
    }

    /// Whether a subscriber's subscription matches `topic`, the first frame
    /// a publish would carry.
    public func anybodyWants(_ topic: Data) async throws -> Bool {
        let anybodyWants = kind.anybodyWants!
        return try await access { p in
            var out: Int32 = 0
            let status = withBytes(topic) { anybodyWants(p, $0, $1, &out) }
            return try pending(status).map { _ in out == 1 }
        }
    }
}

/// An XPUB or its receiving half, the end a forwarding device reads
/// subscriptions from.
public protocol Forwarding: ZMQPort {}

extension Forwarding {
    /// The next subscription message to forward upstream, as a forwarding
    /// device receives it.
    public func recvForwarded() async throws -> Multipart {
        try await receive(kind.recvForwarded!)
    }

    /// Refuses the subscription of the subscriber that spoke last, with a
    /// reason for the logs (`ZMQ_XPUB_MANUAL`).
    public func refuse(_ reason: String) async throws {
        let refuse = kind.refuse!
        try await plain { p in try Lib.withCString(reason, argument: "the reason") { refuse(p, $0) } }
    }
}

/// A ROUTER or a half of one: it addresses its peers by routing key.
public protocol Routing: ZMQPort {}

extension Routing {
    /// The keys of the peers, the first frame of what arrives from each.
    public func routingKeys() async throws -> [RoutingKey] {
        try await made(kind.routingKeys!) { try RoutingKey.list(taking: $0) }
    }
}

/// A socket that can be an end of a device (`proxy`, `proxySteerable`):
/// DEALER, ROUTER, PUB, SUB, XPUB, XSUB, PUSH, PULL and PAIR. REQ and REP
/// are not (their alternation is the application's to drive), nor are the
/// halves.
public protocol DeviceEnd: Socket {}

extension DeviceEnd {
    /// The socket as the type-erased end of a device; the caller drops it.
    func device() async throws -> OpaquePointer {
        try await made(kind.asDevice!) { $0 }
    }
}

// MARK: - The eleven socket types

/// A REQ socket: one request out, one reply in, in that order (`EFSM`
/// otherwise, unless `ZMQ_REQ_RELAXED`).
public final class ReqSocket: Socket, @unchecked Sendable, Receiving, Transmitting {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .req, context: context, options: options)
    }

    /// Whether a request was sent and its reply not yet received.
    public func awaitingReply() async throws -> Bool {
        try await ask()
    }
}

/// A REP socket: one request in, one reply out, with the envelope kept
/// between them.
public final class RepSocket: Socket, @unchecked Sendable, Receiving, Reporting {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .rep, context: context, options: options)
    }

    /// Whether a request was received and its reply not yet sent.
    public func owesReply() async throws -> Bool {
        try await ask()
    }
}

/// A DEALER socket: request-reply without the lockstep, round-robin out and
/// fair-queued in.
public final class DealerSocket: Socket, @unchecked Sendable, Receiving, Transmitting, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .dealer, context: context, options: options)
    }

    /// Splits the socket into a sending and a receiving half, usable at the
    /// same time from two tasks. **This object is retired**: every later
    /// call on it is `ENOTSOCK` naming the split, a second `split` too. The
    /// ops in flight on it end first; a task cancelled before that leaves
    /// the socket as it was.
    public func split() async throws -> (send: DealerSend, recv: DealerRecv) {
        let (send, recv) = try await splitHandles()
        return (DealerSend(kind: .dealerSend, pointer: send), DealerRecv(kind: .dealerRecv, pointer: recv))
    }
}

/// A ROUTER socket: every message carries the routing key of the peer as its
/// first frame.
public final class RouterSocket: Socket, @unchecked Sendable, Receiving, ReportingNow, Routing, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .router, context: context, options: options)
    }

    /// Splits the socket into a sending and a receiving half, as
    /// `DealerSocket.split()`.
    public func split() async throws -> (send: RouterSend, recv: RouterRecv) {
        let (send, recv) = try await splitHandles()
        return (RouterSend(kind: .routerSend, pointer: send), RouterRecv(kind: .routerRecv, pointer: recv))
    }
}

/// A PUB socket: publisher-side prefix matching, and a drop rather than a
/// block at the high-water mark.
public final class PubSocket: Socket, @unchecked Sendable, Publishing, AudienceCounting, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .pub, context: context, options: options)
    }
}

/// A SUB socket: nothing arrives until something is subscribed to.
public final class SubSocket: Socket, @unchecked Sendable, Receiving, Subscribing, SubscriptionListing, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .sub, context: context, options: options)
    }
}

/// An XPUB socket: PUB, with its subscribers' subscriptions delivered to
/// the application as messages (`%x01` or `%x00` and the prefix).
public final class XPubSocket: Socket, @unchecked Sendable, Receiving, Publishing, Subscribing, AudienceCounting,
    Forwarding, DeviceEnd
{
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .xpub, context: context, options: options)
    }

    /// Splits the socket into a publishing and a receiving half, as
    /// `DealerSocket.split()`.
    public func split() async throws -> (publish: XPubPublish, recv: XPubRecv) {
        let (publish, recv) = try await splitHandles()
        return (XPubPublish(kind: .xpubPublish, pointer: publish), XPubRecv(kind: .xpubRecv, pointer: recv))
    }
}

/// An XSUB socket: SUB, with subscriptions sent upstream as messages.
public final class XSubSocket: Socket, @unchecked Sendable, Receiving, Publishing, Subscribing, SubscriptionListing,
    DeviceEnd
{
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .xsub, context: context, options: options)
    }

    /// Splits the socket into a sending and a receiving half, as
    /// `DealerSocket.split()`.
    public func split() async throws -> (send: XSubSend, recv: XSubRecv) {
        let (send, recv) = try await splitHandles()
        return (XSubSend(kind: .xsubSend, pointer: send), XSubRecv(kind: .xsubRecv, pointer: recv))
    }
}

/// A PUSH socket: round-robin over the workers with room, blocking rather
/// than discarding.
public final class PushSocket: Socket, @unchecked Sendable, Transmitting, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .push, context: context, options: options)
    }
}

/// A PULL socket: the fair-queued sink of a pipeline.
public final class PullSocket: Socket, @unchecked Sendable, Receiving, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .pull, context: context, options: options)
    }
}

/// A PAIR socket: exactly one peer, no reconnection, no routing.
public final class PairSocket: Socket, @unchecked Sendable, Receiving, Transmitting, DeviceEnd {
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(kind: .pair, context: context, options: options)
    }

    /// Whether the one peer is connected.
    public func hasPeer() async throws -> Bool {
        try await ask()
    }

    /// Splits the socket into a sending and a receiving half, as
    /// `DealerSocket.split()`.
    public func split() async throws -> (send: PairSend, recv: PairRecv) {
        let (send, recv) = try await splitHandles()
        return (PairSend(kind: .pairSend, pointer: send), PairRecv(kind: .pairRecv, pointer: recv))
    }
}

// MARK: - The ten halves

/// The sending half of a split DealerSocket.
public final class DealerSend: Half, @unchecked Sendable, Transmitting {}

/// The receiving half of a split DealerSocket.
public final class DealerRecv: Half, @unchecked Sendable, Receiving {}

/// The sending half of a split RouterSocket: the first frame is the routing
/// key.
public final class RouterSend: Half, @unchecked Sendable, ReportingNow, Routing {}

/// The receiving half of a split RouterSocket: every message carries the
/// routing key of the peer.
public final class RouterRecv: Half, @unchecked Sendable, Receiving, Routing {}

/// The sending half of a split PairSocket.
public final class PairSend: Half, @unchecked Sendable, Transmitting {}

/// The receiving half of a split PairSocket.
public final class PairRecv: Half, @unchecked Sendable, Receiving {}

/// The publishing half of a split XPubSocket.
public final class XPubPublish: Half, @unchecked Sendable, Publishing, AudienceCounting {}

/// The receiving half of a split XPubSocket: subscriptions arrive here, and
/// `subscribe`, `unsubscribe` and `refuse` act on the subscriber that spoke
/// last.
public final class XPubRecv: Half, @unchecked Sendable, Receiving, Subscribing, Forwarding {}

/// The sending half of a split XSubSocket: subscriptions and upstream
/// messages.
public final class XSubSend: Half, @unchecked Sendable, Publishing, Subscribing, SubscriptionListing {}

/// The receiving half of a split XSubSocket.
public final class XSubRecv: Half, @unchecked Sendable, Receiving {}
