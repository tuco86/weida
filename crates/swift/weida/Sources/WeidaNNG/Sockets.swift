// The eleven socket types and the three context types. Each has the surface
// every socket has (Socket) and the methods of what its protocol does.

import CWeida
import Foundation
import WeidaCore

/// A REQ socket: send a request, then receive its reply. Its own `send` and
/// `recv` are one implicit context, as NNG's are; `context()` opens more,
/// and several contexts on one socket run their transactions in parallel.
public final class ReqSocket: Socket, @unchecked Sendable {
    /// Opens a REQ socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, reqKind, options, open: weida_nng_req_socket_new)
    }

    /// Sends a request on the socket's own context, waiting for room under
    /// `sendTimeout` (`.timedOut`); a request not yet queued when the task
    /// is cancelled is withdrawn. A second send cancels interest in the
    /// first reply.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_req_socket_send, weida_nng_req_socket_send_op_fd, weida_nng_req_socket_send_op_wait,
            weida_nng_req_socket_send_op_drop)
    }

    /// Receives the reply: `.state` with no request outstanding, `.timedOut`
    /// past `recvTimeout`. A cancelled receive loses nothing.
    public func recv() async throws -> Data {
        try await receive(weida_nng_req_socket_recv_fd, weida_nng_req_socket_recv)
    }

    /// Opens a REQ context of its own on this socket (`nng_ctx_open`): its
    /// own request id, resend deadline and outstanding request.
    public func context() throws -> ReqContext {
        try ReqContext(self, open: weida_nng_req_socket_context)
    }

    /// The context the socket's own `send` and `recv` use, as a handle of
    /// its own sharing that transaction.
    public func implicitContext() throws -> ReqContext {
        try ReqContext(self, open: weida_nng_req_socket_implicit_context)
    }

    /// `NNG_OPT_REQ_RESENDTIME` in force: how long a context waits for its
    /// reply before it sends the request again.
    public var resendTime: Duration {
        get throws {
            micros(try reading { weida_nng_req_socket_resend_time_us($0) })
        }
    }
}

/// A REP socket: receive a request, then answer it. The tag stack of the
/// request is remembered and written back in front of the reply, which is
/// how an answer finds its way home through any number of devices.
public final class RepSocket: Socket, @unchecked Sendable {
    /// Opens a REP socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, repKind, options, open: weida_nng_rep_socket_new)
    }

    /// Receives the next request.
    public func recv() async throws -> Data {
        try await receive(weida_nng_rep_socket_recv_fd, weida_nng_rep_socket_recv)
    }

    /// Sends the reply to the request received last: `.state` when nothing
    /// was received; a reply whose requester has gone is discarded, not
    /// reported.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_rep_socket_send, weida_nng_rep_socket_send_op_fd, weida_nng_rep_socket_send_op_wait,
            weida_nng_rep_socket_send_op_drop)
    }

    /// Opens a REP context of its own on this socket: it receives a request
    /// and answers that one.
    public func context() throws -> ReplyContext {
        try ReplyContext(rep: self, open: weida_nng_rep_socket_context)
    }

    /// The context the socket's own `recv` and `send` use.
    public func implicitContext() throws -> ReplyContext {
        try ReplyContext(rep: self, open: weida_nng_rep_socket_implicit_context)
    }

    /// How many requests the socket received and had to discard.
    public var dropped: UInt64 {
        get throws {
            try reading { weida_nng_rep_socket_dropped($0) }
        }
    }
}

/// A PUSH socket: send only, round-robin over the peers that can take a
/// message now. A PUSH never discards: with no eligible peer the send waits
/// and then reports `.timedOut`.
public final class PushSocket: Socket, @unchecked Sendable {
    /// Opens a PUSH socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, pushKind, options, open: weida_nng_push_socket_new)
    }

    /// Sends one message, waiting for a puller with room under
    /// `sendTimeout` (`.timedOut`).
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_push_socket_send, weida_nng_push_socket_send_op_fd, weida_nng_push_socket_send_op_wait,
            weida_nng_push_socket_send_op_drop)
    }

    /// Queues the message if a peer can take it now, and throws `.timedOut`
    /// if none can: NNG's own answer to a non-blocking send with no eligible
    /// peer.
    public func sendNowait(_ body: Data) throws {
        try trySend(body, weida_nng_push_socket_try_send)
    }
}

/// A PULL socket: receive only, fair-queued over its pipes.
public final class PullSocket: Socket, @unchecked Sendable {
    /// Opens a PULL socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, pullKind, options, open: weida_nng_pull_socket_new)
    }

    /// Receives the next message.
    public func recv() async throws -> Data {
        try await receive(weida_nng_pull_socket_recv_fd, weida_nng_pull_socket_recv)
    }

    /// The next message if one is queued, `.wouldBlock` (NNG's EAGAIN) if
    /// none is.
    public func recvNowait() throws -> Data {
        try receiveNowait(weida_nng_pull_socket_recv)
    }
}

/// A PUB socket: send only, one copy to every subscriber. There is no
/// filtering here, because SP filters at the receiver: every subscriber
/// gets every publication and drops what it did not ask for.
public final class PubSocket: Socket, @unchecked Sendable {
    /// Opens a PUB socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, pubKind, options, open: weida_nng_pub_socket_new)
    }

    /// Sends one copy to every connected subscriber and reports what became
    /// of them. It never waits: a subscriber whose queue is full has its
    /// copy discarded and the send still succeeds, so the answer counts
    /// both.
    @discardableResult
    public func send(_ body: Data) throws -> Broadcast {
        try broadcast(body, weida_nng_pub_socket_send)
    }
}

/// A SUB socket: receive only, and only what matches a subscription.
/// Nothing is delivered until a prefix is subscribed.
public final class SubSocket: Socket, @unchecked Sendable {
    /// Opens a SUB socket on `context`, subscribed to `options.subscribe` in
    /// order; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, subKind, options, sub: true, open: weida_nng_sub_socket_new)
        for prefix in options?.subscribe ?? [] {
            try subscribe(prefix)
        }
    }

    /// Receives the next message that matches a subscription.
    public func recv() async throws -> Data {
        try await receive(weida_nng_sub_socket_recv_fd, weida_nng_sub_socket_recv)
    }

    /// The next message if one is queued, `.wouldBlock` if none is.
    public func recvNowait() throws -> Data {
        try receiveNowait(weida_nng_sub_socket_recv)
    }

    /// Subscribes to a byte prefix; the empty prefix admits everything. The
    /// match happens here, at the receiver, which is where SP puts it.
    public func subscribe(_ prefix: Data) throws {
        try handle.call { s in
            try withBytes(prefix) { try check(weida_nng_sub_socket_subscribe(s, $0, $1)) }
        }
    }

    /// Cancels one subscription: `.noEnt` for a prefix not held.
    public func unsubscribe(_ prefix: Data) throws {
        try handle.call { s in
            try withBytes(prefix) { try check(weida_nng_sub_socket_unsubscribe(s, $0, $1)) }
        }
    }

    /// Every prefix the socket holds, a snapshot.
    public var subscriptions: [Data] {
        get throws {
            var out: OpaquePointer?
            try handle.call { try check(weida_nng_sub_socket_subscriptions($0, &out)) }
            defer { weida_nng_subscriptions_drop(out) }
            return list(weida_nng_subscriptions_len(out)) { i in
                var n = 0
                let prefix = weida_nng_subscriptions_at(out, i, &n)
                return bytes(prefix, n)
            }
        }
    }

    /// How many publications the socket threw away: filtered out, or
    /// dropped because its queue was full.
    public var discarded: UInt64 {
        get throws {
            try reading { weida_nng_sub_socket_discarded($0) }
        }
    }
}

/// A PAIR v0 socket: one peer at a time, in both directions, with no
/// protocol header at all, which is what makes v0 the legacy-compatible
/// choice.
public final class Pair0Socket: Socket, @unchecked Sendable {
    /// Opens a PAIR v0 socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, pair0Kind, options, open: weida_nng_pair0_socket_new)
    }

    /// Sends one message to the peer, waiting for room under `sendTimeout`.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_pair0_socket_send, weida_nng_pair0_socket_send_op_fd, weida_nng_pair0_socket_send_op_wait,
            weida_nng_pair0_socket_send_op_drop)
    }

    /// Queues the message if the peer can take it now, `.timedOut` if it
    /// cannot.
    public func sendNowait(_ body: Data) throws {
        try trySend(body, weida_nng_pair0_socket_try_send)
    }

    /// Receives the next message.
    public func recv() async throws -> Data {
        try await receive(weida_nng_pair0_socket_recv_fd, weida_nng_pair0_socket_recv)
    }

    /// The next message if one is queued, `.wouldBlock` if none is.
    public func recvNowait() throws -> Data {
        try receiveNowait(weida_nng_pair0_socket_recv)
    }
}

/// A PAIR v1 socket: one peer at a time, with a hop count. The 32-bit
/// hop-count word in front of the body is what makes a forwarding topology
/// safe: a message past `maxTTL` hops is dropped and the pipe is kept.
/// Polyamorous mode is refused by the library itself.
public final class Pair1Socket: Socket, @unchecked Sendable {
    /// Opens a PAIR v1 socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, pair1Kind, options, open: weida_nng_pair1_socket_new)
    }

    /// Sends one message to the peer, waiting for room under `sendTimeout`.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_pair1_socket_send, weida_nng_pair1_socket_send_op_fd, weida_nng_pair1_socket_send_op_wait,
            weida_nng_pair1_socket_send_op_drop)
    }

    /// Queues the message if the peer can take it now, `.timedOut` if it
    /// cannot.
    public func sendNowait(_ body: Data) throws {
        try trySend(body, weida_nng_pair1_socket_try_send)
    }

    /// Receives the next message.
    public func recv() async throws -> Data {
        try await receive(weida_nng_pair1_socket_recv_fd, weida_nng_pair1_socket_recv)
    }

    /// How many messages were dropped because they had travelled more than
    /// `maxTTL` hops.
    public var droppedOverTTL: UInt64 {
        get throws {
            try reading { weida_nng_pair1_socket_dropped_over_ttl($0) }
        }
    }

    /// The hop limit in force.
    public var maxTTL: Int {
        get throws {
            try reading { weida_nng_pair1_socket_max_ttl($0) }
        }
    }
}

/// A SURVEYOR socket: broadcast a survey, then collect answers until the
/// deadline. The deadline starts at the send and runs for `surveyTime`;
/// when it expires the collect reports `.timedOut`, which is
/// indistinguishable from silence because that is all SP gives a surveyor.
public final class SurveyorSocket: Socket, @unchecked Sendable {
    /// Opens a SURVEYOR socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, surveyorKind, options, open: weida_nng_surveyor_socket_new)
    }

    /// Sends the survey on the socket's own context and starts its
    /// deadline.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_surveyor_socket_send, weida_nng_surveyor_socket_send_op_fd,
            weida_nng_surveyor_socket_send_op_wait, weida_nng_surveyor_socket_send_op_drop)
    }

    /// Receives the next response: `.state` with no survey, `.timedOut` once
    /// the deadline passed, `.state` after that.
    public func recv() async throws -> Data {
        try await receive(weida_nng_surveyor_socket_recv_fd, weida_nng_surveyor_socket_recv)
    }

    /// Opens a survey context of its own, with its own deadline.
    public func context() throws -> SurveyContext {
        try SurveyContext(self, open: weida_nng_surveyor_socket_context)
    }

    /// The context the socket's own `send` and `recv` use.
    public func implicitContext() throws -> SurveyContext {
        try SurveyContext(self, open: weida_nng_surveyor_socket_implicit_context)
    }

    /// A survey's deadline in force.
    public var surveyTime: Duration {
        get throws {
            micros(try reading { weida_nng_surveyor_socket_survey_time_us($0) })
        }
    }

    /// How many responses were discarded because their survey's deadline
    /// had passed.
    public var discardedLate: UInt64 {
        get throws {
            try reading { weida_nng_surveyor_socket_discarded_late($0) }
        }
    }
}

/// A RESPONDENT socket: receive a survey, then answer it, or do not, which
/// SP treats as absence rather than failure.
public final class RespondentSocket: Socket, @unchecked Sendable {
    /// Opens a RESPONDENT socket on `context`; nil options are the
    /// defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, respondentKind, options, open: weida_nng_respondent_socket_new)
    }

    /// Receives the next survey.
    public func recv() async throws -> Data {
        try await receive(weida_nng_respondent_socket_recv_fd, weida_nng_respondent_socket_recv)
    }

    /// Answers the survey received last.
    public func send(_ body: Data) async throws {
        try await send(
            body, weida_nng_respondent_socket_send, weida_nng_respondent_socket_send_op_fd,
            weida_nng_respondent_socket_send_op_wait, weida_nng_respondent_socket_send_op_drop)
    }

    /// Opens a RESPONDENT context of its own: it receives a survey and
    /// answers that one.
    public func context() throws -> ReplyContext {
        try ReplyContext(respondent: self, open: weida_nng_respondent_socket_context)
    }

    /// The context the socket's own `recv` and `send` use.
    public func implicitContext() throws -> ReplyContext {
        try ReplyContext(respondent: self, open: weida_nng_respondent_socket_implicit_context)
    }

    /// How many surveys the socket received and had to discard.
    public var dropped: UInt64 {
        get throws {
            try reading { weida_nng_respondent_socket_dropped($0) }
        }
    }
}

/// A BUS socket: one hop, best effort, to every directly connected peer. A
/// mesh must be fully connected for every node to see a message.
public final class BusSocket: Socket, @unchecked Sendable {
    /// Opens a BUS socket on `context`; nil options are the defaults.
    public init(_ context: Context, options: SocketOptions? = nil) throws {
        try super.init(context, busKind, options, open: weida_nng_bus_socket_new)
    }

    /// Sends one copy to every connected peer and reports what became of
    /// them. It never waits.
    @discardableResult
    public func send(_ body: Data) throws -> Broadcast {
        try broadcast(body, weida_nng_bus_socket_send)
    }

    /// Receives the next message.
    public func recv() async throws -> Data {
        try await receive(weida_nng_bus_socket_recv_fd, weida_nng_bus_socket_recv)
    }

    /// The next message if one is queued, `.wouldBlock` if none is.
    public func recvNowait() throws -> Data {
        try receiveNowait(weida_nng_bus_socket_recv)
    }
}

/// One REQ transaction: send a request, then receive its reply. The request
/// id is this context's, so two contexts on one socket may have two requests
/// outstanding and each reply finds its own.
public final class ReqContext: SocketContext, @unchecked Sendable {
    init(_ socket: ReqSocket, open: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32) throws {
        try super.init(
            socket, open: open, drop: weida_nng_req_ctx_drop, id: weida_nng_req_ctx_id, send: weida_nng_req_ctx_send,
            sendFd: weida_nng_req_ctx_send_op_fd, sendWait: weida_nng_req_ctx_send_op_wait,
            sendDrop: weida_nng_req_ctx_send_op_drop, recv: weida_nng_req_ctx_recv, recvFd: weida_nng_req_ctx_recv_fd)
    }
}

/// One REP or RESPONDENT transaction: receive, then answer what was
/// received. An answer nobody asked for is `.state`, which is the protocol's
/// own refusal and is per context rather than per socket.
public final class ReplyContext: SocketContext, @unchecked Sendable {
    init(rep socket: RepSocket, open: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32) throws {
        try super.init(
            socket, open: open, drop: weida_nng_rep_ctx_drop, id: weida_nng_rep_ctx_id, send: weida_nng_rep_ctx_send,
            sendFd: weida_nng_rep_ctx_send_op_fd, sendWait: weida_nng_rep_ctx_send_op_wait,
            sendDrop: weida_nng_rep_ctx_send_op_drop, recv: weida_nng_rep_ctx_recv, recvFd: weida_nng_rep_ctx_recv_fd)
    }

    init(respondent socket: RespondentSocket, open: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32) throws {
        try super.init(
            socket, open: open, drop: weida_nng_respondent_ctx_drop, id: weida_nng_respondent_ctx_id,
            send: weida_nng_respondent_ctx_send, sendFd: weida_nng_respondent_ctx_send_op_fd,
            sendWait: weida_nng_respondent_ctx_send_op_wait, sendDrop: weida_nng_respondent_ctx_send_op_drop,
            recv: weida_nng_respondent_ctx_recv, recvFd: weida_nng_respondent_ctx_recv_fd)
    }
}

/// One survey: send, then collect until this context's own deadline expires
/// with `.timedOut`. The deadline starts at the send, so two contexts
/// surveying at different moments expire at different moments.
public final class SurveyContext: SocketContext, @unchecked Sendable {
    init(_ socket: SurveyorSocket, open: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32) throws {
        try super.init(
            socket, open: open, drop: weida_nng_surveyor_ctx_drop, id: weida_nng_surveyor_ctx_id,
            send: weida_nng_surveyor_ctx_send, sendFd: weida_nng_surveyor_ctx_send_op_fd,
            sendWait: weida_nng_surveyor_ctx_send_op_wait, sendDrop: weida_nng_surveyor_ctx_send_op_drop,
            recv: weida_nng_surveyor_ctx_recv, recvFd: weida_nng_surveyor_ctx_recv_fd)
    }
}

// The shared surface of each socket type (SocketKind).

let reqKind = SocketKind(
    name: "ReqSocket", drop: weida_nng_req_socket_drop,
    dial: weida_nng_req_socket_dial_with, dialFd: weida_nng_req_socket_dial_op_fd,
    dialWait: weida_nng_req_socket_dial_op_wait, dialDrop: weida_nng_req_socket_dial_op_drop,
    listen: weida_nng_req_socket_listen_with, listenFd: weida_nng_req_socket_listen_op_fd,
    listenWait: weida_nng_req_socket_listen_op_wait, listenDrop: weida_nng_req_socket_listen_op_drop,
    dialNonblocking: weida_nng_req_socket_dial_nonblocking, notify: weida_nng_req_socket_notify,
    pipeCount: weida_nng_req_socket_pipe_count, pipeInfos: weida_nng_req_socket_pipe_infos,
    protocolOf: weida_nng_req_socket_protocol, close: weida_nng_req_socket_close)

let repKind = SocketKind(
    name: "RepSocket", drop: weida_nng_rep_socket_drop,
    dial: weida_nng_rep_socket_dial_with, dialFd: weida_nng_rep_socket_dial_op_fd,
    dialWait: weida_nng_rep_socket_dial_op_wait, dialDrop: weida_nng_rep_socket_dial_op_drop,
    listen: weida_nng_rep_socket_listen_with, listenFd: weida_nng_rep_socket_listen_op_fd,
    listenWait: weida_nng_rep_socket_listen_op_wait, listenDrop: weida_nng_rep_socket_listen_op_drop,
    dialNonblocking: weida_nng_rep_socket_dial_nonblocking, notify: weida_nng_rep_socket_notify,
    pipeCount: weida_nng_rep_socket_pipe_count, pipeInfos: weida_nng_rep_socket_pipe_infos,
    protocolOf: weida_nng_rep_socket_protocol, close: weida_nng_rep_socket_close)

let pushKind = SocketKind(
    name: "PushSocket", drop: weida_nng_push_socket_drop,
    dial: weida_nng_push_socket_dial_with, dialFd: weida_nng_push_socket_dial_op_fd,
    dialWait: weida_nng_push_socket_dial_op_wait, dialDrop: weida_nng_push_socket_dial_op_drop,
    listen: weida_nng_push_socket_listen_with, listenFd: weida_nng_push_socket_listen_op_fd,
    listenWait: weida_nng_push_socket_listen_op_wait, listenDrop: weida_nng_push_socket_listen_op_drop,
    dialNonblocking: weida_nng_push_socket_dial_nonblocking, notify: weida_nng_push_socket_notify,
    pipeCount: weida_nng_push_socket_pipe_count, pipeInfos: weida_nng_push_socket_pipe_infos,
    protocolOf: weida_nng_push_socket_protocol, close: weida_nng_push_socket_close)

let pullKind = SocketKind(
    name: "PullSocket", drop: weida_nng_pull_socket_drop,
    dial: weida_nng_pull_socket_dial_with, dialFd: weida_nng_pull_socket_dial_op_fd,
    dialWait: weida_nng_pull_socket_dial_op_wait, dialDrop: weida_nng_pull_socket_dial_op_drop,
    listen: weida_nng_pull_socket_listen_with, listenFd: weida_nng_pull_socket_listen_op_fd,
    listenWait: weida_nng_pull_socket_listen_op_wait, listenDrop: weida_nng_pull_socket_listen_op_drop,
    dialNonblocking: weida_nng_pull_socket_dial_nonblocking, notify: weida_nng_pull_socket_notify,
    pipeCount: weida_nng_pull_socket_pipe_count, pipeInfos: weida_nng_pull_socket_pipe_infos,
    protocolOf: weida_nng_pull_socket_protocol, close: weida_nng_pull_socket_close)

let pubKind = SocketKind(
    name: "PubSocket", drop: weida_nng_pub_socket_drop,
    dial: weida_nng_pub_socket_dial_with, dialFd: weida_nng_pub_socket_dial_op_fd,
    dialWait: weida_nng_pub_socket_dial_op_wait, dialDrop: weida_nng_pub_socket_dial_op_drop,
    listen: weida_nng_pub_socket_listen_with, listenFd: weida_nng_pub_socket_listen_op_fd,
    listenWait: weida_nng_pub_socket_listen_op_wait, listenDrop: weida_nng_pub_socket_listen_op_drop,
    dialNonblocking: weida_nng_pub_socket_dial_nonblocking, notify: weida_nng_pub_socket_notify,
    pipeCount: weida_nng_pub_socket_pipe_count, pipeInfos: weida_nng_pub_socket_pipe_infos,
    protocolOf: weida_nng_pub_socket_protocol, close: weida_nng_pub_socket_close)

let subKind = SocketKind(
    name: "SubSocket", drop: weida_nng_sub_socket_drop,
    dial: weida_nng_sub_socket_dial_with, dialFd: weida_nng_sub_socket_dial_op_fd,
    dialWait: weida_nng_sub_socket_dial_op_wait, dialDrop: weida_nng_sub_socket_dial_op_drop,
    listen: weida_nng_sub_socket_listen_with, listenFd: weida_nng_sub_socket_listen_op_fd,
    listenWait: weida_nng_sub_socket_listen_op_wait, listenDrop: weida_nng_sub_socket_listen_op_drop,
    dialNonblocking: weida_nng_sub_socket_dial_nonblocking, notify: weida_nng_sub_socket_notify,
    pipeCount: weida_nng_sub_socket_pipe_count, pipeInfos: weida_nng_sub_socket_pipe_infos,
    protocolOf: weida_nng_sub_socket_protocol, close: weida_nng_sub_socket_close)

let pair0Kind = SocketKind(
    name: "Pair0Socket", drop: weida_nng_pair0_socket_drop,
    dial: weida_nng_pair0_socket_dial_with, dialFd: weida_nng_pair0_socket_dial_op_fd,
    dialWait: weida_nng_pair0_socket_dial_op_wait, dialDrop: weida_nng_pair0_socket_dial_op_drop,
    listen: weida_nng_pair0_socket_listen_with, listenFd: weida_nng_pair0_socket_listen_op_fd,
    listenWait: weida_nng_pair0_socket_listen_op_wait, listenDrop: weida_nng_pair0_socket_listen_op_drop,
    dialNonblocking: weida_nng_pair0_socket_dial_nonblocking, notify: weida_nng_pair0_socket_notify,
    pipeCount: weida_nng_pair0_socket_pipe_count, pipeInfos: weida_nng_pair0_socket_pipe_infos,
    protocolOf: weida_nng_pair0_socket_protocol, close: weida_nng_pair0_socket_close)

let pair1Kind = SocketKind(
    name: "Pair1Socket", drop: weida_nng_pair1_socket_drop,
    dial: weida_nng_pair1_socket_dial_with, dialFd: weida_nng_pair1_socket_dial_op_fd,
    dialWait: weida_nng_pair1_socket_dial_op_wait, dialDrop: weida_nng_pair1_socket_dial_op_drop,
    listen: weida_nng_pair1_socket_listen_with, listenFd: weida_nng_pair1_socket_listen_op_fd,
    listenWait: weida_nng_pair1_socket_listen_op_wait, listenDrop: weida_nng_pair1_socket_listen_op_drop,
    dialNonblocking: weida_nng_pair1_socket_dial_nonblocking, notify: weida_nng_pair1_socket_notify,
    pipeCount: weida_nng_pair1_socket_pipe_count, pipeInfos: weida_nng_pair1_socket_pipe_infos,
    protocolOf: weida_nng_pair1_socket_protocol, close: weida_nng_pair1_socket_close)

let surveyorKind = SocketKind(
    name: "SurveyorSocket", drop: weida_nng_surveyor_socket_drop,
    dial: weida_nng_surveyor_socket_dial_with, dialFd: weida_nng_surveyor_socket_dial_op_fd,
    dialWait: weida_nng_surveyor_socket_dial_op_wait, dialDrop: weida_nng_surveyor_socket_dial_op_drop,
    listen: weida_nng_surveyor_socket_listen_with, listenFd: weida_nng_surveyor_socket_listen_op_fd,
    listenWait: weida_nng_surveyor_socket_listen_op_wait, listenDrop: weida_nng_surveyor_socket_listen_op_drop,
    dialNonblocking: weida_nng_surveyor_socket_dial_nonblocking, notify: weida_nng_surveyor_socket_notify,
    pipeCount: weida_nng_surveyor_socket_pipe_count, pipeInfos: weida_nng_surveyor_socket_pipe_infos,
    protocolOf: weida_nng_surveyor_socket_protocol, close: weida_nng_surveyor_socket_close)

let respondentKind = SocketKind(
    name: "RespondentSocket", drop: weida_nng_respondent_socket_drop,
    dial: weida_nng_respondent_socket_dial_with, dialFd: weida_nng_respondent_socket_dial_op_fd,
    dialWait: weida_nng_respondent_socket_dial_op_wait, dialDrop: weida_nng_respondent_socket_dial_op_drop,
    listen: weida_nng_respondent_socket_listen_with, listenFd: weida_nng_respondent_socket_listen_op_fd,
    listenWait: weida_nng_respondent_socket_listen_op_wait, listenDrop: weida_nng_respondent_socket_listen_op_drop,
    dialNonblocking: weida_nng_respondent_socket_dial_nonblocking, notify: weida_nng_respondent_socket_notify,
    pipeCount: weida_nng_respondent_socket_pipe_count, pipeInfos: weida_nng_respondent_socket_pipe_infos,
    protocolOf: weida_nng_respondent_socket_protocol, close: weida_nng_respondent_socket_close)

let busKind = SocketKind(
    name: "BusSocket", drop: weida_nng_bus_socket_drop,
    dial: weida_nng_bus_socket_dial_with, dialFd: weida_nng_bus_socket_dial_op_fd,
    dialWait: weida_nng_bus_socket_dial_op_wait, dialDrop: weida_nng_bus_socket_dial_op_drop,
    listen: weida_nng_bus_socket_listen_with, listenFd: weida_nng_bus_socket_listen_op_fd,
    listenWait: weida_nng_bus_socket_listen_op_wait, listenDrop: weida_nng_bus_socket_listen_op_drop,
    dialNonblocking: weida_nng_bus_socket_dial_nonblocking, notify: weida_nng_bus_socket_notify,
    pipeCount: weida_nng_bus_socket_pipe_count, pipeInfos: weida_nng_bus_socket_pipe_infos,
    protocolOf: weida_nng_bus_socket_protocol, close: weida_nng_bus_socket_close)

let rawKind = SocketKind(
    name: "RawSocket", drop: weida_nng_raw_socket_drop,
    dial: weida_nng_raw_socket_dial_with, dialFd: weida_nng_raw_socket_dial_op_fd,
    dialWait: weida_nng_raw_socket_dial_op_wait, dialDrop: weida_nng_raw_socket_dial_op_drop,
    listen: weida_nng_raw_socket_listen_with, listenFd: weida_nng_raw_socket_listen_op_fd,
    listenWait: weida_nng_raw_socket_listen_op_wait, listenDrop: weida_nng_raw_socket_listen_op_drop,
    dialNonblocking: weida_nng_raw_socket_dial_nonblocking, notify: weida_nng_raw_socket_notify,
    pipeCount: weida_nng_raw_socket_pipe_count, pipeInfos: weida_nng_raw_socket_pipe_infos,
    protocolOf: weida_nng_raw_socket_protocol, close: weida_nng_raw_socket_close)
