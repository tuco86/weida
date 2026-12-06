import CWeida
import Foundation
import WeidaCore

/// One link: a sender's or a receiver's end, its operations, its reads, and
/// the stream of its deliveries and events. `for try await delivery in
/// link` is the receive loop (Python's `async for`), which ends when the
/// link detaches; `nextDelivery()` is its call form.
///
/// The library lends the link to one operation at a time, in the order they
/// were started: a send waiting for credit holds the link until it finishes
/// or its task is cancelled. A take of the link's events or deliveries
/// yields to every other call and starts again after it, losing nothing. The
/// reads (`credit`, `negotiated`, `state`, ...) answer while an operation of
/// the link runs by waiting for it to end. `close()` releases the handle;
/// the AMQP detach is `detach`.
public final class Link: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Delivery

    let handle: Handle
    /// The session the link was attached on.
    public let session: Session
    /// The link's name, its identity between the two containers.
    public let name: String
    /// Which end of the link this is.
    public let role: Role
    /// This end's handle: the number it writes into every frame it sends.
    public let outputHandle: UInt32

    init(_ l: OpaquePointer, session: Session) {
        var n = 0
        let name = weida_amqp_link_name(l, &n)
        self.name = string(name, n) ?? ""
        role = Role(wire: weida_amqp_link_role(l)) ?? .sender
        outputHandle = weida_amqp_link_output_handle(l)
        handle = Handle(l) { weida_amqp_link_drop($0) }
        self.session = session
    }

    // MARK: Reads

    /// The peer's handle, nil before its answering attach: a different
    /// number in general, which is why the answer is correlated by name.
    public func inputHandle() async throws -> UInt32? {
        try await handle.access { l in
            var out: UInt32 = 0
            let status = weida_amqp_link_input_handle(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return .some(status == 1 ? out : nil)
        }
    }

    /// What the answering attach said: the settle modes actually in force
    /// and the termini the peer actually created (a broker may narrow
    /// rcv-settle-mode from second to first); nil before it arrived.
    public func negotiated() async throws -> Negotiated? {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_negotiated(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return .some(status == 1 ? try Negotiated(taking: made(out, "negotiated")) : nil)
        }
    }

    /// The source the peer says is in place, nil before its answering
    /// attach or when it refused to provide one.
    public func remoteSource() async throws -> Source? {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_remote_source(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return .some(status == 1 ? try Source(taking: made(out, "source")) : nil)
        }
    }

    /// The target the peer says is in place, nil before its answering
    /// attach or when it refused to provide one.
    public func remoteTarget() async throws -> Target? {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_remote_target(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return .some(status == 1 ? try Target(taking: made(out, "target")) : nil)
        }
    }

    /// The link's credit now.
    public func credit() async throws -> Credit {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_credit(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return Credit(taking: try made(out, "credit"))
        }
    }

    /// Where the link is.
    public func state() async throws -> LinkState {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_get_state(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try LinkState(taking: made(out, "link state"))
        }
    }

    /// Whether a message could go out now. Three conditions, because the
    /// protocol has three: attached, link credit, and room in the session
    /// window; a generous grant with a full window sends nothing.
    public func maySend() async throws -> Bool {
        try await handle.access { l in
            try pending(weida_amqp_link_may_send(l)).map { $0 == 1 }
        }
    }

    /// The deliveries this end still holds state for, in delivery-id order.
    /// Empty is the answer an application usually wants: nothing
    /// outstanding in either direction.
    public func unsettled() async throws -> [Pending] {
        try await handle.access { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_unsettled(l, &out)
            guard try pending(status) != nil else {
                return nil
            }
            let unsettled = try made(out, "unsettled")
            defer { weida_amqp_unsettled_drop(unsettled) }
            return try list(weida_amqp_unsettled_len(unsettled)) { i in
                var entry: OpaquePointer?
                try check(weida_amqp_unsettled_at(unsettled, i, &entry))
                return try Pending(taking: made(entry, "pending"))
            }
        }
    }

    // MARK: Credit

    /// Grants a receiver's credit for `credit` more messages. Sets rather
    /// than adds: what goes on the wire is the absolute limit delivery-count
    /// + link-credit, so granting 10 twice grants 10. Nothing arrives before
    /// credit is granted, and this package grants none by itself.
    public func grantCredit(_ credit: UInt32) async throws {
        _ = try await start(handle) { weida_amqp_link_grant_credit($0, credit, $1) }
            .finish(fd: weida_amqp_link_grant_credit_op_fd, drop: weida_amqp_link_grant_credit_op_drop) {
                try pending(weida_amqp_link_grant_credit_op_wait($0, 0))
            }
    }

    /// Asks a receiver's sender to drain: consume the credit that is left
    /// and report. What turns "wait for a message" into "wait for a
    /// definite answer".
    public func drain() async throws {
        _ = try await start(handle) { weida_amqp_link_drain($0, $1) }
            .finish(fd: weida_amqp_link_drain_op_fd, drop: weida_amqp_link_drain_op_drop) {
                try pending(weida_amqp_link_drain_op_wait($0, 0))
            }
    }

    /// Stops a receiver with flow(link-credit=0, echo=true): transfers in
    /// flight may still arrive, and the echoed flow is the marker after
    /// which none will.
    public func stop() async throws {
        _ = try await start(handle) { weida_amqp_link_stop($0, $1) }
            .finish(fd: weida_amqp_link_stop_op_fd, drop: weida_amqp_link_stop_op_drop) {
                try pending(weida_amqp_link_stop_op_wait($0, 0))
            }
    }

    /// Grows a receiver's session window back and tells the peer
    /// (`Session.flow` for the link that holds the credit).
    public func replenishSessionWindow() async throws {
        _ = try await start(handle) { weida_amqp_link_replenish_session_window($0, $1) }
            .finish(
                fd: weida_amqp_link_replenish_session_window_op_fd,
                drop: weida_amqp_link_replenish_session_window_op_drop
            ) {
                try pending(weida_amqp_link_replenish_session_window_op_wait($0, 0))
            }
    }

    // MARK: Sending

    /// Sends one message of a sender and returns once it is on the wire,
    /// without waiting for its outcome: for a caller that wants many in
    /// flight and waits for each with `settled`; the credit and the window
    /// still bound how many are. A send waiting for credit holds the link;
    /// cancelling its task withdraws it.
    public func sendNowait(_ message: Message) async throws -> Sent {
        try await message.withBuilt { m in
            try start(handle) { weida_amqp_link_send($0, m, $1) }
        }.finish(fd: weida_amqp_link_send_op_fd, drop: weida_amqp_link_send_op_drop) { op in
            var out: OpaquePointer?
            let status = weida_amqp_link_send_op_wait(op, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return Sent(taking: try made(out, "sent"))
        }
    }

    /// `sendNowait` of a message already encoded (`Message.encoded()`, a
    /// delivery's `payload`): the octets are not parsed again, so a
    /// forwarder passes on what it received unchanged.
    public func sendPayloadNowait(_ payload: Data) async throws -> Sent {
        try await withBytes(payload) { bytes, count in
            try start(handle) { weida_amqp_link_send_payload($0, bytes, count, $1) }
        }.finish(fd: weida_amqp_link_send_payload_op_fd, drop: weida_amqp_link_send_payload_op_drop) { op in
            var out: OpaquePointer?
            let status = weida_amqp_link_send_payload_op_wait(op, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return Sent(taking: try made(out, "sent"))
        }
    }

    /// Sends one message of a sender and waits for its terminal state: the
    /// outcome the receiver committed to, not a boolean and not "the octets
    /// left". On a link that settles as it sends (snd-settle-mode settled)
    /// nothing is coming, and this returns nil once the message is on the
    /// wire. When the task is cancelled once the message is on the wire,
    /// the failure is an `OutcomeError` naming the delivery, whose outcome
    /// stays with the link for `settled`.
    public func send(_ message: Message) async throws -> Outcome? {
        try await outcome(of: sendNowait(message))
    }

    /// `send` of a message already encoded.
    public func sendPayload(_ payload: Data) async throws -> Outcome? {
        try await outcome(of: sendPayloadNowait(payload))
    }

    private func outcome(of sent: Sent) async throws -> Outcome? {
        if sent.settled {
            return nil
        }
        do {
            return try await settled(sent.deliveryID)
        } catch let cancelled as CancellationError {
            throw OutcomeError(deliveryID: sent.deliveryID, cause: cancelled)
        }
    }

    /// Waits for the terminal state of one delivery this end sent: when it
    /// is settled at both ends, the only point at which the answer cannot
    /// change. Taking it frees the delivery's place in the unsettled map. A
    /// delivery this end does not hold (settled on send, settled already,
    /// never sent from here) is `.configuration`: waiting for an answer
    /// that cannot arrive is what a request API must not let a caller do. A
    /// wait whose task is cancelled keeps the outcome: one its op took in
    /// the last attempt is returned, and an op that had not finished leaves
    /// it with the link for the next `settled` of that delivery.
    public func settled(_ deliveryID: UInt32) async throws -> Outcome {
        try await start(handle) { weida_amqp_link_settled($0, deliveryID, $1) }
            .finish(fd: weida_amqp_link_settled_op_fd, drop: weida_amqp_link_settled_op_drop) { op in
                var out: OpaquePointer?
                let status = weida_amqp_link_settled_op_wait(op, 0, &out)
                guard try pending(status) != nil else {
                    return nil
                }
                return try Outcome(taking: made(out, "outcome"))
            }
    }

    // MARK: Receiving

    /// A receiver's next whole message, skipping the events that are not
    /// one; nil once the link detached and every delivery was taken. A take
    /// whose task is cancelled loses nothing: a delivery taken in its last
    /// attempt is returned, and otherwise the take stays in flight in the
    /// library for the next one.
    public func nextDelivery() async throws -> Delivery? {
        let taken: Taken<Delivery> = try await handle.take(fd: weida_amqp_link_events_fd) { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_next_delivery(l, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            guard let out else {
                return .end
            }
            return .item(Delivery(taking: out))
        }
        return taken.item
    }

    /// The deliveries, over `nextDelivery()`: the loop ends when the link
    /// detaches. Leaving it loses nothing and leaves the link usable.
    public func makeAsyncIterator() -> AsyncThrowingStream<Delivery, any Error>.Iterator {
        stream { [self] in try await nextDelivery() }.makeAsyncIterator()
    }

    /// The link's next event of any kind: a delivery, the outcome of a
    /// delivery this end sent (reading it takes it, so a link is read either
    /// through its events or through `send` and `settled`, not both), a flow
    /// with the credit it reports, the detach; nil after the last.
    public func nextEvent() async throws -> LinkEvent? {
        let taken: Taken<LinkEvent> = try await handle.take(fd: weida_amqp_link_events_fd) { l in
            var out: OpaquePointer?
            let status = weida_amqp_link_next_event(l, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            guard let out else {
                return .end
            }
            return .item(try LinkEvent(taking: out))
        }
        return taken.item
    }

    /// The link's events, over `nextEvent()`.
    public var events: AsyncThrowingStream<LinkEvent, any Error> {
        stream { [self] in try await nextEvent() }
    }

    // MARK: Settling

    /// Accepts a delivery: the message was processed and the sender may
    /// retire it.
    public func accept(_ deliveryID: UInt32) async throws {
        _ = try await start(handle) { weida_amqp_link_accept($0, deliveryID, $1) }
            .finish(fd: weida_amqp_link_accept_op_fd, drop: weida_amqp_link_accept_op_drop) {
                try pending(weida_amqp_link_accept_op_wait($0, 0))
            }
    }

    /// Rejects a delivery as invalid and unprocessable, with the error
    /// `condition` (an `amqp:` symbol) and `description`: not redelivered by
    /// this node, and it increments delivery-count, which a redelivery limit
    /// counts.
    public func reject(_ deliveryID: UInt32, condition: String? = nil, description: String? = nil) async throws {
        if condition == nil && description != nil {
            throw Lib.inval("a rejection's description needs a condition")
        }
        let op = try Lib.withOptionalCString(condition, argument: "the condition") { c in
            try Lib.withOptionalCString(description, argument: "the description") { d in
                try start(handle) { weida_amqp_link_reject($0, deliveryID, c, d, $1) }
            }
        }
        _ = try await op.finish(fd: weida_amqp_link_reject_op_fd, drop: weida_amqp_link_reject_op_drop) {
            try pending(weida_amqp_link_reject_op_wait($0, 0))
        }
    }

    /// Releases a delivery, unchanged and available again; delivery-count
    /// is not incremented.
    public func release(_ deliveryID: UInt32) async throws {
        _ = try await start(handle) { weida_amqp_link_release($0, deliveryID, $1) }
            .finish(fd: weida_amqp_link_release_op_fd, drop: weida_amqp_link_release_op_drop) {
                try pending(weida_amqp_link_release_op_wait($0, 0))
            }
    }

    /// Makes a delivery available again, with a note. Both flags are
    /// tri-state because the specification gives them no default: nil leaves
    /// the node's own policy in charge, which is not false.
    public func modify(_ deliveryID: UInt32, deliveryFailed: Bool? = nil, undeliverableHere: Bool? = nil) async throws {
        let failed = tristate(deliveryFailed)
        let here = tristate(undeliverableHere)
        _ = try await start(handle) { weida_amqp_link_modify($0, deliveryID, failed, here, $1) }
            .finish(fd: weida_amqp_link_modify_op_fd, drop: weida_amqp_link_modify_op_drop) {
                try pending(weida_amqp_link_modify_op_wait($0, 0))
            }
    }

    /// Settles every delivery this end holds in `first` through `last` with
    /// one disposition (Python's `settle_range`): one frame for a batch is
    /// the point of the range. Deliveries in it this end no longer holds are
    /// not there, which is idempotence rather than an error.
    public func settleRange(from first: UInt32, through last: UInt32, _ disposition: Disposition) async throws {
        _ = try await disposition.withBuilt { o in
            try start(handle) { weida_amqp_link_settle($0, first, last, o, $1) }
        }.finish(fd: weida_amqp_link_settle_op_fd, drop: weida_amqp_link_settle_op_drop) {
            try pending(weida_amqp_link_settle_op_wait($0, 0))
        }
    }

    /// Detaches the link and returns once the peer's detach answered it:
    /// `closed` destroys the endpoint at both ends, false is the detach that
    /// keeps the terminus (Part 2 section 2.6.4); with a `condition` (an
    /// `amqp:` symbol) and `description` the detach carries that error.
    /// Idempotent.
    public func detach(closed: Bool = true, condition: String? = nil, description: String? = nil) async throws {
        let op = try Lib.withOptionalCString(condition, argument: "the condition") { c in
            try Lib.withOptionalCString(description, argument: "the description") { d in
                try start(handle) { weida_amqp_link_detach($0, closed ? 1 : 0, c, d, $1) }
            }
        }
        _ = try await op.finish(fd: weida_amqp_link_detach_op_fd, drop: weida_amqp_link_detach_op_drop) {
            try pending(weida_amqp_link_detach_op_wait($0, 0))
        }
    }

    /// Releases the caller's reference to the link now: a take waiting on
    /// it, and every wait of an operation, throws `.closed`; operations in
    /// flight in the library go on. It is not the AMQP detach (`detach`).
    public func close() {
        handle.close()
    }

    public var description: String {
        "Link(\"\(name)\", \(role.rawValue))"
    }
}

/// One link's credit, counted in messages.
public struct Credit: Sendable, Hashable {
    public var role: Role
    /// Where the sequence has reached (an RFC 1982 serial number, not a
    /// count).
    public var deliveryCount: UInt32
    /// How many more messages may be sent: zero is a stall, not an error.
    public var linkCredit: UInt32
    /// The sender's backlog.
    public var available: UInt32
    /// Whether the receiver asked the sender to drain.
    public var drain: Bool
    /// The absolute limit the two ends agree on, deliveryCount + linkCredit
    /// in serial arithmetic.
    public var deliveryLimit: UInt32
    /// Whether one more message may be sent; the session window must permit
    /// the frame as well.
    public var maySend: Bool

    init(taking c: OpaquePointer) {
        defer { weida_amqp_credit_drop(c) }
        role = Role(wire: weida_amqp_credit_role(c)) ?? .sender
        deliveryCount = weida_amqp_credit_delivery_count(c)
        linkCredit = weida_amqp_credit_link_credit(c)
        available = weida_amqp_credit_available(c)
        drain = weida_amqp_credit_drain(c) == 1
        deliveryLimit = weida_amqp_credit_delivery_limit(c)
        maySend = weida_amqp_credit_may_send(c) == 1
    }
}

/// What the answering attach reported, worth reading rather than assuming.
public struct Negotiated: Sendable, Hashable {
    public var sndSettleMode: SenderSettleMode
    public var rcvSettleMode: ReceiverSettleMode
    /// The termini the peer set, nil where it refused to provide one (after
    /// which it MUST detach).
    public var remoteSource: Source?
    public var remoteTarget: Target?
    /// The peer's limit, nil for none.
    public var remoteMaxMessageSize: UInt64?
    public var remoteOfferedCapabilities: [String]

    /// The address the peer says the source has, nil where it gave none.
    public var sourceAddress: String? {
        remoteSource?.address
    }

    /// The address the peer says the target has, nil where it gave none.
    public var targetAddress: String? {
        remoteTarget?.address
    }

    init(taking n: OpaquePointer) throws {
        defer { weida_amqp_negotiated_drop(n) }
        sndSettleMode = SenderSettleMode(wire: weida_amqp_negotiated_snd_settle_mode(n)) ?? .mixed
        rcvSettleMode = ReceiverSettleMode(wire: weida_amqp_negotiated_rcv_settle_mode(n)) ?? .first
        remoteOfferedCapabilities = strings(weida_amqp_negotiated_remote_offered_capability_count(n)) {
            weida_amqp_negotiated_remote_offered_capability_at(n, $0, $1)
        }
        let size = weida_amqp_negotiated_remote_max_message_size(n)
        remoteMaxMessageSize = size < 0 ? nil : UInt64(size)
        var source: OpaquePointer?
        var status = weida_amqp_negotiated_remote_source(n, &source)
        try check(status)
        if status == 1 {
            remoteSource = try Source(taking: made(source, "source"))
        }
        var target: OpaquePointer?
        status = weida_amqp_negotiated_remote_target(n, &target)
        try check(status)
        if status == 1 {
            remoteTarget = try Target(taking: made(target, "target"))
        }
    }
}

/// Where a link is.
public struct LinkState: Sendable, Hashable {
    public var kind: LinkStateKind
    /// Whether deliveries may flow.
    public var isUsable: Bool
    /// The condition either end gave when the link detached, nil for none.
    public var condition: Condition?

    init(taking s: OpaquePointer) throws {
        defer { weida_amqp_link_state_drop(s) }
        kind = LinkStateKind(wire: weida_amqp_link_state_kind(s)) ?? .detached
        isUsable = weida_amqp_link_state_is_usable(s) == 1
        condition = try Condition.taken { weida_amqp_link_state_condition(s, $0) }
    }
}

/// One delivery this end still holds state for: this end's outcome and the
/// peer's, nil where none is known yet, and who settled.
public struct Pending: Sendable, Hashable {
    public var deliveryID: UInt32
    public var deliveryTag: Data
    public var ours: Outcome?
    public var theirs: Outcome?
    public var settledHere: Bool
    public var settledThere: Bool

    init(taking p: OpaquePointer) throws {
        defer { weida_amqp_pending_drop(p) }
        var n = 0
        deliveryID = weida_amqp_pending_delivery_id(p)
        let tag = weida_amqp_pending_delivery_tag(p, &n)
        deliveryTag = bytes(tag, n)
        settledHere = weida_amqp_pending_settled_here(p) == 1
        settledThere = weida_amqp_pending_settled_there(p) == 1
        ours = try Outcome.taken { weida_amqp_pending_ours(p, $0) }
        theirs = try Outcome.taken { weida_amqp_pending_theirs(p, $0) }
    }
}

/// One event of a link, copied out when it arrived.
public enum LinkEvent: Sendable, CustomStringConvertible {
    /// A delivery.
    case delivery(Delivery)
    /// The peer's outcome of a delivery this end sent, and whether it is now
    /// settled at both ends (false for a provisional answer under
    /// rcv-settle-mode second).
    case outcome(deliveryID: UInt32, Outcome, settled: Bool)
    /// A flow, with the credit it reports.
    case flow(Credit)
    /// The detach, with the condition either end gave (nil for none).
    case detached(Condition?)

    public var description: String {
        switch self {
        case .delivery(let delivery): "LinkEvent(delivery, \(delivery))"
        case .outcome(let id, let outcome, let settled): "LinkEvent(outcome, \(id), \(outcome), settled: \(settled))"
        case .flow(let credit): "LinkEvent(flow, credit: \(credit.linkCredit))"
        case .detached(let condition): condition.map { "LinkEvent(detached, \($0.text))" } ?? "LinkEvent(detached)"
        }
    }

    /// Copies an event out and drops it.
    init(taking e: OpaquePointer) throws {
        defer { weida_amqp_link_event_drop(e) }
        let kind = weida_amqp_link_event_kind(e)
        switch kind {
        case WEIDA_AMQP_LINK_EVENT_DELIVERY:
            var out: OpaquePointer?
            try check(weida_amqp_link_event_delivery(e, &out))
            self = .delivery(Delivery(taking: try made(out, "delivery")))
        case WEIDA_AMQP_LINK_EVENT_OUTCOME:
            var id: UInt32 = 0
            var outcome: OpaquePointer?
            var settled: Int32 = 0
            try check(weida_amqp_link_event_outcome(e, &id, &outcome, &settled))
            self = .outcome(deliveryID: id, try Outcome(taking: made(outcome, "outcome")), settled: settled == 1)
        case WEIDA_AMQP_LINK_EVENT_FLOW:
            var out: OpaquePointer?
            try check(weida_amqp_link_event_credit(e, &out))
            self = .flow(Credit(taking: try made(out, "credit")))
        case WEIDA_AMQP_LINK_EVENT_DETACHED:
            self = .detached(try Condition.taken { weida_amqp_link_event_condition(e, $0) })
        default:
            // A kind this library added and this package does not know:
            // reported as such rather than mapped onto one of the above.
            throw AMQPError.configuration(
                "this package does not know the link event kind \(kind); WeidaAMQP is older than libweida_amqp")
        }
    }
}
