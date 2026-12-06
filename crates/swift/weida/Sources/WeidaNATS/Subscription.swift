import CWeida
import Foundation
import WeidaCore

/// What one take of a stream yields: an item, or the stream's end.
enum Taken<Item: Sendable>: Sendable {
    case item(Item)
    case end
}

/// One SUB: the messages the server delivers to it, and what it asked for.
/// It keeps its connection alive in the library, so a program that keeps a
/// subscription and closes the `Connection` still has its messages.
///
/// `for try await message in subscription` yields the messages and ends
/// with the subscription: when it is unsubscribed, when its
/// auto-unsubscribe count is reached, when the server refuses it
/// (`refusal`) or when the connection ends, once every message was taken.
/// `next()` is the same as a call. A receive whose task is cancelled loses
/// nothing: its last attempt returns what arrived in that instant, and
/// otherwise the take stays in flight in the library and the next receive
/// gets it. Several tasks may take from one subscription; each message goes
/// to one of them. Closing it unsubscribes, as dropping the library's
/// Subscription does, and every receive waiting on it throws `.closed`.
public final class Subscription: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Message

    let handle: Handle
    /// The sid this client chose, which every MSG of the subscription
    /// carries.
    public let sid: UInt64
    /// The subject or pattern the subscription asked for.
    public let subject: String
    /// The queue group the subscription joined; nil for none.
    public let queueGroup: String?

    /// Takes a subscription and copies out what never changes: its sid,
    /// subject and queue group. Throws, dropping it, when the sid cannot be
    /// read.
    init(_ s: OpaquePointer) throws {
        handle = Handle(s) { weida_nats_subscription_drop($0) }
        var sid: UInt64 = 0
        let status = weida_nats_subscription_sid(s, &sid)
        do {
            try check(status)
        } catch {
            handle.close()
            throw error
        }
        self.sid = sid
        var n = 0
        let subject = weida_nats_subscription_subject(s, &n)
        self.subject = string(subject, n) ?? ""
        let group = weida_nats_subscription_queue_group(s, &n)
        queueGroup = string(group, n)
    }

    /// The next message, suspending until one comes; nil once the
    /// subscription has ended and every message was taken.
    public func next() async throws -> Message? {
        switch try await take() {
        case .item(let message): message
        case .end: nil
        }
    }

    /// The next message if one is queued; nil when none is, and once the
    /// subscription has ended. It never waits; beside a receive suspended in
    /// another task it may find nothing, since that take holds what arrives
    /// next.
    public func tryNext() throws -> Message? {
        try handle.call { s in
            switch try attempt(s) {
            case .item(let message)?: message
            case .end?, nil: nil
            }
        }
    }

    /// The messages, over `next()`. Leaving the loop loses nothing and
    /// leaves the subscription usable.
    public func makeAsyncIterator() -> AsyncThrowingStream<Message, any Error>.Iterator {
        stream { [self] in try await next() }.makeAsyncIterator()
    }

    /// Removes the subscription now (UNSUB <sid>). It does not wait behind
    /// a receive in another task, which ends with nil. Messages the server
    /// had already written stay readable: dropping them would pretend the
    /// UNSUB travelled back in time. Idempotent.
    public func unsubscribe() async throws {
        _ = try await handle.wait(fd: weida_nats_subscription_fd) { s in
            try pending(weida_nats_subscription_unsubscribe(s, 0))
        }
    }

    /// Removes the subscription once it has received `maxMsgs` messages in
    /// total (UNSUB <sid> <max>), as the server counts them (a copy this
    /// client had no room for counts too), so one that has had that many
    /// ends at once. The count is this client's too, whatever the server
    /// sends.
    public func unsubscribeAfter(_ maxMsgs: UInt64) async throws {
        _ = try await handle.wait(fd: weida_nats_subscription_fd) { s in
            try pending(weida_nats_subscription_unsubscribe_after(s, maxMsgs, 0))
        }
    }

    /// How many copies for this subscription were dropped because its queue
    /// (`ConnectOptions.subscriptionQueue` messages, or `maxQueuedBytes`
    /// over the connection) was full: Core NATS is at-most-once, and
    /// blocking would stall every other subscription. Exact while no receive
    /// is in flight; while one is, the count as of the last take that began
    /// or finished.
    public var dropped: UInt64 {
        get throws {
            try handle.call { s in
                var out: UInt64 = 0
                try check(weida_nats_subscription_dropped(s, &out))
                return out
            }
        }
    }

    /// The server's refusal that ended the subscription; nil where it did
    /// not end that way (as of the last take, as `dropped`).
    public var refusal: Refusal? {
        get throws {
            try handle.call { s in
                var out: OpaquePointer?
                let status = weida_nats_subscription_refusal(s, &out)
                try check(status)
                guard status == 1, let refusal = out else {
                    return nil
                }
                return Refusal(taking: refusal)
            }
        }
    }

    /// Releases the subscription, which unsubscribes; every receive waiting
    /// on it throws `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        let group = queueGroup.map { ", queueGroup: \"\($0)\"" } ?? ""
        return "Subscription(\"\(subject)\", sid: \(sid)\(group))"
    }

    private func take() async throws -> Taken<Message> {
        try await handle.take(fd: weida_nats_subscription_fd, attempt)
    }

    /// One try for the next message: nil for none yet.
    private func attempt(_ s: OpaquePointer) throws -> Taken<Message>? {
        var out: OpaquePointer?
        let status = weida_nats_subscription_next(s, 0, &out)
        guard try pending(status) != nil else {
            return nil
        }
        guard let message = out else {
            return .end
        }
        return .item(try Message(taking: message))
    }
}

/// The refusals the server sent from the moment of the `Connection.refusals()`
/// call on: the `-ERR`s that leave the connection alone.
/// `ConnectOptions.refusalQueue` bounds what is kept for a reader that falls
/// behind, and `lost` counts what was let go. It ends with the connection,
/// once every refusal was taken. A take behaves as `Subscription.next()`'s.
public final class Refusals: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Refusal

    let handle: Handle

    init(_ r: OpaquePointer?) {
        handle = Handle(r) { weida_nats_refusals_drop($0) }
    }

    /// The next refusal, suspending until one comes; nil once the connection
    /// has ended and every refusal was taken.
    public func next() async throws -> Refusal? {
        switch try await handle.take(fd: weida_nats_refusals_fd, attempt) {
        case .item(let refusal): refusal
        case .end: nil
        }
    }

    /// The next refusal if one is queued; nil when none is, and once the
    /// connection has ended.
    public func tryNext() throws -> Refusal? {
        try handle.call { r in
            switch try attempt(r) {
            case .item(let refusal)?: refusal
            case .end?, nil: nil
            }
        }
    }

    /// The refusals, over `next()`. Leaving the loop loses nothing.
    public func makeAsyncIterator() -> AsyncThrowingStream<Refusal, any Error>.Iterator {
        stream { [self] in try await next() }.makeAsyncIterator()
    }

    /// How many refusals this reader missed because it was too far behind to
    /// have them kept (`ConnectOptions.refusalQueue`). Exact while no take is
    /// in flight; while one is, the count as of the last take that finished.
    public var lost: UInt64 {
        get throws {
            try handle.call { r in
                var out: UInt64 = 0
                try check(weida_nats_refusals_lost(r, &out))
                return out
            }
        }
    }

    /// Releases the reader; every take waiting on it throws `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Refusals()"
    }

    /// One try for the next refusal: nil for none yet.
    private func attempt(_ r: OpaquePointer) throws -> Taken<Refusal>? {
        var out: OpaquePointer?
        let status = weida_nats_refusals_next(r, 0, &out)
        guard try pending(status) != nil else {
            return nil
        }
        return out.map { .item(Refusal(taking: $0)) } ?? .end
    }
}
