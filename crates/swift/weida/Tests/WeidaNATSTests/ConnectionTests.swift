// The integration tier against the scripted server of Server.swift (the
// Python package's tests/integration/test_asyncio.py and test_sync.py, which
// are one surface here, and the JavaScript, JVM and Go packages' additions).
// What is asserted beyond "a message crossed": the two wildcards reach the
// subscription that asked for them, delivered by a server that routes; a
// queue group's name is on the wire; a request has three outcomes and they
// are three kinds; unsubscribeAfter(1) ends the subscription; headers cross
// in both directions, names and order kept; a receive whose task is
// cancelled leaves the subscription usable and loses nothing; closing a
// connection ends every wait on it.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

/// Connects to `server`; the caller closes the connection.
func connected(_ server: Server, _ options: ConnectOptions = ConnectOptions()) async throws -> Connection {
    try await Connection.connect("127.0.0.1", port: server.port, options: options)
}

/// The subscription's next message, which must come.
func next(_ subscription: Subscription, sourceLocation: SourceLocation = #_sourceLocation) async throws -> Message {
    try #require(await subscription.next(), "the subscription ended", sourceLocation: sourceLocation)
}

/// The payloads of `messages` as text.
func payloads(_ messages: [Message]) -> [String] {
    messages.map { String($0.payload) }
}

@Suite(.enabled(if: integration))
struct ConnectionTests {
    @Test func aPublishReachesASubscription() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let state = try connection.state
        #expect(state.kind == .connected && state.isUsable && state.why == nil && state.description == "connected")
        #expect(try connection.headersSupported && connection.maxPayload == 1_048_576 && connection.info.serverName == "scripted")
        let orders = try await connection.subscribe("orders.created")
        defer { orders.close() }
        try await connection.publish("orders.created", Data("one"))
        let message = try await next(orders)
        #expect(message.subjectString == "orders.created" && message.subject == Data("orders.created"))
        #expect(String(message.payload) == "one" && message.sid == orders.sid && message.replyTo == nil)
        #expect(message.headers == nil && message.status == nil && message.statusDescription == nil && !message.isNoResponders)
        try await connection.shutdown()
        #expect(try connection.state.kind == .closed)
        let wire = try await server.rendered(until: "PUB")
        #expect(wire == ["CONNECT", "PING", "SUB orders.created - 1", "PUB orders.created - one"])
    }

    @Test func theTwoWildcardsReachTheRightSubscription() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let oneToken = try await connection.subscribe("orders.*")
        let theRest = try await connection.subscribe("orders.>")
        let exact = try await connection.subscribe("orders.created")
        defer {
            oneToken.close()
            theRest.close()
            exact.close()
        }
        try await connection.publish("orders.created", Data("shallow"))
        try await connection.publish("orders.eu.created", Data("deep"))
        try await connection.flush()
        // `*` is exactly one token, so only the shallow subject reaches it.
        #expect(String(try await next(oneToken).payload) == "shallow")
        // `>` is one or more, so both do, in the order they were published.
        #expect(payloads([try await next(theRest), try await next(theRest)]) == ["shallow", "deep"])
        // A literal subject is not a pattern at all.
        #expect(String(try await next(exact).payload) == "shallow")
        // Both publications were routed before the second message above
        // arrived, so nothing else is on its way.
        #expect(try oneToken.tryNext() == nil && exact.tryNext() == nil)
        #expect(try await server.rendered(until: "SUB").last == "SUB orders.* - 1")
        try await connection.shutdown()
    }

    @Test func aQueueGroupTravelsInTheSubLine() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let workers = try await connection.subscribeWithQueueGroup("work.>", "builders")
        defer { workers.close() }
        #expect(workers.queueGroup == "builders" && workers.subject == "work.>")
        #expect(workers.description == "Subscription(\"work.>\", sid: 1, queueGroup: \"builders\")")
        // A second member of the same group: the server sends one copy
        // between them, which is what a queue group is.
        let second = try await connection.subscribeWithQueueGroup("work.>", "builders")
        defer { second.close() }
        let loner = try await connection.subscribe("work.>")
        defer { loner.close() }
        #expect(loner.queueGroup == nil)
        try await connection.publish("work.item", Data("job"))
        #expect(String(try await next(workers).payload) == "job")
        // An ordinary subscription beside a group still gets its own copy.
        #expect(String(try await next(loner).payload) == "job")
        #expect(try second.tryNext() == nil, "the second member got a copy")
        let subs = try await server.ops(until: "PUB").filter { $0.verb == "SUB" }.map(\.rendered)
        #expect(subs == ["SUB work.> builders 1", "SUB work.> builders 2", "SUB work.> - 3"])
        try await connection.shutdown()
    }

    @Test func aSubscriptionIsAnAsyncSequenceThatEndsWithIt() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        try await connection.publish("orders.a", Data("1"))
        try await connection.publish("orders.b", Data("2"))
        try await connection.flush()
        var seen: [String] = []
        for try await message in orders {
            seen.append(String(message.payload))
            if seen.count == 2 {
                try await orders.unsubscribe()
            }
        }
        // The loop ends by itself once the subscription does: an ended
        // iteration is not a failure.
        #expect(seen == ["1", "2"])
        try await connection.shutdown()
    }

    @Test func leavingTheLoopLosesNothing() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        for payload in ["1", "2"] {
            try await connection.publish("orders.a", Data(payload))
        }
        for try await message in orders {
            #expect(String(message.payload) == "1")
            break
        }
        #expect(String(try await next(orders).payload) == "2", "after the break")
        try await connection.shutdown()
    }

    @Test func unsubscribeAfterOneEndsTheSubscription() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        try await orders.unsubscribeAfter(1)
        // The flush makes the UNSUB a fact on the server before anything is
        // published: PING and PONG are the protocol's only round trip.
        try await connection.flush()
        try await connection.publish("orders.a", Data("1"))
        #expect(String(try await next(orders).payload) == "1")
        // The count is the client's too, so the subscription is over whether
        // or not the server sends more; the end is nil, not a failure.
        #expect(try await orders.next() == nil)
        #expect(try orders.tryNext() == nil, "a try after the end")
        #expect(try await server.rendered(until: "PUB").contains("UNSUB 1 1"))
        try await connection.shutdown()
    }

    @Test func aRequestIsAnswered() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let echo = try await connection.subscribe("service.echo")
        defer { echo.close() }
        let answered = Task {
            let request = try #require(await echo.next())
            let replyTo = try #require(request.replyToString, "a request without a reply subject")
            try await connection.publish(replyTo, Data("pong:") + request.payload)
        }
        let reply = try await connection.request("service.echo", Data("ping"), window: patient)
        try await answered.value
        #expect(String(reply.payload) == "pong:ping" && reply.subjectString?.hasPrefix(inboxPrefix) == true)
        try await connection.shutdown()
    }

    @Test func aRequestAnsweredByAResponderElsewhere() async throws {
        // The responder is the server: what a requester alone in its task
        // sees (Python's synchronous surface).
        let server = try await Server.start()
        defer { server.stop() }
        server.respond(to: "service.echo", with: "pong")
        let connection = try await connected(server)
        defer { connection.close() }
        let reply = try await connection.request("service.echo", Data("ping"), window: patient)
        #expect(String(reply.payload) == "pong" && reply.subjectString?.hasPrefix(inboxPrefix) == true && reply.status == nil)
        try await connection.shutdown()
    }

    @Test func aRequestWithoutAResponderTimesOut() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        // Somebody is subscribed, so there is no 503: the window simply
        // closes, which is the other fact entirely. The subscription is
        // kept: closing it unsubscribes.
        let listening = try await connection.subscribe("service.slow")
        defer { listening.close() }
        try await connection.flush()
        let failure = await natsError { try await connection.request("service.slow", Data("ping"), window: .milliseconds(200)) }
        #expect(failure?.kind == .requestTimeout && failure?.code == .requestTimeout)
        #expect(listening.sid == 1)
        try await connection.shutdown()
    }

    @Test func a503IsNoRespondersAndNotTheTimeoutKind() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        // A window nobody reaches: 503 means nobody was listening, now.
        let failure = await natsError { try await connection.request("nobody.listening", Data("ping"), window: patient) }
        #expect(failure?.kind == .noResponders && failure?.kind != .requestTimeout)
        try await connection.shutdown()
    }

    @Test func requestManyCollectsWhatArrivedInTheWindow() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let fan = try await connection.subscribe("service.fan")
        defer { fan.close() }
        let answered = Task {
            let request = try #require(await fan.next())
            for payload in ["first", "second"] {
                try await connection.publish(try #require(request.replyToString), Data(payload))
            }
        }
        let replies = try await connection.requestMany("service.fan", Data("ping"), window: patient, maxReplies: 2)
        try await answered.value
        #expect(payloads(replies) == ["first", "second"])
        // The server's own responders, two of them.
        server.respond(to: "service.both", with: "one")
        server.respond(to: "service.both", with: "two")
        let both = try await connection.requestMany("service.both", Data("ping"), window: patient, maxReplies: 2)
        #expect(payloads(both) == ["one", "two"])
        // A window that closes on nothing is a result, not a failure.
        let quiet = try await connection.subscribe("service.quiet")
        defer { quiet.close() }
        try await connection.flush()
        #expect(try await connection.requestMany("service.quiet", Data(), window: .milliseconds(100), maxReplies: 3).isEmpty)
        try await connection.shutdown()
    }

    @Test func headersCrossInBothDirections() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let traced = try await connection.subscribe("orders.>")
        defer { traced.close() }
        let sent = [Header("Trace-Id", "abc"), Header("Link", "a"), Header("Link", "b")]
        try await connection.publishWith("orders.created", headers: sent, payload: Data("body"))
        let message = try await next(traced)
        // Order and duplicates survive: the block is a list and not a map.
        #expect(message.headers == sent && String(message.payload) == "body" && message.status == nil)
        #expect(message.header("link", ignoringCase: true) == "a", "the first Link")
        #expect(message.header("trace-id") == nil, "the case of a name is significant")
        #expect(message.header("TRACE-ID", ignoringCase: true) == "abc" && message.header("Missing", ignoringCase: true) == nil)
        // A block of no entries is a block, and a status line travels.
        try await connection.publishWith("orders.created", headers: [], status: 404, statusDescription: "Not Found")
        let empty = try await next(traced)
        #expect(empty.headers == [] && empty.status == 404 && empty.statusDescription == "Not Found" && empty.payload.isEmpty)
        let written = try await server.ops(until: "HPUB").filter { $0.verb == "HPUB" }
        #expect(written.first?.headers == sent && written.first?.payload == Array("body".utf8))
        let second = try await server.op()
        #expect(second.verb == "HPUB" && second.status == 404 && second.statusDescription == "Not Found" && second.headers.isEmpty)
        try await connection.shutdown()
    }

    @Test func aPublishWithAReplySubjectCarriesIt() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let listening = try await connection.subscribe("service.echo")
        defer { listening.close() }
        try await connection.publishWith("service.echo", replyTo: "replies.here", payload: Data("ask"))
        let message = try await next(listening)
        #expect(message.replyToString == "replies.here" && message.replyTo == Data("replies.here"))
        #expect(String(message.payload) == "ask" && message.headers == nil)
        #expect(try await server.rendered(until: "PUB").last == "PUB service.echo replies.here ask")
        try await connection.shutdown()
    }

    @Test func emptyBytesArriveAsEmptyBytes() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        try await connection.publish("orders.empty", Data())
        try await connection.publishWith("orders.empty")
        for _ in 0..<2 {
            let message = try await next(orders)
            #expect(message.payload == Data() && message.payload.isEmpty)
        }
        try await connection.shutdown()
    }

    @Test func aCancelledNextLeavesTheSubscriptionUsable() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        let pending = Task { try await orders.next() }
        try await until { orders.handle.waiting == 1 }
        // While one task waits, a try finds nothing: nothing came.
        #expect(try orders.tryNext() == nil)
        pending.cancel()
        await #expect(throws: CancellationError.self) { try await pending.value }
        try await connection.publish("orders.a", Data("after"))
        #expect(String(try await next(orders).payload) == "after")
        try await connection.shutdown()
    }

    @Test func aMessageTakenByACancelledNextIsNotLost() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.created")
        defer { orders.close() }
        let pending = Task { try await orders.next() }
        try await until { orders.handle.waiting == 1 }
        // The cancel and the message race: either the cancelled receive's
        // last attempt returns it, or the take it left in flight in the
        // library keeps it for the next.
        pending.cancel()
        server.sendMsg("orders.created", sid: orders.sid, "kept")
        let got: Message
        do {
            got = try #require(try await pending.value)
        } catch is CancellationError {
            got = try await next(orders)
        }
        #expect(String(got.payload) == "kept")
        try await connection.flush()
        #expect(try orders.tryNext() == nil, "a second copy")
        try await connection.shutdown()
    }

    @Test func aReceiveWhoseTaskIsCancelledLosesNothing() async throws {
        // Python's next_msg(timeout) that raises RequestTimeout: here the
        // caller cancels the waiting task, which throws CancellationError.
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let quiet = try await connection.subscribe("orders.>")
        defer { quiet.close() }
        let receive = Task { try await quiet.next() }
        try await until { quiet.handle.waiting == 1 }
        receive.cancel()
        await #expect(throws: CancellationError.self) { try await receive.value }
        // A task that is cancelled already tries once and does not wait.
        let ended = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await quiet.next()
        }
        await #expect(throws: CancellationError.self) { try await ended.value }
        try await connection.publish("orders.a", Data("there"))
        try await connection.flush()
        #expect(String(try await next(quiet).payload) == "there")
        try await connection.shutdown()
    }

    @Test func aCancelledRequestLeavesTheConnectionUsable() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let slow = try await connection.subscribe("service.slow")
        defer { slow.close() }
        let pending = Task { try await connection.request("service.slow", Data(), window: patient) }
        try await until { connection.handle.waiting == 1 }
        pending.cancel()
        await #expect(throws: CancellationError.self) { try await pending.value }
        server.respond(to: "service.echo", with: "pong")
        #expect(String(try await connection.request("service.echo", Data(), window: patient).payload) == "pong")
        try await connection.shutdown()
    }

    @Test func aPayloadAboveMaxPayloadIsRefusedBeforeTheWire() async throws {
        var info = fullInfo()
        info["max_payload"] = 16
        let server = try await Server.start(info: info)
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        #expect(try connection.maxPayload == 16)
        let failure = await natsError { try await connection.publish("orders.created", Data(repeating: 0x78, count: 17)) }
        #expect(failure?.kind == .payloadTooLarge && failure?.max == 16 && failure?.message.contains("17") == true)
        // The connection is still usable, which is the point of checking
        // locally: the server would have answered -ERR and closed.
        try await connection.publish("orders.created", Data(repeating: 0x78, count: 16))
        try await connection.shutdown()
    }

    @Test func aSubjectThisClientWillNotSendIsRefused() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        for subject in ["", "a..b", "orders.*", "orders.>.created"] {
            let failure = await natsError { try await connection.publish(subject, Data("x")) }
            #expect(failure?.kind == .invalidSubject && failure?.condition?.isEmpty == false, "\(subject)")
        }
        #expect(await natsError { try await connection.subscribe("orders.>.created") }?.kind == .invalidSubject)
        #expect(await natsError { try await connection.subscribeWithQueueGroup("orders.>", "two words") }?.kind == .invalidSubject)
        #expect(await natsError { try await connection.publishWith("orders.a", replyTo: "a b") }?.kind == .invalidSubject)
        // A C string cannot carry a NUL, so it is refused rather than cut
        // short (a Swift String is always UTF-8, which the ABI requires).
        let nul = await natsError { try await connection.publish("orders.\0", Data("x")) }
        #expect(nul?.kind == .invalidArgument && nul?.message.contains("subject") == true)
        try await connection.shutdown()
    }

    @Test func aSubjectThatIsNotUTF8ReadsBackUnchanged() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        server.sendMsg(Array("orders.".utf8) + [0xFF], sid: orders.sid, "x")
        let message = try await next(orders)
        #expect(message.subject == Data("orders.".utf8) + Data([0xFF]) && message.subjectString == nil)
        try await connection.shutdown()
    }

    @Test func aConnectionOptionReachesTheConnectLine() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server, ConnectOptions(name: "swift", verbose: false, echo: false))
        defer { connection.close() }
        try await connection.flush()
        let line = server.connectLine
        #expect(line["name"] as? String == "swift" && line["echo"] as? Bool == false && line["verbose"] as? Bool == false)
        #expect(line["headers"] as? Bool == true && line["no_responders"] as? Bool == true)
        try await connection.shutdown()
        // Echo left nil sends nothing: the server's default.
        let plain = try await connected(server)
        defer { plain.close() }
        try await plain.flush()
        #expect(server.connectLine["echo"] == nil)
        try await plain.shutdown()
    }

    @Test func aLaterInfoCarriesTheLameDuckNotice() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        #expect(try !connection.isLameDuck)
        let notified = Task { try await connection.lameDuckNotice() }
        try await until { connection.handle.waiting == 1 }
        // An asynchronous INFO, which is how a draining server says so. It
        // names nothing else, and nothing else changes: a topology notice
        // that omits headers must not revoke them.
        try server.sendInfo(["ldm": true])
        #expect(try await notified.value)
        #expect(try connection.isLameDuck && connection.headersSupported && connection.maxPayload == 1_048_576)
        #expect(try connection.info.lameDuck)
        try await connection.shutdown()
    }

    @Test func theAmbientReactorIsAbsentAndASecondConnectionCanShareTheFirstOnes() async throws {
        #expect(await natsError { try Connection.connectCurrent() }?.kind == .runtime)
        let server = try await Server.start()
        let other = try await Server.start()
        defer {
            server.stop()
            other.stop()
        }
        let first = try await connected(server)
        let second = try await Connection.connectSharing(first, "127.0.0.1", port: other.port)
        defer { second.close() }
        #expect(first.reactor === second.reactor)
        let sub = try await second.subscribe("orders.>")
        defer { sub.close() }
        try await second.publish("orders.a", Data("shared"))
        #expect(String(try await next(sub).payload) == "shared")
        // The reactor lives with the last connection on it.
        first.close()
        let third = try await Connection.connectSharing(second, "127.0.0.1", port: server.port)
        defer { third.close() }
        try await third.flush()
        #expect(await natsError { try await Connection.connectSharing(first, "127.0.0.1", port: server.port) }?.kind == .closed)
        try await second.shutdown()
        try await third.shutdown()
        second.close()
        third.close()
        #expect(first.reactor.handle.isClosed, "the last connection closed took the reactor with it")
    }

    @Test func theConnectionEndsWhenTheServerGoesAway() async throws {
        let server = try await Server.start()
        let connection = try await connected(server)
        defer { connection.close() }
        let ending = Task { try await connection.closed() }
        try await until { connection.handle.waiting == 1 }
        server.stop()
        let state = try await ending.value
        #expect(!state.isUsable && (state.kind == .closed || state.kind == .failed))
        // Nothing further can be sent on it, and saying so is not a hang.
        #expect(await natsError { try await connection.publish("orders.a", Data("late")) } != nil)
    }

    @Test func aFailedConnectionKeepsTheReasonInItsState() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let ending = Task { try await connection.closed() }
        try await until { connection.handle.waiting == 1 }
        server.send("-ERR 'Authorization Violation'\r\n")
        let state = try await ending.value
        #expect(state.kind == .failed && state.why?.isEmpty == false && !state.isUsable && state.name == "failed")
        #expect(state.description.hasPrefix("failed: "))
        #expect(try connection.state.why == state.why)
    }

    @Test func infoIsASnapshotOfEveryFieldTheServerSent() async throws {
        var info = fullInfo()
        info["host"] = "0.0.0.0"
        info["port"] = 4222
        info["auth_required"] = true
        info["tls_available"] = true
        info["connect_urls"] = ["10.0.0.2:4222", "10.0.0.3:4222"]
        let server = try await Server.start(info: info)
        defer { server.stop() }
        let connection = try await connected(server, ConnectOptions(token: "t"))
        defer { connection.close() }
        let snapshot = try connection.info
        #expect(snapshot.serverID == "SCRIPTED" && snapshot.serverName == "scripted" && snapshot.version == "2.14.0")
        #expect(snapshot.proto == 1 && snapshot.host == "0.0.0.0" && snapshot.port == 4222 && snapshot.maxPayload == 1_048_576)
        #expect(snapshot.headers && snapshot.authRequired && snapshot.tlsAvailable)
        #expect(!snapshot.tlsRequired && !snapshot.tlsVerify && !snapshot.lameDuck && snapshot.nonce == nil)
        #expect(snapshot.connectURLs == ["10.0.0.2:4222", "10.0.0.3:4222"])
        // A later INFO merges into the connection's; the snapshot taken
        // before does not move.
        try server.sendInfo(["connect_urls": ["10.0.0.4:4222"]])
        try await connection.flush()
        #expect(snapshot.connectURLs == ["10.0.0.2:4222", "10.0.0.3:4222"])
        let now = try connection.info
        #expect(now.connectURLs == ["10.0.0.4:4222"] && now.maxPayload == 1_048_576)
        #expect(server.connectLine["auth_token"] as? String == "t")
        try await connection.shutdown()
    }

    @Test func aSubscriptionOutlivesTheConnectionObject() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        connection.close()
        server.sendMsg("orders.a", sid: orders.sid, "still here")
        #expect(String(try await next(orders).payload) == "still here")
    }

    @Test func shuttingDownTwiceIsNotAFailure() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        try await connection.shutdown()
        try await connection.shutdown()
        #expect(try connection.state.kind == .closed)
        #expect(connection.description == "Connection(closed, maxPayload: 1048576)")
        #expect(await natsError { try await connection.publish("orders.a", Data("late")) } != nil)
    }

    @Test func aBadWindowOrCountIsAConfigurationError() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let negative = await natsError { try await connection.request("service.echo", Data(), window: .seconds(-1)) }
        #expect(negative?.kind == .configuration && negative?.message.contains("window") == true)
        for count: UInt64 in [0, 1 << 62] {
            let failure = await natsError {
                try await connection.requestMany("service.echo", Data(), window: .seconds(1), maxReplies: count)
            }
            #expect(failure?.kind == .configuration, "\(count) replies")
        }
        try await connection.shutdown()
    }

    @Test func anUnsubscribeDoesNotWaitBehindAPendingReceive() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        let pending = Task { try await orders.next() }
        try await until { orders.handle.waiting == 1 }
        try await orders.unsubscribe()
        #expect(try await pending.value == nil, "the pending receive ends with the subscription")
        try await connection.shutdown()
    }

    @Test func closingAConnectionEndsItsPendingWaitsWithClosed() async throws {
        // B-403: a wait on an operation of a closed connection ends with
        // .closed, as in JavaScript, the JVM, Go and WeidaMQTT (Python and
        // BEAM let it run to its own end).
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        let slow = try await connection.subscribe("service.slow")
        defer { slow.close() }
        let request = Task { try await connection.request("service.slow", Data(), window: patient) }
        let notice = Task { try await connection.lameDuckNotice() }
        let ended = Task { try await connection.closed() }
        try await until { connection.handle.waiting == 3 }
        connection.close()
        #expect(await natsError { try await request.value }?.kind == .closed)
        #expect(await natsError { try await notice.value }?.kind == .closed)
        #expect(await natsError { try await ended.value }?.kind == .closed)
        #expect(await natsError { try await connection.publish("orders.a", Data()) }?.kind == .closed)
        #expect(await natsError { try connection.state }?.kind == .closed)
        #expect(connection.description == "Connection(released)")
        // The subscription kept the library's connection: the request
        // reached it. A closed subscription ends its take the same way.
        #expect(try await next(slow).replyTo != nil, "the request without its reply subject")
        let pending = Task { try await slow.next() }
        try await until { slow.handle.waiting == 1 }
        slow.close()
        #expect(await natsError { try await pending.value }?.kind == .closed)
    }

    @Test func aCancelledConnectIsTriedOnceAndAborted() async throws {
        // A peer that accepts and never sends its INFO.
        let silent = try await Peer.start { connection in await connection.drain() }
        defer { silent.close() }
        let ended = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await Connection.connect("127.0.0.1", port: silent.port)
        }
        await #expect(throws: CancellationError.self) { try await ended.value }
        // And a connect whose task is cancelled while it waits, on a shared
        // reactor whose waits the test can see.
        let server = try await Server.start()
        defer { server.stop() }
        let first = try await connected(server)
        defer { first.close() }
        let waiting = Task { try await Connection.connectSharing(first, "127.0.0.1", port: silent.port) }
        try await until { first.reactor.handle.waiting == 1 }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        try await first.flush()
        try await first.shutdown()
    }
}
