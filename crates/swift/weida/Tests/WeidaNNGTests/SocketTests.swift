// The integration tier: the eleven protocols over real connections (the
// Python package's tests/integration/test_sockets.py and test_sync.py). The
// first test is a REQ/REP round trip over each of the three transports this
// package exposes; the rest assert the sentence each protocol's manual page
// claims (PUSH never discards, PUB is best effort and says how many copies
// it lost, SUB filters at the receiver, a surveyor's deadline starts at the
// send, BUS travels one hop) rather than merely that bytes moved. Every test
// holds what it uses until it ends (a `defer` that closes it): Swift
// releases an object after its last use.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct SocketTests {
    @Test(arguments: ["tcp", "ipc", "inproc"])
    func aRequestReachesAReplierAndTheReplyComesBack(transport: String) async throws {
        try await withIPCDirectory { directory in
            let url = switch transport {
            case "tcp": "tcp://127.0.0.1:0"
            case "ipc": "ipc://\(directory)/round-trip.sock"
            default: "inproc://\(unique("round-trip"))"
            }
            let context = try Context()
            defer { context.close() }
            let server = try RepSocket(context)
            defer { server.close() }
            let client = try ReqSocket(context)
            defer { client.close() }
            let bound = try await server.listen(url)
            try await client.dial(bound)
            try await client.send(Data("ping"))
            #expect(try await server.recv() == Data("ping"))
            try await server.send(Data("pong"))
            #expect(try await client.recv() == Data("pong"))
        }
    }

    @Test func aReplyNobodyAskedForIsRefusedByName() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        try await server.listen("tcp://127.0.0.1:0")
        let failure = await nngError { try await server.send(Data("unasked")) }
        #expect(failure?.kind == .state && failure?.condition == "NNG_ESTATE")
    }

    @Test func workReachesAPullerAndAPushWithoutOneTimesOut() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(puller, pusher)
        try await pusher.send(Data("task"))
        #expect(try await puller.recv() == Data("task"))
        // A PUSH never discards: with no eligible peer it waits and then
        // says so.
        let alone = try PushSocket(context, options: SocketOptions(sendTimeout: .milliseconds(200)))
        defer { alone.close() }
        #expect(await nngError { try await alone.send(Data("nowhere")) }?.kind == .timedOut)
        #expect(nngError(sync: { try alone.sendNowait(Data("nowhere")) })?.kind == .timedOut)
    }

    @Test func aSubscriberIsSentOnlyWhatItAskedFor() async throws {
        let context = try Context()
        defer { context.close() }
        let publisher = try PubSocket(context)
        defer { publisher.close() }
        let subscriber = try SubSocket(context, options: SocketOptions(subscribe: [Data("weather.")]))
        defer { subscriber.close() }
        try await connected(publisher, subscriber)
        #expect(try subscriber.subscriptions == [Data("weather.")])
        // The filter is the subscriber's, not the publisher's.
        #expect(try publisher.send(Data("sports.result")).queued == 1)
        try publisher.send(Data("weather.rain"))
        #expect(try await subscriber.recv() == Data("weather.rain"))
        // The unsubscribed publication was dropped here.
        #expect(try subscriber.discarded == 1)
    }

    @Test func subscriptionsAreHeldUntilCancelled() async throws {
        let context = try Context()
        defer { context.close() }
        let subscriber = try SubSocket(context)
        defer { subscriber.close() }
        try subscriber.subscribe(Data())
        try subscriber.subscribe(Data("a"))
        // The empty prefix is a subscription.
        #expect(try subscriber.subscriptions == [Data(), Data("a")])
        try subscriber.unsubscribe(Data("a"))
        #expect(nngError(sync: { try subscriber.unsubscribe(Data("a")) })?.kind == .noEnt)
        #expect(try subscriber.subscriptions.count == 1)
    }

    @Test func aPublicationWithNoSubscriberReachesNobodyAndSucceeds() async throws {
        let context = try Context()
        defer { context.close() }
        let publisher = try PubSocket(context)
        defer { publisher.close() }
        try await publisher.listen("tcp://127.0.0.1:0")
        #expect(try publisher.send(Data("nobody is listening")) == Broadcast(queued: 0, dropped: 0))
    }

    @Test func aPairTalksBothWays() async throws {
        let context = try Context()
        defer { context.close() }
        let first = try Pair1Socket(context)
        defer { first.close() }
        let second = try Pair1Socket(context)
        defer { second.close() }
        try await connected(first, second)
        try await second.send(Data("hello"))
        #expect(try await first.recv() == Data("hello"))
        try first.sendNowait(Data("hello back"))
        #expect(try await second.recv() == Data("hello back"))
    }

    @Test func aSurveyReachesEveryRespondentAndTheDeadlineEndsIt() async throws {
        let context = try Context()
        defer { context.close() }
        // The answers must come inside the survey; the window is generous so
        // a slow machine still makes it, and the last collect waits it out.
        let surveyor = try SurveyorSocket(context, options: SocketOptions(surveyTime: .seconds(2)))
        defer { surveyor.close() }
        let url = try await surveyor.listen("tcp://127.0.0.1:0")
        let respondents = [try RespondentSocket(context), try RespondentSocket(context)]
        defer { respondents.forEach { $0.close() } }
        for respondent in respondents {
            try await respondent.dial(url)
        }
        try await untilPipes(surveyor, 2)
        try await surveyor.send(Data("who is there"))
        for respondent in respondents {
            #expect(try await respondent.recv() == Data("who is there"))
            try await respondent.send(Data("here"))
        }
        for _ in 0..<2 {
            #expect(try await surveyor.recv() == Data("here"))
        }
        // The deadline started at the send, so the third collect ends it.
        #expect(await nngError { try await surveyor.recv() }?.kind == .timedOut)
    }

    @Test func aBusMessageReachesEveryDirectlyConnectedPeer() async throws {
        let context = try Context()
        defer { context.close() }
        let hub = try BusSocket(context)
        defer { hub.close() }
        let url = try await hub.listen("tcp://127.0.0.1:0")
        let spokes = [try BusSocket(context), try BusSocket(context)]
        defer { spokes.forEach { $0.close() } }
        for spoke in spokes {
            try await spoke.dial(url)
        }
        try await untilPipes(hub, 2)
        #expect(try hub.send(Data("to everyone")) == Broadcast(queued: 2, dropped: 0))
        for spoke in spokes {
            #expect(try await spoke.recv() == Data("to everyone"))
        }
    }

    @Test func aClosedSocketSaysSoRatherThanHanging() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        try await puller.listen("tcp://127.0.0.1:0")
        try puller.closeSocket()
        #expect(await nngError { try await puller.recv() }?.kind == .objectClosed)
    }

    @Test func aCancelledReceiveLeavesTheSocketUsable() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(puller, pusher)
        let waiting = Task { try await puller.recv() }
        try await until { puller.handle.waiting == 1 }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        try await pusher.send(Data("after the cancel"))
        #expect(try await puller.recv() == Data("after the cancel"))
    }

    @Test func aMessageTakenByACancelledReceiveIsReadByTheNextOne() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(puller, pusher)
        let waiting = Task { try await puller.recv() }
        try await until { puller.handle.waiting == 1 }
        // The message and the cancel race: the receive returns it or leaves
        // its take in flight for the next one, which never loses it.
        try pusher.sendNowait(Data("m1"))
        waiting.cancel()
        let got = try? await waiting.value
        let message = if let got { got } else { try await puller.recv() }
        #expect(message == Data("m1"))
    }

    @Test func aCancelledTaskTriesOnceAndDoesNotWait() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(puller, pusher)
        let cancelled = { @Sendable in
            Task { () async throws -> Data in
                withUnsafeCurrentTask { $0?.cancel() }
                return try await puller.recv()
            }
        }
        await #expect(throws: CancellationError.self) { try await cancelled().value }
        try await pusher.send(Data("queued"))
        // Once the message is queued, the one try a cancelled task makes
        // takes it.
        while true {
            if let got = try? await cancelled().value {
                #expect(got == Data("queued"))
                break
            }
            try await Task.sleep(for: .milliseconds(5))
        }
    }

    @Test func twoTasksMayUseOneSocketAtOnce() async throws {
        // SP has no thread rule, so a suspended receive does not hold the
        // socket.
        let context = try Context()
        defer { context.close() }
        let left = try Pair0Socket(context)
        defer { left.close() }
        let right = try Pair0Socket(context)
        defer { right.close() }
        try await connected(left, right)
        let receiving = Task { try await left.recv() }
        try await until { left.handle.waiting == 1 }
        try await left.send(Data("outbound"))
        #expect(try await right.recv() == Data("outbound"))
        try await right.send(Data("inbound"))
        #expect(try await receiving.value == Data("inbound"))
        #expect(nngError(sync: { try left.recvNowait() })?.kind == .wouldBlock)
    }

    @Test func aWildcardListenReportsThePortItGot() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let url = try await socket.listen("tcp://127.0.0.1:0")
        #expect(url.hasPrefix("tcp://127.0.0.1:") && url != "tcp://127.0.0.1:0")
    }

    @Test func aDialThatDoesNotWaitFindsItsPeerLater() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        let url = try await puller.listen("tcp://127.0.0.1:0")
        #expect(try pusher.dialNowait(url) == url)
        try await pusher.send(Data("whenever"))
        #expect(try await puller.recv() == Data("whenever"))
    }

    @Test func aStalledReceiveBecomesAnErrorRatherThanAHang() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context, options: SocketOptions(recvTimeout: .milliseconds(200)))
        defer { puller.close() }
        try await puller.listen("tcp://127.0.0.1:0")
        // The socket's bound is the library's ETIMEDOUT.
        let failure = await nngError { try await puller.recv() }
        #expect(failure?.kind == .timedOut && failure?.code == .timedOut)
    }

    @Test func aStalledSendBecomesAnErrorRatherThanAHang() async throws {
        let context = try Context()
        defer { context.close() }
        let pusher = try PushSocket(context, options: SocketOptions(sendTimeout: .milliseconds(200)))
        defer { pusher.close() }
        #expect(await nngError { try await pusher.send(Data("nowhere")) }?.kind == .timedOut)
    }

    @Test func aTaskSuspendedInAReceiveDoesNotStopAnother() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context)
        defer { puller.close() }
        let url = try await puller.listen("tcp://127.0.0.1:0")
        let received = Task { try await puller.recv() }
        try await until { puller.handle.waiting == 1 }
        // This task runs while the other one waits.
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await pusher.dial(url)
        try await pusher.send(Data("from the other task"))
        #expect(try await received.value == Data("from the other task"))
    }

    @Test func aReceiveFilterOnTheSubscriberWorksFromTasksOfTheirOwn() async throws {
        // test_sync.py's subscription filter: the publisher and the
        // subscriber each in a task of its own.
        let context = try Context()
        defer { context.close() }
        let publisher = try PubSocket(context)
        defer { publisher.close() }
        let subscriber = try SubSocket(context, options: SocketOptions(subscribe: [Data("a.")]))
        defer { subscriber.close() }
        try await connected(publisher, subscriber, "inproc://\(unique("filter"))")
        let receiving = Task { try await subscriber.recv() }
        let publishing = Task {
            try publisher.send(Data("b.skipped"))
            try publisher.send(Data("a.kept"))
        }
        try await publishing.value
        #expect(try await receiving.value == Data("a.kept"))
    }
}
