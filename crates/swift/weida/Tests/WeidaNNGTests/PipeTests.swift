// The integration tier: pipes, what a socket knows of its connections, and
// the pipe-event gate that lets an application accept or reject one before
// it becomes a pipe (the Python package's tests/integration/test_pipes.py,
// and the JavaScript, JVM and Go packages' additions). The gate is the
// library's pipe-event queue served by a loop of the caller's, in a task of
// its own, while the dial waits (docs/c/nng.md, "The pipe-event queue").

import Foundation
import Testing
import WeidaCore
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct PipeTests {
    @Test func aPipeSaysWhoItIsAndWhereItGoes() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        let url = try await connected(server, client)
        let dialled = try client.pipes()
        let accepted = try server.pipes()
        try #require(dialled.count == 1 && accepted.count == 1)
        let (d, a) = (dialled[0], accepted[0])
        #expect(d.role == .dial && a.role == .listen && d.peer == .rep && a.peer == .req && d.url == url)
        #expect(d.remoteAddr?.isEmpty == false && a.remoteAddr?.isEmpty == false && d.id != 0 && a.id != 0)
        // A TCP pipe has no kernel credentials and no TLS.
        for pipe in [d, a] {
            #expect(pipe.uid == nil && pipe.gid == nil && pipe.pid == nil && pipe.tlsVerified == nil && pipe.tlsAltNames.isEmpty, "\(pipe)")
        }
    }

    @Test func anIPCPipeCarriesThePeerCredentialsTheKernelReported() async throws {
        try await withIPCDirectory { directory in
            let context = try Context()
            defer { context.close() }
            let server = try PullSocket(context)
            defer { server.close() }
            let client = try PushSocket(context)
            defer { client.close() }
            try await connected(server, client, "ipc://\(directory)/credentials.sock")
            let accepted = try #require(try server.pipes().first)
            #expect(accepted.uid == getuid() && accepted.gid == getgid(), "\(accepted)")
            // The process id is an observation, never what to authorize
            // on; where the kernel reports it, it is this process.
            #expect(accepted.pid == nil || accepted.pid == UInt32(getpid()))
        }
    }

    @Test func thePipesOfASocketAreASnapshotInIDOrder() async throws {
        let context = try Context()
        defer { context.close() }
        let hub = try BusSocket(context)
        defer { hub.close() }
        let url = try await hub.listen("tcp://127.0.0.1:0")
        let spokes = [try BusSocket(context), try BusSocket(context), try BusSocket(context)]
        defer { spokes.forEach { $0.close() } }
        for spoke in spokes {
            try await spoke.dial(url)
        }
        try await untilPipes(hub, 3)
        let pipes = try hub.pipes()
        #expect(pipes.count == 3 && pipes.map(\.id) == pipes.map(\.id).sorted())
        try hub.closeSocket()
        #expect(try hub.pipes().isEmpty)
    }

    @Test func anAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let client = try PushSocket(context)
        let events = try server.pipeEvents()
        let url = try await server.listen("tcp://127.0.0.1:0")
        let gate = Gate(events)
        try await client.dial(url)
        try await client.send(Data("admitted"))
        #expect(try await server.recv() == Data("admitted"))
        client.close()
        try await gate.until(.remPost)
        #expect(gate.told.value == [
            Seen(kind: .addPre, role: .listen, peer: .push), Seen(kind: .addPost, role: .listen, peer: .push),
            Seen(kind: .remPost, role: .listen, peer: .push),
        ])
        // Closing the gate ends its loop without an error.
        events.close()
        try await gate.task.value
    }

    @Test func aRejectedPipeNeverBecomesOneAndTheDialSaysWhy() async throws {
        let context = try Context()
        defer { context.close() }
        let gated = try PushSocket(context)
        defer { gated.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let events = try gated.pipeEvents()
        let gate = Gate(events) { event in
            if event.kind == .addPre {
                try event.reject("this peer is not on the list")
            }
            return true
        }
        let failure = await nngError { try await gated.dial(url) }
        #expect(failure?.kind == .peerAuth && failure?.message.contains("this peer is not on the list") == true)
        #expect(failure?.cause == nil)
        #expect(try gated.pipeCount == 0)
        events.close()
        try await gate.task.value
    }

    @Test func anAnswerMayComeFromAnotherTask() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let client = try PushSocket(context)
        defer { client.close() }
        let events = try server.pipeEvents()
        let url = try await server.listen("tcp://127.0.0.1:0")
        let question = Box<PipeEvent?>(nil)
        let gate = Gate(events) { event in
            if event.kind == .addPre {
                question.value = event
            }
            return true
        }
        defer { events.close() }
        let answering = Task {
            try await until { question.value != nil }
            try question.value?.accept()
        }
        try await client.dial(url)
        try await answering.value
        try await untilPipes(server, 1)
        withExtendedLifetime(gate) {}
    }

    @Test func aQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut() async throws {
        let context = try Context()
        defer { context.close() }
        let gated = try PushSocket(context)
        defer { gated.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let events = try gated.pipeEvents(bound: .milliseconds(100))
        #expect(await nngError { try await gated.dial(url) }?.kind == .peerAuth)
        #expect(try gated.pipeCount == 0 && events.dropped == 0)
    }

    @Test func anEventAnswersOnce() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let client = try PushSocket(context)
        defer { client.close() }
        let events = try server.pipeEvents()
        defer { events.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let dialling = Task { try await client.dial(url) }
        var iterator = events.makeAsyncIterator()
        let question = try #require(try await iterator.next())
        #expect(question.kind == .addPre && !question.isAnswered)
        try question.accept()
        #expect(question.isAnswered)
        #expect(nngError(sync: { try question.accept() })?.kind == .closed)
        #expect(nngError(sync: { try question.reject("too late") })?.kind == .closed)
        _ = try await dialling.value
        let statement = try #require(try await iterator.next())
        #expect(statement.kind == .addPost && statement.isAnswered)
        #expect(nngError(sync: { try statement.accept() })?.kind == .closed)
        #expect(statement.description == "PipeEvent(add_post, pipe: \(statement.pipe.id))")
    }

    @Test func aSocketHasOneGateUntilItIsClosed() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let events = try socket.pipeEvents()
        #expect(nngError(sync: { try socket.pipeEvents() })?.kind == .state)
        events.close()
        events.close()
        let again = try socket.pipeEvents()
        // A second close of the first gate does not remove the second.
        events.close()
        #expect(nngError(sync: { try socket.pipeEvents() })?.kind == .state)
        again.close()
    }

    @Test func aGateIsServedByOneLoop() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let events = try socket.pipeEvents()
        defer { events.close() }
        let gate = Gate(events)
        try await gate.waiting()
        let second = await #expect(throws: NNGError.self) {
            for try await _ in events {}
        }
        #expect(second?.kind == .invalidArgument)
        gate.task.cancel()
        await #expect(throws: CancellationError.self) { try await gate.task.value }
    }

    @Test func aLoopThatStopsUnansweredRejectsWithItsCause() async throws {
        let context = try Context()
        defer { context.close() }
        let gated = try PushSocket(context)
        defer { gated.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let events = try gated.pipeEvents()
        defer { events.close() }
        let gate = Gate(events) { _ in false }
        let failure = await nngError { try await gated.dial(url) }
        #expect(failure?.kind == .peerAuth && failure?.cause is PipeEventsStopped, "\(String(describing: failure))")
        #expect(failure?.message.contains("the loop serving the pipe events went away") == true)
        try await gate.task.value
        // The gate fails closed: a later pipe is refused too.
        let later = await nngError { try await gated.dial(url) }
        #expect(later?.kind == .peerAuth && later?.cause is PipeEventsStopped)
    }

    @Test func aLoopThatThrowsIsTheCause() async throws {
        struct Withdrawn: Error {}
        let context = try Context()
        defer { context.close() }
        let gated = try PushSocket(context)
        defer { gated.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let events = try gated.pipeEvents()
        defer { events.close() }
        let gate = Gate(events) { _ in throw Withdrawn() }
        let failure = await nngError { try await gated.dial(url) }
        #expect(failure?.kind == .peerAuth && failure?.cause is PipeEventsStopped)
        await #expect(throws: Withdrawn.self) { try await gate.task.value }
    }

    @Test func aLoopWhoseTaskIsCancelledIsTheCause() async throws {
        let context = try Context()
        defer { context.close() }
        let gated = try PushSocket(context)
        defer { gated.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let events = try gated.pipeEvents()
        defer { events.close() }
        let gate = Gate(events)
        try await gate.waiting()
        gate.task.cancel()
        await #expect(throws: CancellationError.self) { try await gate.task.value }
        let failure = await nngError { try await gated.dial(url) }
        #expect(failure?.kind == .peerAuth && failure?.cause is CancellationError)
    }

    @Test func closingTheGateEndsAWaitingLoopAndAdmitsLaterPipes() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try PullSocket(context)
        defer { server.close() }
        let client = try PushSocket(context)
        defer { client.close() }
        let events = try server.pipeEvents()
        let url = try await server.listen("tcp://127.0.0.1:0")
        let gate = Gate(events)
        try await gate.waiting()
        events.close()
        try await gate.task.value
        try await client.dial(url)
        try await untilPipes(server, 1)
        #expect(gate.told.value.isEmpty)
    }

    @Test func aClosedSocketClosesItsGateFirst() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        let events = try socket.pipeEvents()
        let gate = Gate(events)
        try await gate.waiting()
        socket.close()
        try await gate.task.value
        #expect(events.description == "PipeEvents(closed)")
    }

    @Test func aReleasedSocketClosesItsGateToo() async throws {
        let context = try Context()
        defer { context.close() }
        var socket: PullSocket? = try PullSocket(context)
        let events = try #require(try socket?.pipeEvents())
        let gate = Gate(events)
        try await gate.waiting()
        socket = nil
        try await gate.task.value
        #expect(events.description == "PipeEvents(closed)" && socket == nil)
    }
}
