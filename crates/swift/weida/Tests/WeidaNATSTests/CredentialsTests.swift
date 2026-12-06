// The integration tier: credentials on the CONNECT line, and the signers
// that answer the server's nonce (the Python package's
// tests/integration/test_credentials.py). The challenging server's INFO
// carries a nonce, and the CONNECT it records is what the client wrote. A
// signer is the nonce queue the caller serves: it hands the nonce over
// unchanged, and the answer is what the library puts on the line. Every
// connect here that returns is the proof that the queue is served while it
// waits.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

private let nonce = "bm9uY2UtMTIz"

/// A server whose INFO asks for authentication and carries a nonce.
private func challenging() async throws -> Server {
    var info = fullInfo()
    info["auth_required"] = true
    info["nonce"] = nonce
    return try await Server.start(info: info)
}

/// The loop over a signer's requests in a task of its own, handing each to
/// `handle`, which answers it and says whether the loop goes on.
private struct Served {
    let nonces: Box<[Data]>
    let task: Task<Void, any Error>

    init(_ signer: Signer, _ handle: @escaping @Sendable (NonceRequest) throws -> Bool) {
        let nonces = Box<[Data]>([])
        self.nonces = nonces
        task = Task {
            for try await request in signer.requests() {
                nonces.value.append(request.nonce)
                if try !handle(request) {
                    break
                }
            }
        }
    }
}

/// Answers each request with `signature` and `publicKey`.
private func answer(_ signature: String, _ publicKey: String? = nil) -> @Sendable (NonceRequest) throws -> Bool {
    { request in
        try request.answer(signature: signature, publicKey: publicKey)
        return true
    }
}

/// Connects with `options`, shuts the connection down and closes it.
private func connectAndLeave(_ server: Server, _ options: ConnectOptions) async throws {
    let connection = try await connected(server, options)
    defer { connection.close() }
    try await connection.flush()
    try await connection.shutdown()
}

@Suite(.enabled(if: integration))
struct CredentialsTests {
    @Test func aToken() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        try await connectAndLeave(server, ConnectOptions(token: "s3cret"))
        #expect(server.connectLine["auth_token"] as? String == "s3cret")
    }

    @Test func aUserAndAPassword() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        try await connectAndLeave(server, ConnectOptions(user: "alice", password: "hunter2"))
        let line = server.connectLine
        #expect(line["user"] as? String == "alice" && line["pass"] as? String == "hunter2")
    }

    @Test func aJWTWithoutASignerSignsNothing() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        try await connectAndLeave(server, ConnectOptions(jwt: "eyJ.payload.sig"))
        let line = server.connectLine
        #expect(line["jwt"] as? String == "eyJ.payload.sig" && line["sig"] == nil)
    }

    @Test func anNKeySignerGetsTheNonceUnchangedAndAnswersAPair() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer, answer("SIGNATURE", "UPUBLICKEY"))
        try await connectAndLeave(server, ConnectOptions(nkeySigner: signer))
        #expect(served.nonces.value == [Data(nonce)])
        let line = server.connectLine
        #expect(line["sig"] as? String == "SIGNATURE" && line["nkey"] as? String == "UPUBLICKEY")
        // The connect closed its signer, which ended the loop.
        try await served.task.value
        #expect(await natsError { try signer.setBound(.seconds(1)) }?.kind == .closed)
    }

    @Test func aJWTSignerAnswersABareSignature() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer, answer("SIGNATURE"))
        try await connectAndLeave(server, ConnectOptions(jwt: "eyJ.payload.sig", signer: signer))
        let line = server.connectLine
        #expect(line["jwt"] as? String == "eyJ.payload.sig" && line["sig"] as? String == "SIGNATURE" && line["nkey"] == nil)
        try await served.task.value
    }

    @Test func aSignerMayAnswerFromAnotherTask() async throws {
        // Python's coroutine signer: the answer is computed elsewhere.
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let answering = Box<Task<Void, any Error>?>(nil)
        let served = Served(signer) { request in
            answering.value = Task { try request.answer(signature: "ELSEWHERE") }
            return true
        }
        try await connectAndLeave(server, ConnectOptions(jwt: "eyJ", signer: signer))
        #expect(server.connectLine["sig"] as? String == "ELSEWHERE")
        try await served.task.value
        try await answering.value?.value
    }

    @Test func aRefusalForACauseFailsTheConnectWithThatCause() async throws {
        // Python's signer that raised: the connect's failure is chained to it.
        struct Locked: Error {}
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer) { request in
            try request.refuse(cause: Locked())
            return true
        }
        let failure = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(failure?.kind == .signature && failure?.cause is Locked)
        try await served.task.value
    }

    @Test func aRefusalWithoutACauseFailsTheConnect() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer) { request in
            try request.refuse()
            return true
        }
        let failure = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(failure?.kind == .signature && failure?.cause == nil)
        try await served.task.value
    }

    @Test func anAnswerThatCannotBeGivenFailsTheConnect() async throws {
        // Python's answer of another shape: a signature with a NUL cannot
        // cross, so the request is refused with that as the cause.
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let answered = Box<NATSError?>(nil)
        let served = Served(signer) { request in
            do {
                try request.answer(signature: "SIG\0", publicKey: "UKEY")
            } catch let failure as NATSError {
                answered.value = failure
            }
            return true
        }
        let failure = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(failure?.kind == .signature && (failure?.cause as? NATSError)?.kind == .invalidArgument)
        try await served.task.value
        #expect(answered.value?.kind == .invalidArgument && answered.value?.message.contains("signature") == true)
    }

    @Test func anNKeyAnswerWithoutAPublicKeyFailsTheConnect() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer, answer("SIGNATURE"))
        #expect(await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }?.kind == .signature)
        try await served.task.value
    }

    @Test func aLoopThatStopsUnansweredIsARefusal() async throws {
        // Python's signer that returns nothing.
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer) { _ in false }
        let failure = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(failure?.kind == .signature && failure?.cause is SignerStopped)
        try await served.task.value
    }

    @Test func aLoopThatThrowsIsARefusal() async throws {
        struct Broken: Error {}
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer) { _ in throw Broken() }
        let failure = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(failure?.kind == .signature && failure?.cause is SignerStopped)
        await #expect(throws: Broken.self) { try await served.task.value }
    }

    @Test func aLoopWhoseTaskIsCancelledIsTheCause() async throws {
        // The loop holds the nonce unanswered and waits for the next request
        // when its task is cancelled: the nonce is refused, and the
        // cancellation is the cause.
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer) { _ in true }
        let connecting = Task { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        try await until { served.nonces.value.count == 1 && signer.queue.handle.waiting == 1 }
        served.task.cancel()
        let failure = await natsError { try await connecting.value }
        #expect(failure?.kind == .signature && failure?.cause is CancellationError)
        await #expect(throws: CancellationError.self) { try await served.task.value }
    }

    @Test func aRequestNoLoopAnswersIsRefusedAtItsBound() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer(bound: .milliseconds(50))
        #expect(await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }?.kind == .signature)
    }

    @Test func aSignerServesOneConnect() async throws {
        let server = try await challenging()
        defer { server.stop() }
        let signer = try Signer()
        let served = Served(signer, answer("SIGNATURE", "UKEY"))
        try await connectAndLeave(server, ConnectOptions(nkeySigner: signer))
        try await served.task.value
        let again = await natsError { try await connected(server, ConnectOptions(nkeySigner: signer)) }
        #expect(again?.kind == .invalidArgument, "a second connect with the signer")
    }
}
