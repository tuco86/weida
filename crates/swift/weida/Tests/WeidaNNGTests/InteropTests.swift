// The integration tier: this target against the NNG C library, in both roles
// (the Python package's tests/integration/test_interop.py). The peer is
// pynng, which bundles and builds the NNG C library itself, run as a
// subprocess through `uv run --offline --no-project --with pynng python`
// with the scenarios the JavaScript, JVM, BEAM and Go packages run (the
// JavaScript package's test/integration/pynng-peer.py, written to a
// temporary file here as the JVM package does): the reference implementation
// on the wire, its version asserted rather than assumed.
//
// --offline keeps the suite off the network: pynng comes from uv's cache,
// which `uv run --no-project --with pynng python -c "import pynng"` fills.
// Where uv or a cached pynng is absent (the CI, plan README §5 answer 4),
// the suite skips naming that command.

#if os(macOS)
import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct InteropTests {
    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func theCLibraryIsTheOneThisTestClaims() throws {
        let versions = try #require(Pynng.versions).split(separator: " ")
        #expect(versions.count == 2 && versions[1].hasPrefix("1."), "pynng and an NNG 1.x C library, not \(versions)")
    }

    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func aRequestFromTheCLibraryIsAnsweredByThisPackage() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let url = try await server.listen("tcp://127.0.0.1:0")
        let peer = try Pynng("req-dial", url)
        defer { peer.kill() }
        #expect(try await peer.whileAlive { try await server.recv() } == Data("from C"))
        try await peer.whileAlive { try await server.send(Data("from Swift")) }
        #expect(try await peer.line() == "from Swift")
        try await peer.finish()
    }

    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func aRequestFromThisPackageIsAnsweredByTheCLibrary() async throws {
        let context = try Context()
        defer { context.close() }
        let url = try freeURL()
        let peer = try Pynng("rep-listen", url)
        defer { peer.kill() }
        #expect(try await peer.line() == "ready")
        let client = try ReqSocket(context)
        defer { client.close() }
        try await peer.whileAlive {
            try await client.dial(url)
            try await client.send(Data("ping"))
        }
        #expect(try await peer.whileAlive { try await client.recv() } == Data("re:ping"))
        try await peer.finish()
    }

    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func aPublicationFromTheCLibraryIsFilteredByThisSubscriber() async throws {
        let context = try Context()
        defer { context.close() }
        let url = try freeURL()
        let peer = try Pynng("pub-listen", url)
        defer { peer.kill() }
        #expect(try await peer.line() == "ready")
        let subscriber = try SubSocket(context, options: SocketOptions(subscribe: [Data("weather.")]))
        defer { subscriber.close() }
        _ = try await peer.whileAlive { try await subscriber.dial(url) }
        #expect(try await peer.whileAlive { try await subscriber.recv() } == Data("weather.rain"))
        // The C library's sports.result was dropped here.
        #expect(try subscriber.discarded == 1)
        try await peer.finish()
    }

    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func workPushedByThisPackageIsPulledByTheCLibrary() async throws {
        let context = try Context()
        defer { context.close() }
        let url = try freeURL()
        let peer = try Pynng("pull-listen", url)
        defer { peer.kill() }
        #expect(try await peer.line() == "ready")
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await peer.whileAlive {
            try await pusher.dial(url)
            try await pusher.send(Data("task"))
        }
        #expect(try await peer.line() == "task")
        try await peer.finish()
    }

    @Test(.enabled(if: Pynng.versions != nil, Pynng.fillTheCache))
    func aSurveyFromTheCLibraryIsAnsweredByThisRespondent() async throws {
        let context = try Context()
        defer { context.close() }
        let url = try freeURL()
        let peer = try Pynng("surveyor-listen", url)
        defer { peer.kill() }
        #expect(try await peer.line() == "ready")
        let respondent = try RespondentSocket(context)
        defer { respondent.close() }
        _ = try await peer.whileAlive { try await respondent.dial(url) }
        #expect(try await peer.whileAlive { try await respondent.recv() } == Data("who is there"))
        try await peer.whileAlive { try await respondent.send(Data("here")) }
        #expect(try await peer.line() == "here")
        try await peer.finish()
    }
}

/// A loopback address nobody listens on, released before it is dialled:
/// pynng's listeners take a concrete port.
func freeURL() throws -> String {
    let fd = socket(AF_INET, SOCK_STREAM, 0)
    guard fd >= 0 else {
        throw PeerFailure(description: "socket: errno \(errno)")
    }
    defer { close(fd) }
    var address = sockaddr_in()
    address.sin_family = sa_family_t(AF_INET)
    address.sin_addr.s_addr = inet_addr("127.0.0.1")
    var length = socklen_t(MemoryLayout<sockaddr_in>.size)
    let bound = withUnsafeMutablePointer(to: &address) {
        $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { pointer in
            bind(fd, pointer, length) == 0 && getsockname(fd, pointer, &length) == 0
        }
    }
    guard bound else {
        throw PeerFailure(description: "bind: errno \(errno)")
    }
    return "tcp://127.0.0.1:\(UInt16(bigEndian: address.sin_port))"
}

/// The NNG C library's side of one scenario: the peer script under pynng in
/// a subprocess, which prints `ready` once its socket listens, then what it
/// received, one line each; where this side has to finish reading first, it
/// waits for its standard input to end before it closes its socket.
final class Pynng: @unchecked Sendable {
    /// The JavaScript package's test/integration/pynng-peer.py.
    static let script = #"""
        import sys
        import time

        import pynng


        def wait_for_pipe(sock):
            while not sock.pipes:
                time.sleep(0.005)


        def say(line):
            print(line, flush=True)


        def main():
            scenario = sys.argv[1]
            url = sys.argv[2] if len(sys.argv) > 2 else None
            if scenario == "version":
                say(f"{pynng.__version__} {pynng.ffi.string(pynng.lib.nng_version()).decode()}")
            elif scenario == "req-dial":
                with pynng.Req0(dial=url) as peer:
                    peer.send(b"from C")
                    say(peer.recv().decode())
            elif scenario == "rep-listen":
                with pynng.Rep0(listen=url) as peer:
                    say("ready")
                    peer.send(b"re:" + peer.recv())
                    sys.stdin.read()
            elif scenario == "pub-listen":
                with pynng.Pub0(listen=url) as peer:
                    say("ready")
                    wait_for_pipe(peer)
                    peer.send(b"sports.result")
                    peer.send(b"weather.rain")
                    sys.stdin.read()
            elif scenario == "pull-listen":
                with pynng.Pull0(listen=url) as peer:
                    say("ready")
                    say(peer.recv().decode())
            elif scenario == "surveyor-listen":
                # The survey window is wide: the answer ends the wait early.
                with pynng.Surveyor0(listen=url, survey_time=30000) as peer:
                    say("ready")
                    wait_for_pipe(peer)
                    peer.send(b"who is there")
                    say(peer.recv().decode())
            else:
                raise SystemExit(f"no scenario {scenario}")


        main()
        """#

    /// The script as a file of this test process.
    static let file: URL? = {
        let file = FileManager.default.temporaryDirectory.appendingPathComponent("weida-nng-pynng-peer-\(getpid()).py")
        return (try? Data(script.utf8).write(to: file)) == nil ? nil : file
    }()

    /// pynng's version and its NNG C library's, nil where the peer cannot
    /// run.
    static let versions: String? = {
        guard let peer = try? Pynng("version", nil) else {
            return nil
        }
        peer.process.waitUntilExit()
        guard peer.process.terminationStatus == 0 else {
            return nil
        }
        let out = peer.output.fileHandleForReading.readDataToEndOfFile()
        return String(decoding: out, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
    }()

    static let fillTheCache: Comment = """
        pynng is absent from uv's cache (or uv is): fill it with \
        uv run --no-project --with pynng python -c "import pynng"
        """

    let process = Process()
    private let input = Pipe()
    let output = Pipe()
    private let errors = Pipe()
    private var lines: AsyncLineSequence<FileHandle.AsyncBytes>.AsyncIterator

    init(_ scenario: String, _ url: String?) throws {
        guard let file = Pynng.file else {
            throw PeerFailure(description: "the peer script could not be written")
        }
        process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        process.arguments = ["uv", "run", "--offline", "--no-project", "--with", "pynng", "python", file.path, scenario] + (url.map { [$0] } ?? [])
        process.standardInput = input
        process.standardOutput = output
        process.standardError = errors
        lines = output.fileHandleForReading.bytes.lines.makeAsyncIterator()
        try process.run()
    }

    /// Runs `body` while the peer lives: a peer that exits with a failure
    /// ends it with the peer's standard error, rather than leaving a wait of
    /// this side hanging.
    func whileAlive<T: Sendable>(_ body: @escaping @Sendable () async throws -> T) async throws -> T {
        try await withThrowingTaskGroup(of: T?.self) { group in
            group.addTask { try await body() }
            group.addTask {
                try await until { !self.process.isRunning }
                if self.process.terminationStatus != 0 {
                    throw self.failure()
                }
                // Exited cleanly: the body's result decides.
                try await until { false }
                return nil
            }
            defer { group.cancelAll() }
            while let result = try await group.next() {
                if let result {
                    return result
                }
            }
            throw PeerFailure(description: "the peer's watch ended without a result")
        }
    }

    /// The next line the peer printed.
    func line() async throws -> String {
        let line = try await whileAlive { try await self.lines.next() }
        guard let line else {
            throw failure()
        }
        return line
    }

    /// Ends the peer's input (it closes its socket) and waits for it to exit
    /// cleanly.
    func finish() async throws {
        try input.fileHandleForWriting.close()
        try await until { !process.isRunning }
        if process.terminationStatus != 0 {
            throw failure()
        }
    }

    func kill() {
        if process.isRunning {
            process.terminate()
        }
    }

    private func failure() -> PeerFailure {
        let stderr = process.isRunning ? Data() : errors.fileHandleForReading.readDataToEndOfFile()
        return PeerFailure(
            description: "the pynng peer failed (\(process.isRunning ? "running" : "exit \(process.terminationStatus)")): \(String(decoding: stderr, as: UTF8.self))")
    }
}
#endif
