import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

/// The NNGError `body` throws; records an issue when it throws none or
/// another error.
func nngError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> NNGError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as NNGError {
        return error
    } catch {
        Issue.record("\(error) is not an NNGError", sourceLocation: sourceLocation)
    }
    return nil
}

/// The NNGError `body` throws, synchronously.
func nngError<T>(
    sync body: () throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) -> NNGError? {
    do {
        let value = try body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as NNGError {
        return error
    } catch {
        Issue.record("\(error) is not an NNGError", sourceLocation: sourceLocation)
    }
    return nil
}

extension Data {
    init(_ string: String) {
        self.init(string.utf8)
    }
}

/// A name no other test of this process uses, for an `inproc://` or an
/// `ipc://` endpoint.
func unique(_ prefix: String) -> String {
    "\(prefix)-\(UUID().uuidString.prefix(8))"
}

/// Waits until `socket` holds `n` pipes: a publication or a survey sent
/// before the pipe exists reaches nobody.
func untilPipes(_ socket: Socket, _ n: Int) async throws {
    try await until { ((try? socket.pipeCount) ?? 0) >= n }
}

/// Has `first` listen on `url` and `second` dial it, waits for the pipe on
/// each, and returns the URL bound.
@discardableResult
func connected(_ first: Socket, _ second: Socket, _ url: String = "tcp://127.0.0.1:0") async throws -> String {
    let bound = try await first.listen(url)
    try await second.dial(bound)
    try await untilPipes(first, 1)
    try await untilPipes(second, 1)
    return bound
}

/// A directory for `ipc://` sockets, short enough for NNG's 128 bytes of
/// URL and the kernel's path limit (the user's temporary directory on macOS
/// is not), removed by `body`'s end.
func withIPCDirectory<T>(_ body: (String) async throws -> T) async throws -> T {
    var template = Array("/tmp/weida-nng-XXXXXX".utf8CString)
    guard let made = mkdtemp(&template) else {
        throw PeerFailure(description: "mkdtemp: errno \(errno)")
    }
    let directory = String(cString: made)
    defer { try? FileManager.default.removeItem(atPath: directory) }
    return try await body(directory)
}

/// What a loop over a gate was told of one event.
struct Seen: Equatable, CustomStringConvertible {
    let kind: PipeEventKind
    let role: Role
    let peer: SPProtocol?

    var description: String {
        "(\(kind), \(role), \(peer.map(\.name) ?? "none"))"
    }
}

/// A loop serving a gate in a task of its own, answering each event with
/// `answer` (which returns false to leave the loop); it records what it was
/// told, and its task's value is the loop's end.
final class Gate: Sendable {
    let events: PipeEvents
    let told: Box<[Seen]>
    let task: Task<Void, any Error>

    init(_ events: PipeEvents, answer: @escaping @Sendable (PipeEvent) throws -> Bool = accept) {
        self.events = events
        let told = Box<[Seen]>([])
        self.told = told
        task = Task {
            for try await event in events {
                told.value.append(Seen(kind: event.kind, role: event.pipe.role, peer: event.pipe.peer))
                if try !answer(event) {
                    break
                }
            }
        }
    }

    /// Waits until the loop waits for the gate's next event.
    func waiting() async throws {
        try await WeidaTestSupport.until { events.queue.handle.waiting == 1 }
    }

    /// Waits until the loop was told of an event of `kind`.
    func until(_ kind: PipeEventKind) async throws {
        try await WeidaTestSupport.until { told.value.contains { $0.kind == kind } }
    }
}

/// Lets every pipe in.
@Sendable func accept(_ event: PipeEvent) throws -> Bool {
    if event.kind == .addPre {
        try event.accept()
    }
    return true
}
