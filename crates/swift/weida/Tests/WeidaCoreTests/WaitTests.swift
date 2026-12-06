// The integration tier of WeidaCore, run with WEIDA_INTEGRATION=1: waits,
// takes, results given back, accesses and request queues over a pipe that
// stands in for a library's readiness descriptor (R11).

import Foundation
import Testing
import WeidaCore

@Suite(.enabled(if: ProcessInfo.processInfo.environment["WEIDA_INTEGRATION"] == "1"))
struct WaitTests {
    @Test func aTakeSuspendsUntilTheDescriptorTurnsReadable() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let take = Task { try await handle.take(fd: source.fd) { _ in source.next() } }
        try await until { handle.waiting == 1 }
        source.push(5)
        #expect(try await take.value == 5)
        let op = Task { try await TestLib.wait(owner: nil, fd: source.fd) { source.next() } }
        source.push(6)
        #expect(try await op.value == 6)
    }

    @Test func twoTakesOnOneHandleBothGetAnItem() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let takes = (0..<2).map { _ in Task { try await handle.take(fd: source.fd) { _ in source.next() } } }
        try await until { handle.waiting == 2 }
        source.push(1)
        source.push(2)
        var got: [Int] = []
        for take in takes {
            got.append(try await take.value)
        }
        #expect(got.sorted() == [1, 2])
    }

    @Test func aResultGivenBackEndsASuspendedTake() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let take = Task { try await handle.take(fd: source.fd) { _ in source.next() } }
        try await until { handle.waiting == 1 }
        handle.giveBack(9)
        #expect(try await take.value == 9)
    }

    @Test func aCancelledWaitReturnsWhatItsLastAttemptFinds() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let take = Task { try await handle.take(fd: source.fd) { _ in source.next() } }
        try await until { handle.waiting == 1 }
        // An item the descriptor does not announce: only the last attempt
        // after the cancellation can find it.
        source.push(7, announce: false)
        take.cancel()
        #expect(try await take.value == 7)
    }

    @Test func aCancelledWaitThatFindsNothingThrowsCancellation() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let take = Task { try await handle.take(fd: source.fd) { _ in source.next() } }
        try await until { handle.waiting == 1 }
        take.cancel()
        await #expect(throws: CancellationError.self) { try await take.value }
        #expect(handle.waiting == 0)
    }

    @Test func closingTheHandleEndsAWaitWithClosed() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        let take = Task { try await handle.take(fd: source.fd) { _ in source.next() } }
        try await until { handle.waiting == 1 }
        handle.close()
        await #expect(throws: TestLib.closed) { try await take.value }
    }

    @Test func anAccessWaitsForTheEndOfTheOpsTheTargetStarted() async throws {
        let handle = Handle<TestLib>(fake) { _ in }
        let held = Flag(true)
        let mark = handle.opStarted()
        let attempts = Counter()
        let (triedStream, tried) = AsyncStream<Void>.makeStream()
        let access = Task {
            try await handle.access { _ -> Int? in
                attempts.add()
                tried.yield()
                return held.value ? nil : 1
            }
        }
        var first = triedStream.makeAsyncIterator()
        await first.next()
        held.value = false
        mark.end()
        mark.end()
        #expect(try await access.value == 1)
        // No attempt while the op held the handle: the access waited for it.
        #expect(attempts.value == 2)
    }

    @Test func anAccessRetriesWhileAnOpItCannotSeeHoldsTheHandle() async throws {
        let handle = Handle<TestLib>(fake) { _ in }
        let held = Flag(true)
        let attempts = Counter()
        let access = Task {
            try await handle.access { _ -> Int? in
                attempts.add()
                return held.value ? nil : 2
            }
        }
        try await until { attempts.value >= 3 }
        held.value = false
        #expect(try await access.value == 2)
    }

    @Test func anAccessEndsWithItsTaskOrItsHandle() async throws {
        let handle = Handle<TestLib>(fake) { _ in }
        let mark = handle.opStarted()
        let attempts = Counter()
        let cancelled = Task { try await handle.access { _ -> Int? in attempts.add(); return nil } }
        try await until { attempts.value == 1 }
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        let closed = Task { try await handle.access { _ -> Int? in attempts.add(); return nil } }
        try await until { attempts.value == 2 }
        handle.close()
        await #expect(throws: TestLib.closed) { try await closed.value }
        mark.end()
    }

    @Test func aServedQueueHandsOnEveryRequestAndEndsWithItsAskers() async throws {
        let source = try Source()
        let q = queue(source)
        source.push(1)
        source.push(2)
        source.end()
        var ids: [Int] = []
        for try await request in q.queue.requests() {
            ids.append(request.id)
        }
        #expect(ids == [1, 2])
        #expect(q.queue.cause == nil)
        #expect(q.refused.ids.isEmpty)
        #expect(!q.queue.handle.isClosed)
    }

    @Test func leavingTheLoopClosesTheQueueAndRefusesTheLastRequest() async throws {
        let source = try Source()
        let q = queue(source)
        source.push(1)
        source.push(2)
        for try await request in q.queue.requests() {
            #expect(request.id == 1)
            break
        }
        #expect(q.queue.handle.isClosed)
        #expect(q.refused.ids == [1])
        #expect(q.queue.cause as? ServingStopped == ServingStopped())
    }

    @Test func cancellingTheServingTaskClosesTheQueueWithThatCause() async throws {
        let source = try Source()
        let q = queue(source)
        let serving = Task {
            for try await _ in q.queue.requests() {}
        }
        try await until { q.queue.handle.waiting == 1 }
        serving.cancel()
        _ = await serving.result
        #expect(q.queue.handle.isClosed)
        #expect(q.queue.cause is CancellationError)
    }

    @Test func theFirstCauseRecordedIsTheCause() async throws {
        struct SignerFailed: Error {}
        let source = try Source()
        let q = queue(source)
        source.push(1)
        for try await _ in q.queue.requests() {
            q.queue.fail(SignerFailed())
            break
        }
        #expect(q.queue.cause is SignerFailed)
        #expect(q.refused.ids == [1])
    }

    @Test func closingTheQueueEndsTheLoopWithoutACause() async throws {
        let source = try Source()
        let q = queue(source)
        let serving = Task {
            for try await _ in q.queue.requests() {}
        }
        try await until { q.queue.handle.waiting == 1 }
        q.queue.handle.close()
        try await serving.value
        #expect(q.queue.cause == nil)
    }

    @Test func aQueueIsServedOnceByTheLoopThatAsksFirst() async throws {
        let source = try Source()
        let q = queue(source)
        let unasked = q.queue.requests()
        let first = Task {
            for try await _ in q.queue.requests() {}
        }
        try await until { q.queue.handle.waiting == 1 }
        await #expect(throws: TestError(code: ABI.inval, message: "the request queue is served already")) {
            for try await _ in q.queue.requests() {}
        }
        _ = unasked
        #expect(!q.queue.handle.isClosed)
        first.cancel()
        _ = await first.result
        #expect(q.queue.cause is CancellationError)
    }

    @Test func aStreamTakesOnlyWhatItsLoopAsksFor() async throws {
        let source = try Source()
        let handle = Handle<TestLib>(fake) { _ in }
        source.push(1)
        source.push(2)
        source.push(0)
        let items = stream { try await handle.take(fd: source.fd) { _ in source.next() } }
        for try await item in items {
            #expect(item == 1)
            break
        }
        #expect(source.next() == 2)
        var rest: [Int] = []
        for try await item in stream({ () async throws -> Int? in
            let item = try await handle.take(fd: source.fd) { _ in source.next() }
            return item == 0 ? nil : item
        }) {
            rest.append(item)
        }
        #expect(rest.isEmpty)
    }
}

/// A queue of items with a readiness descriptor as a library has one (R11):
/// a pipe that holds one byte per announced item still waiting, and one
/// more once the asking side ended.
final class Source: @unchecked Sendable {
    private let lock = NSLock()
    private var items: [Int] = []
    private var unread = 0
    private var ended = false
    private let read: Int32
    private let write: Int32

    init() throws {
        var ends: [Int32] = [0, 0]
        try #require(pipe(&ends) == 0)
        read = ends[0]
        write = ends[1]
    }

    deinit {
        close(read)
        close(write)
    }

    /// The readiness function: the pipe's read end.
    var fd: Readiness {
        { [read] _, out in
            out!.pointee = Int64(read)
            return 0
        }
    }

    /// Adds `item`, announced on the descriptor unless `announce` is false.
    func push(_ item: Int, announce: Bool = true) {
        lock.withLock {
            items.append(item)
            if announce {
                unread += 1
                var byte: UInt8 = 1
                _ = Foundation.write(write, &byte, 1)
            }
        }
    }

    /// Ends the asking side: once the items are taken, `pop` answers 0 with
    /// none.
    func end() {
        lock.withLock {
            ended = true
            var byte: UInt8 = 1
            _ = Foundation.write(write, &byte, 1)
        }
    }

    /// One try, as a library's take answers it: -EAGAIN with nothing
    /// waiting, 0 and the next item, or 0 and nil once the asking side
    /// ended.
    func pop(_ out: inout Int?) -> Int32 {
        lock.withLock {
            guard !items.isEmpty else {
                out = nil
                return ended ? 0 : -ABI.again
            }
            out = items.removeFirst()
            if unread > 0 {
                unread -= 1
                var byte: UInt8 = 0
                _ = Foundation.read(read, &byte, 1)
            }
            return 0
        }
    }

    /// One try for a take: the next item, nil for "not yet".
    func next() -> Int? {
        var item: Int?
        _ = pop(&item)
        return item
    }
}

/// A request of the fake queue, numbered.
final class FakeRequest: Sendable {
    let id: Int

    init(id: Int) {
        self.id = id
    }
}

/// The numbers of the requests a queue refused.
final class Refusals: @unchecked Sendable {
    private let lock = NSLock()
    private var refused: [Int] = []

    func add(_ id: Int) {
        lock.withLock { refused.append(id) }
    }

    var ids: [Int] {
        lock.withLock { refused }
    }
}

/// A flag shared between a test and the closures it hands out.
final class Flag: @unchecked Sendable {
    private let lock = NSLock()
    private var state: Bool

    init(_ state: Bool) {
        self.state = state
    }

    var value: Bool {
        get { lock.withLock { state } }
        set { lock.withLock { state = newValue } }
    }
}

/// A request queue over `source`, whose items are the requests' numbers.
func queue(_ source: Source) -> (queue: RequestQueue<TestLib, FakeRequest>, refused: Refusals) {
    let refused = Refusals()
    let queue = RequestQueue<TestLib, FakeRequest>(
        handle: Handle(fake) { _ in },
        fd: source.fd,
        receive: { _, out in
            var item: Int?
            let status = source.pop(&item)
            out.pointee = item.map { OpaquePointer(bitPattern: $0)! }
            return status
        },
        make: { pointer, _ in FakeRequest(id: Int(bitPattern: pointer)) },
        refuse: { refused.add($0.id) }
    )
    return (queue, refused)
}
