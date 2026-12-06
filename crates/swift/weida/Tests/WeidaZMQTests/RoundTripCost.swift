// What a REQ/REP round trip costs from Swift: the shape of
// crates/zmq/weida-zmq/examples/roundtrip_cost.rs, the Python package's
// roundtrip_cost.py and the other packages' (one request out, one reply back,
// over inproc:// and loopback tcp://, at an empty payload and at 1 KiB, both
// sockets driven from one task, a context of two worker threads): the median
// of 2000 round trips after 200 to warm up, printed, asserting nothing. A
// measurement, not a test: it runs only when asked for, optimized (the test
// target's other files import the module @testable, hence -enable-testing):
//
//     WEIDA_INTEGRATION=1 WEIDA_ZMQ_COST=1 crates/swift/weida/develop.sh \
//         -c release -Xswiftc -enable-testing --filter RoundTripCost
//
// and docs/libraries/zmq-swift.md §8.1 records the figures.

import Foundation
import Testing
import WeidaTestSupport
import WeidaZMQ

/// One measurement at a time: swift-testing runs the cases of a test at
/// once otherwise, and they would measure each other.
@Suite(.serialized, .enabled(if: integration && ProcessInfo.processInfo.environment["WEIDA_ZMQ_COST"] == "1"))
struct RoundTripCost {
    @Test(arguments: ["inproc", "tcp"], [0, 1024])
    func roundTrip(transport: String, size: Int) async throws {
        let context = try Context(workerThreads: 2)
        let server = try RepSocket(context)
        let client = try ReqSocket(context)
        defer { server.close(); client.close() }
        let bound = try await server.bind(transport == "tcp" ? "tcp://127.0.0.1:0" : "inproc://cost")
        try await client.connect(bound)
        let payload = Multipart(Data(count: size))
        func roundTrip() async throws {
            try await client.send(payload)
            let request = try await server.recv()
            _ = try await server.send(request)
            _ = try await client.recv()
        }
        for _ in 0..<200 {
            try await roundTrip()
        }
        let clock = ContinuousClock()
        var samples: [Duration] = []
        samples.reserveCapacity(2000)
        for _ in 0..<2000 {
            samples.append(try await clock.measure { try await roundTrip() })
        }
        samples.sort()
        let median = samples[samples.count / 2]
        print("round trip \(transport) \(size) B: median \(median.formatted(.units(allowed: [.microseconds], fractionalPart: .show(length: 1))))")
    }
}
