// The integration tier, as it reads a file: the kinds, events and socket
// types held to the header, the check the Python package makes at import (a
// code the library adds that has no kind here fails it, rather than arriving
// as the base). A constant the library removes fails the build already: the
// tables are written with the header's constants.

import Foundation
import Testing
import WeidaCore
import WeidaTestSupport

@testable import WeidaZMQ

@Suite(.enabled(if: integration))
struct HeaderTests {
    /// The header the XCFramework carries: build-xcframework.sh copies
    /// crates/weida-full-c/include/, which its header.sh holds to the C
    /// crate's.
    static func header() throws -> String {
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        return try String(
            contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_zmq.h"), encoding: .utf8)
    }

    /// Every `#define WEIDA_ZMQ_<prefix>_<NAME> <n>`, as (NAME, n).
    static func constants(_ prefix: String) throws -> [(name: String, value: Int)] {
        let pattern = try Regex("(?m)^#define WEIDA_ZMQ_\(prefix)(\\w+) (\\d+)$")
        return try header().matches(of: pattern).compactMap { match in
            guard let name = match.output[1].substring, let digits = match.output[2].substring,
                let value = Int(digits)
            else {
                return nil
            }
            return (String(name), value)
        }
    }

    @Test func everyCodeOfTheHeaderIsTheKindOfItsName() throws {
        let renamed = ["EINVALID_VALUE": "EINVAL", "EINTERRUPTED": "EINTR"]
        let abi: [String: ZMQError.Kind] = [
            "EAGAIN": .EAGAIN, "EINTR": .interrupted, "EINVAL": .invalidArgument, "ECLOSED": .closed, "EPANIC": .panic,
        ]
        let codes = try HeaderTests.constants("E").filter { !$0.name.hasPrefix("VENT") }
        #expect(codes.count == 23)
        for (name, value) in codes {
            let code = ZMQError.Code(rawValue: Int32(value))
            let constant = "E" + name
            let kind = ZMQError.kinds[code]
            if value >= Int(ABI.again) {
                #expect(kind == abi[constant], "WEIDA_ZMQ_\(constant)")
            } else {
                #expect(kind?.rawValue == renamed[constant] ?? constant, "WEIDA_ZMQ_\(constant)")
            }
            #expect(ZMQError.Code.allCases.contains(code), "WEIDA_ZMQ_\(constant)")
        }
    }

    @Test func everyEventAndSocketTypeOfTheHeaderHasItsName() throws {
        let events = try HeaderTests.constants("EVENT_")
        #expect(events.count == MonitorEvents.names.count)
        for (name, value) in events {
            #expect(MonitorEvents.names[UInt16(value)] == name, "WEIDA_ZMQ_EVENT_\(name)")
        }
        let types = try HeaderTests.constants("SOCKET_TYPE_")
        #expect(types.count == SocketType.allCases.count)
        for (name, value) in types {
            #expect(SocketType(rawValue: Int32(value))?.name == name, "WEIDA_ZMQ_SOCKET_TYPE_\(name)")
        }
    }
}
