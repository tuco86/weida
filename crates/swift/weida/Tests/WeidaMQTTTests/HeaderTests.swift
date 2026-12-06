// The integration tier, as it reads a file: the tables of the kinds held to
// the header, the check the Python package makes at import (a reason code
// the library adds that has no kind here fails it, rather than arriving as
// the base). A constant the library removes fails the build already: the
// tables are written with the header's constants.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaMQTT

@Suite(.enabled(if: integration))
struct HeaderTests {
    @Test func everyConnectAndDisconnectConstantIsTheKindOfItsNameAndByte() throws {
        // The header the XCFramework carries: build-xcframework.sh copies
        // crates/weida-full-c/include/, which its header.sh holds to the C
        // crate's.
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        let header = try String(
            contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_mqtt.h"), encoding: .utf8)
        for (prefix, table) in [("CONNECT", MQTTError.connectKinds), ("DISCONNECT", MQTTError.disconnectKinds)] {
            let pattern = try Regex("(?m)^#define WEIDA_MQTT_\(prefix)_(\\w+) (\\d+)$")
            let constants = header.matches(of: pattern)
            #expect(!constants.isEmpty && constants.count == table.count, "\(prefix): \(constants.count) constants, \(table.count) kinds")
            for constant in constants {
                let words = try #require(constant.output[1].substring).split(separator: "_")
                let name = words.map { $0.prefix(1) + $0.dropFirst().lowercased() }.joined()
                let digits = try #require(constant.output[2].substring)
                let value = try #require(Int32(digits))
                let kind = MQTTError.Kind(rawValue: name)
                #expect(table[value] == kind && kind?.reasonCode.map(Int32.init) == value, "WEIDA_MQTT_\(prefix)_\(words.joined(separator: "_"))")
            }
        }
    }
}
