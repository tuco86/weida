// The integration tier, as it reads a file: the codes and enumerations
// held to the header, the check the Python package makes at import (a
// status constant the library adds that has no kind here fails it, rather
// than arriving as the base). A constant the library removes fails the
// build already: the tables are written with the header's constants.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

@Suite(.enabled(if: integration))
struct HeaderTests {
    /// The `WEIDA_AMQP_<prefix>*` constants of the header the XCFramework
    /// carries (build-xcframework.sh copies crates/weida-full-c/include/,
    /// which its header.sh holds to the C crate's), by the rest of their
    /// name.
    func constants(_ prefix: String) throws -> [String: Int64] {
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        let header = try String(contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_amqp.h"), encoding: .utf8)
        let pattern = try Regex("(?m)^#define WEIDA_AMQP_\(prefix)(\\w+) (\\d+)$")
        var found: [String: Int64] = [:]
        for match in header.matches(of: pattern) {
            let name = try #require(match.output[1].substring)
            found[String(name)] = Int64(try #require(match.output[2].substring))
        }
        return found
    }

    @Test func everyStatusConstantOfTheHeaderHasAKind() throws {
        let statuses = try constants("E").filter { !$0.key.hasPrefix("XPIRY_") }
        #expect(statuses.count == 17 + 5)
        for (name, value) in statuses {
            #expect(AMQPError.kind(of: AMQPError.Code(rawValue: Int32(value)), condition: nil) != .amqpError, "WEIDA_AMQP_E\(name) = \(value) has no kind")
        }
    }

    /// Checks that every `WEIDA_AMQP_<prefix>*` constant is the case of
    /// `T` named by it, and that `T` has no other.
    func held<T: AMQPNamed>(_ prefix: String, _: T.Type) throws {
        let found = try constants(prefix)
        #expect(found.count == T.allCases.count, "\(found.count) WEIDA_AMQP_\(prefix)* constants, \(T.allCases.count) cases")
        for (name, value) in found {
            let named = T(wire: Int32(value))
            let spelled = named.map { $0.rawValue.uppercased().replacingOccurrences(of: "-", with: "_") }
            #expect(spelled == name, "WEIDA_AMQP_\(prefix)\(name) = \(value) reads \(String(describing: named))")
        }
    }

    @Test func everyEnumerationIsTheHeadersConstants() throws {
        try held("ROLE_", Role.self)
        try held("SND_SETTLE_MODE_", SenderSettleMode.self)
        try held("RCV_SETTLE_MODE_", ReceiverSettleMode.self)
        try held("DURABILITY_", Durability.self)
        try held("EXPIRY_POLICY_", ExpiryPolicy.self)
        try held("DISTRIBUTION_MODE_", DistributionMode.self)
        try held("OUTCOME_", OutcomeKind.self)
        try held("CONNECTION_STATE_", ConnectionStateKind.self)
        try held("SESSION_STATE_", SessionStateKind.self)
        try held("LINK_STATE_", LinkStateKind.self)
        try held("BODY_", BodyKind.self)
        // TLS_MODE_NONE is no mode: nil in Swift.
        let modes = try constants("TLS_MODE_")
        #expect(modes == ["NONE": 0, "LAYERED": Int64(TLSMode.layered.wire), "DIRECT": Int64(TLSMode.direct.wire)])
        let events = try constants("LINK_EVENT_")
        #expect(events.keys.sorted() == ["DELIVERY", "DETACHED", "FLOW", "OUTCOME"], "the four cases of LinkEvent")
        #expect(try constants("SESSION_EVENT_").keys.sorted() == ["ENDED"], "the one case of SessionEvent")
        let sasl = try constants("SASL_CODE_")
        #expect(sasl.count == SASLCode.allCases.count)
        for code in SASLCode.allCases {
            let name = String(describing: code).replacingOccurrences(of: "sysPerm", with: "SYS_PERM").replacingOccurrences(of: "sysTemp", with: "SYS_TEMP").uppercased()
            #expect(sasl[name] == Int64(code.rawValue), "WEIDA_AMQP_SASL_CODE_\(name)")
        }
    }
}
