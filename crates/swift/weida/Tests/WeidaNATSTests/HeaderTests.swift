// The integration tier, as it reads a file: the target's tables held to the
// header, the check the Python package makes at import (a code the library
// adds that has no kind here fails it rather than arriving as the base, and
// so does a refusal kind, a state or a setter with no option). A constant
// the library removes fails the build already: the tables are written with
// the header's constants.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

/// The header the XCFramework carries: build-xcframework.sh copies
/// crates/weida-full-c/include/, which its header.sh holds to the C crate's.
private func header() throws -> String {
    var root = URL(fileURLWithPath: #filePath)
    for _ in 0..<6 {
        root.deleteLastPathComponent()
    }
    return try String(contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_nats.h"), encoding: .utf8)
}

/// The constants `#define WEIDA_NATS_<prefix><NAME> <value>`: each name
/// after the prefix and its value.
private func constants(_ prefix: String) throws -> [(name: String, value: Int32)] {
    let pattern = try Regex("(?m)^#define WEIDA_NATS_\(prefix)(\\w+) (-?\\d+)$")
    return try header().matches(of: pattern).map { match in
        let name = try #require(match.output[1].substring)
        let digits = try #require(match.output[2].substring)
        let value = try #require(Int32(digits))
        return (String(name), value)
    }
}

/// The CamelCase of a constant's name: NO_RESPONDERS is NoResponders.
private func camel(_ name: String) -> String {
    name.split(separator: "_").map { $0.prefix(1) + $0.dropFirst().lowercased() }.joined()
}

@Suite(.enabled(if: integration))
struct HeaderTests {
    @Test func everyLibraryCodeIsTheKindOfItsName() throws {
        let library = try constants("E").filter { $0.value < NATSError.Code.again.rawValue }
        #expect(library.count == 25, "the package knows 25 library codes")
        for (name, value) in library {
            let kind = NATSError(code: NATSError.Code(rawValue: value), message: "").kind
            #expect(kind.rawValue == camel(name), "WEIDA_NATS_E\(name) = \(value)")
        }
    }

    @Test func everyRefusalKindOfTheHeaderHasAMember() throws {
        let kinds = try constants("REFUSAL_")
        #expect(kinds.count == RefusalKind.allCases.count)
        for (name, value) in kinds {
            let kind = RefusalKind(library: value)
            #expect(kind.description == name && kind.rawValue == value, "WEIDA_NATS_REFUSAL_\(name) = \(value)")
        }
    }

    @Test func everyStateOfTheHeaderIsAKind() throws {
        let states = try constants("STATE_")
        #expect(states.count == State.Kind.allCases.count)
        for (name, value) in states {
            #expect(State.Kind(rawValue: value)?.description == name.lowercased(), "WEIDA_NATS_STATE_\(name) = \(value)")
        }
    }

    @Test func everyCSetterHasAnOptionOrIsACredential() throws {
        // The setters and the options cannot drift apart unnoticed: each
        // setter but the credential forms is the keyword of a property, with
        // _ms for a duration (Python's _options._SETTERS).
        let setters = try header().matches(of: /weida_nats_connection_options_set_(\w+)\(/).map { String($0.output.1) }
        var mapped = Set<String>()
        for keyword in OptionTests.keywords.values {
            switch keyword {
            case "ping_interval", "handshake_timeout", "write_timeout":
                mapped.insert(keyword + "_ms")
            case "token", "user", "password", "jwt", "signer", "nkey_signer":
                continue
            default:
                mapped.insert(keyword)
            }
        }
        let options = Set(setters.filter { !$0.hasPrefix("credentials_") })
        #expect(options == mapped)
        #expect(Set(setters.filter { $0.hasPrefix("credentials_") })
            == ["credentials_none", "credentials_token", "credentials_user_password", "credentials_jwt", "credentials_nkey"])
    }
}
