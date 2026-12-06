// The integration tier, as it reads a file: the tables of this target held
// to the header, the check the Python package makes at import (a status
// code the library adds that has no kind here fails it, rather than
// arriving as the base). A constant the library removes fails the build
// already: the tables are written with the header's constants.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct HeaderTests {
    /// The `#define <prefix><NAME> <number>` lines of the header the
    /// XCFramework carries: build-xcframework.sh copies
    /// crates/weida-full-c/include/, which its header.sh holds to the C
    /// crate's.
    func defines(_ prefix: String) throws -> [String: Int32] {
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        let header = try String(
            contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_nng.h"), encoding: .utf8)
        var found: [String: Int32] = [:]
        for match in header.matches(of: try Regex("(?m)^#define \(prefix)(\\w+) (\\d+)$")) {
            let name = try #require(match.output[1].substring)
            let digits = try #require(match.output[2].substring)
            found[String(name)] = Int32(String(digits)) ?? -1
        }
        return found
    }

    @Test func everyStatusCodeOfTheHeaderHasAKind() throws {
        let codes = try defines("WEIDA_NNG_E")
        #expect(codes.count == 28 && Set(codes.values) == Set(NNGError.Code.allCases.map(\.rawValue)))
        for (name, value) in codes {
            #expect(NNGError.Code(rawValue: value).kind != .nngError, "WEIDA_NNG_E\(name) = \(value) has no kind")
        }
    }

    @Test func theAuthModesAreTheLibrarysConstants() throws {
        let modes = try defines("WEIDA_NNG_TLS_AUTH_MODE_")
        #expect(modes == ["NONE": AuthMode.none.rawValue, "OPTIONAL": AuthMode.optional.rawValue, "REQUIRED": AuthMode.required.rawValue])
    }

    @Test func everyProtocolOfTheHeaderHasAName() throws {
        let protocols = try defines("WEIDA_NNG_PROTOCOL_")
        #expect(protocols.count == SPProtocol.allCases.count)
        for (name, value) in protocols {
            let known = SPProtocol(rawValue: value)
            #expect(known != nil, "WEIDA_NNG_PROTOCOL_\(name) has no name")
            // NNG's PAIR0 is this package's pair0 too; the rest agree.
            #expect(known?.name == name.lowercased(), "WEIDA_NNG_PROTOCOL_\(name)")
        }
    }

    @Test func everyPipeEventKindRoleAndScopeOfTheHeaderIsACase() throws {
        #expect(try defines("WEIDA_NNG_PIPE_EV_").count == PipeEventKind.allCases.count)
        #expect(try defines("WEIDA_NNG_ROLE_").count == Role.allCases.count)
        #expect(try defines("WEIDA_NNG_SCOPE_").count == Scope.allCases.count)
    }
}
