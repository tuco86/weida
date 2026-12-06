// The integration tier, as it reads a file: every error constant of the
// header has a kind, the check the Python package makes at import (a code
// the library adds that has no kind here fails it, rather than arriving as
// the base), and the codes are 1 to 14 and the ABI's five. A constant the
// library removes fails the build already: the codes are written with the
// header's constants.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

@Suite(.enabled(if: integration))
struct HeaderTests {
    @Test func everyErrorConstantOfTheHeaderHasAKind() throws {
        // The header the XCFramework carries: build-xcframework.sh copies
        // crates/weida-full-c/include/, which its header.sh holds to the C
        // crate's.
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        let header = try String(
            contentsOf: root.appendingPathComponent("crates/weida-full-c/include/weida_http.h"), encoding: .utf8)
        let constants = header.matches(of: try Regex("(?m)^#define WEIDA_HTTP_(E\\w+) (\\d+)$"))
        #expect(constants.count == HTTPError.kinds.count, "\(constants.count) WEIDA_HTTP_E* constants")
        var library = 0
        for constant in constants {
            let name = try #require(constant.output[1].substring)
            let digits = try #require(constant.output[2].substring)
            let code = HTTPError.Code(rawValue: try #require(Int32(digits)))
            #expect(HTTPError.kinds[code] != nil, "WEIDA_HTTP_\(name) = \(code.rawValue) has no kind")
            #expect(HTTPError.Code.allCases.contains(code), "WEIDA_HTTP_\(name) = \(code.rawValue) has no code")
            if code.rawValue < 100 {
                library += 1
                #expect((1...14).contains(code.rawValue), "WEIDA_HTTP_\(name) is past the 14 variants")
            }
        }
        #expect(library == 14)
    }
}
