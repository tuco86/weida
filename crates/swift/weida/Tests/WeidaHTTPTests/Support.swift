import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

/// The HTTPError `body` throws; records an issue when it throws none or
/// another error.
func httpError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> HTTPError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as HTTPError {
        return error
    } catch {
        Issue.record("\(error) is not an HTTPError", sourceLocation: sourceLocation)
    }
    return nil
}

/// `n` bytes, every position distinct enough that a reordered or truncated
/// echo cannot compare equal.
func pattern(_ n: Int) -> Data {
    Data((0..<n).map { UInt8($0 % 251) })
}

extension Data {
    init(_ string: String) {
        self.init(string.utf8)
    }
}

extension Fields {
    /// Fields of name, value pairs a test writes, which the library takes.
    init(_ pairs: (String, String)...) {
        try! self.init(pairs)
    }
}
