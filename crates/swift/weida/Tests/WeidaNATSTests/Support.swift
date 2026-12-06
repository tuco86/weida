import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

/// The NATSError `body` throws; records an issue when it throws none or
/// another error.
func natsError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> NATSError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as NATSError {
        return error
    } catch {
        Issue.record("\(error) is not a NATSError", sourceLocation: sourceLocation)
    }
    return nil
}

/// A request's window where the test expects an answer: the window is the
/// library's argument, not a time limit of the test.
let patient = Duration.seconds(3600)

extension Data {
    init(_ string: String) {
        self.init(string.utf8)
    }
}

extension String {
    init(_ data: Data) {
        self.init(decoding: data, as: UTF8.self)
    }
}
