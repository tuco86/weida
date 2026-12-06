import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

/// The AMQPError `body` throws; records an issue when it throws none or
/// another error.
func amqpError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> AMQPError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as AMQPError {
        return error
    } catch {
        Issue.record("\(error) is not an AMQPError", sourceLocation: sourceLocation)
    }
    return nil
}

/// The AMQPError `body` throws, synchronously.
func amqpError<T>(
    sync body: () throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) -> AMQPError? {
    do {
        let value = try body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as AMQPError {
        return error
    } catch {
        Issue.record("\(error) is not an AMQPError", sourceLocation: sourceLocation)
    }
    return nil
}

extension Data {
    init(_ string: String) {
        self.init(string.utf8)
    }
}
