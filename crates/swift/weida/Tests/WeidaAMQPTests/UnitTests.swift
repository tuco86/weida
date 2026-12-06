// The unit tier: AMQP's error conditions and this client's failures as
// kinds and the mapping from what the library recorded (the Python
// package's tests/unit/test_errors.py), what a connect, a begin and an
// attach refuse where they are configured and every option read back
// (test_options.py, test_convert.py, test_surfaces.py), and the contexts.
// No socket: a connect here is refused before it starts.

import CWeida
import Foundation
import Testing

@testable import WeidaAMQP

/// The kinds of the 17 variants of the library's error, in declaration
/// order.
let client: [AMQPError.Kind] = [
    .io, .runtime, .decode, .encode, .badProtocolHeader, .securityLayerRequired, .versionMismatch, .sasl,
    .noSharedSaslMechanism, .tls, .closed, .local, .idleTimeout, .writeTimeout, .handshakeTimeout, .connectionGone,
    .configuration,
]

/// The kinds of the C ABI's own codes.
let abi: [AMQPError.Kind] = [.timeout, .interrupted, .invalidArgument, .handleClosed, .panic]

/// The specification's table (Part 2 sections 2.8.15 to 2.8.18, Part 4
/// section 4.5.8), written out again, by the Python class name.
let conditions: [String: String] = [
    "InternalError": "amqp:internal-error",
    "NotFound": "amqp:not-found",
    "UnauthorizedAccess": "amqp:unauthorized-access",
    "DecodeError": "amqp:decode-error",
    "ResourceLimitExceeded": "amqp:resource-limit-exceeded",
    "NotAllowed": "amqp:not-allowed",
    "InvalidField": "amqp:invalid-field",
    "NotImplemented": "amqp:not-implemented",
    "ResourceLocked": "amqp:resource-locked",
    "PreconditionFailed": "amqp:precondition-failed",
    "ResourceDeleted": "amqp:resource-deleted",
    "IllegalState": "amqp:illegal-state",
    "FrameSizeTooSmall": "amqp:frame-size-too-small",
    "ConnectionForced": "amqp:connection:forced",
    "ConnectionFramingError": "amqp:connection:framing-error",
    "ConnectionRedirect": "amqp:connection:redirect",
    "SessionWindowViolation": "amqp:session:window-violation",
    "SessionErrantLink": "amqp:session:errant-link",
    "SessionHandleInUse": "amqp:session:handle-in-use",
    "SessionUnattachedHandle": "amqp:session:unattached-handle",
    "LinkDetachForced": "amqp:link:detach-forced",
    "LinkTransferLimitExceeded": "amqp:link:transfer-limit-exceeded",
    "LinkMessageSizeExceeded": "amqp:link:message-size-exceeded",
    "LinkRedirect": "amqp:link:redirect",
    "LinkStolen": "amqp:link:stolen",
    "TransactionUnknownId": "amqp:transaction:unknown-id",
    "TransactionRollback": "amqp:transaction:rollback",
    "TransactionTimeout": "amqp:transaction:timeout",
]

@Suite struct ErrorTests {
    @Test func theFamilyIsThe17VariantsThe28ConditionsAndTheABICodes() {
        #expect(client.count + conditions.count + 1 == 46, "the 45 kinds and the base of the previous binding")
        #expect(AMQPError.Kind.allCases.count == 17 + 28 + 5 + 1, "Python's 50 classes and the base")
        for (code, kind) in zip(AMQPError.Code.allCases, client + abi) {
            #expect(AMQPError.kind(of: code, condition: nil) == kind, "\(code.rawValue)")
        }
        #expect(AMQPError.plainKinds.count == client.count + abi.count)
        for name in conditions.keys {
            #expect(!(client + abi).map(\.rawValue).contains(name), "the condition \(name) would shadow a failure of the client")
        }
    }

    @Test func theConditionTableIsTheSpecifications() {
        #expect(Dictionary(uniqueKeysWithValues: AMQPError.conditions.map { ($0.rawValue, $1) }) == conditions)
        #expect(Set(conditions.values).count == 28)
    }

    @Test func aConditionIsItsOwnKind() {
        for (name, symbol) in conditions {
            let kind = AMQPError.Kind(rawValue: name)
            #expect(kind?.symbol == symbol, "\(name)")
            for code in [AMQPError.Code.connectionClosed, .local] {
                let failure = AMQPError(code: code, message: "why", condition: symbol)
                #expect(failure.kind == kind && failure.condition == symbol && failure.message == "why", "\(code.rawValue) \(symbol)")
            }
        }
    }

    @Test func aFailureOfTheClientHasNoSymbol() {
        for kind in client + abi + [.amqpError] {
            #expect(kind.symbol == nil, "\(kind)")
        }
        for code in AMQPError.Code.allCases {
            let failure = AMQPError(code: code, message: "why")
            #expect(failure.condition == nil && (code == .sasl || failure.reasonCode == nil), "\(code.rawValue)")
        }
    }

    @Test func everyCodeIsTheHeadersCodeWithItsDescription() {
        #expect(AMQPError.Code.allCases.count == 22, "the 17 library codes and the 5 of the ABI")
        #expect(Set(AMQPError.Code.allCases).count == 22)
        for code in AMQPError.Code.allCases {
            #expect(code.description != "unknown error" && !code.description.isEmpty, "\(code.rawValue)")
            #expect(AMQPError(code: code, message: "").message == code.description, "a failure without a record")
        }
        #expect(AMQPError.Code.configuration.rawValue == 17 && AMQPError.Code.panic.rawValue == 104)
    }

    @Test func aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        let failure = AMQPError(code: AMQPError.Code(rawValue: 4242), message: "from a newer library")
        #expect(failure.kind == .amqpError && failure.code.rawValue == 4242 && failure.message == "from a newer library")
        #expect(AMQPError.Code(rawValue: 4242).description == "unknown error")
    }

    @Test func aConditionBeatsTheVariantThatCarriedIt() {
        for code in [AMQPError.Code.connectionClosed, .local] {
            #expect(AMQPError.kind(of: code, condition: "amqp:link:stolen") == .linkStolen)
            #expect(AMQPError.kind(of: code, condition: "amqp:resource-limit-exceeded") == .resourceLimitExceeded)
        }
    }

    @Test func aVendorConditionFallsBackToTheVariant() {
        // A symbol outside the specification's table has no kind of its own.
        #expect(AMQPError.kind(of: .connectionClosed, condition: "com.microsoft:timeout") == .closed)
        #expect(AMQPError.kind(of: .local, condition: "com.microsoft:timeout") == .local)
        let failure = AMQPError(code: .connectionClosed, message: "closed: com.microsoft:timeout", condition: "com.microsoft:timeout")
        #expect(failure.condition == "com.microsoft:timeout" && failure.code == .connectionClosed && failure.kind == .closed)
    }

    @Test func aConditionMeansNothingToAFailureThatIsNotAClose() {
        #expect(AMQPError.kind(of: .io, condition: "amqp:link:stolen") == .io)
    }

    @Test func aClientSideFailureKeepsItsVariantName() {
        let failure = AMQPError(code: .handshakeTimeout, message: "timed out", condition: "open")
        #expect(failure.kind == .handshakeTimeout && failure.condition == "open", "the step is the condition")
        #expect(AMQPError.kind(of: .connectionGone, condition: nil) == .connectionGone)
    }

    @Test func theNamesThatReadAlikeStayApart() {
        // The peer closing the connection is not a handle that was closed,
        // and a deadline of the library is not the caller's own wait giving
        // up.
        let pairs: [(AMQPError.Code, AMQPError.Kind)] = [
            (.connectionClosed, .closed), (.closed, .handleClosed), (.again, .timeout),
            (.handshakeTimeout, .handshakeTimeout), (.configuration, .configuration), (.inval, .invalidArgument),
        ]
        for (code, kind) in pairs {
            #expect(AMQPError.kind(of: code, condition: nil) == kind, "\(code.rawValue)")
        }
        #expect(AMQPError.Code.closed != .connectionClosed)
    }

    @Test func aRefusedSASLCarriesItsCode() {
        let failure = AMQPError(code: .sasl, message: "refused", reason: SASLCode.auth.rawValue)
        #expect(failure.kind == .sasl && failure.reasonCode == SASLCode.auth.rawValue)
    }

    @Test func anIoFailureCarriesTheOSErrorAndOnlyIt() {
        let io = AMQPError(code: .io, message: "", osCode: 61)
        #expect(io.osCode == 61 && io.kind == .io)
        #expect(AMQPError(code: .tls, message: "", osCode: 61).osCode == nil, "a Tls failure carries no OS error")
    }

    @Test func anErrorReadsAsItsMessage() {
        let failure = AMQPError(code: .connectionClosed, message: "no such queue", condition: "amqp:not-found")
        #expect(failure.description == "weida_amqp: no such queue")
        #expect(failure.kind == .notFound && failure.kind.rawValue == "NotFound", "Python's errno")
        #expect(failure == AMQPError(code: .connectionClosed, message: "no such queue", condition: "amqp:not-found"))
    }

    @Test func aRefusedOptionNamesTheValue() {
        // 511 is below the 512 both peers MUST accept.
        let failure = amqpError(sync: { try ConnectOptions(maxFrameSize: 511).validate() })
        #expect(failure?.kind == .configuration && failure?.message.contains("MIN-MAX-FRAME-SIZE") == true)
    }

    @Test func theABICodesAreNotConfusedWithAnEarlierFailure() async throws {
        // An earlier failure of this thread leaves a record; a closed handle
        // reads none of it.
        #expect(amqpError(sync: { try ConnectOptions(maxFrameSize: 511).validate() })?.kind == .configuration)
        let context = try Context(workerThreads: 1)
        context.close()
        let failure = await amqpError { try await context.connect("127.0.0.1", port: 1) }
        #expect(failure?.kind == .handleClosed && failure?.message == AMQPError.Code.closed.description)
    }

    @Test func anOutcomeErrorNamesItsDelivery() {
        let failure = OutcomeError(deliveryID: 7, cause: CancellationError())
        #expect(failure.deliveryID == 7 && failure.cause is CancellationError)
        #expect(failure.description.contains("delivery 7"))
    }
}

/// The settings the options `options` validate to.
func validated(_ options: ConnectOptions) throws -> ConnectionSettings {
    try options.validate()
}

@Suite struct OptionTests {
    @Test func aFrameSizeBelowTheMinimumNamesIt() {
        let failure = amqpError(sync: { try ConnectOptions(maxFrameSize: 511).validate() })
        #expect(failure?.code == .configuration && failure?.message.contains("MIN-MAX-FRAME-SIZE") == true)
    }

    @Test func aNegativeDurationIsRefusedNamingIt() {
        let options: [(String, ConnectOptions)] = [
            ("handshakeTimeout", ConnectOptions(handshakeTimeout: .seconds(-1))),
            ("closeBudget", ConnectOptions(closeBudget: .seconds(-1))),
            ("writeTimeout", ConnectOptions(writeTimeout: .milliseconds(-1))),
            ("idleTimeOut", ConnectOptions(idleTimeOut: .seconds(-1))),
        ]
        for (name, o) in options {
            let failure = amqpError(sync: { try o.validate() })
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name)")
        }
        let beyond = amqpError(sync: { try ConnectOptions(handshakeTimeout: maxTimeout + .seconds(1)).validate() })
        #expect(beyond?.kind == .configuration, "beyond the longest timeout")
        let ttl = amqpError(sync: { try Message(.bytes(Data()), ttl: .seconds(-1)).encoded() })
        #expect(ttl?.kind == .invalidArgument && ttl?.message.contains("ttl") == true)
    }

    @Test func millisecondsRoundNotTruncate() throws {
        let s = try validated(ConnectOptions(closeBudget: .microseconds(1600), writeTimeout: .microseconds(1400)))
        #expect(s.closeBudget == .milliseconds(2) && s.writeTimeout == .milliseconds(1))
    }

    @Test func aStringWithANulIsRefusedNamingIt() {
        let refusals: [(String, AMQPError?)] = [
            ("container id", amqpError(sync: { try ConnectOptions(containerID: "a\u{0}b").validate() })),
            ("capability", amqpError(sync: { try ConnectOptions(offeredCapabilities: ["a\u{0}"]).validate() })),
            ("subject", amqpError(sync: { try Message(.bytes(Data()), subject: "a\u{0}b").encoded() })),
            ("link name", amqpError(sync: { try AttachOptions().validate("a\u{0}", .sender, address: "q") })),
            ("SASL password", amqpError(sync: { try ConnectOptions(sasl: .plain(username: "u", password: "p\u{0}")).validate() })),
        ]
        for (name, failure) in refusals {
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name): \(String(describing: failure))")
        }
    }

    @Test func emptyBytesAreNotNone() throws {
        // R7: none is NULL, empty a pointer with length 0.
        let none = try Sections.decode(Message(.bytes(Data())).encoded()).properties
        let empty = try Sections.decode(Message(.bytes(Data()), userID: Data()).encoded()).properties
        #expect(none == nil)
        #expect(empty?.userID == Data())
    }

    @Test func aNameOutsideTheSetIsRefusedWithTheNames() throws {
        let refusals: [(AMQPError?, String)] = [
            (amqpError(sync: { try TLSMode.named("starttls") }), "layered, direct"),
            (amqpError(sync: { try Role.named("both") }), "Part 2 section 2.7.3 names two: sender, receiver"),
            (amqpError(sync: { try SenderSettleMode.named("sometimes") }), "unsettled, settled, mixed"),
            (amqpError(sync: { try ReceiverSettleMode.named("third") }), "first, second"),
            (amqpError(sync: { try Durability.named("forever") }), "the names are: none, configuration, unsettled-state"),
            (amqpError(sync: { try ExpiryPolicy.named("whenever") }), "the names are: link-detach"),
            (amqpError(sync: { try DistributionMode.named("split") }), "the names are: move, copy"),
        ]
        for (failure, names) in refusals {
            #expect(failure?.kind == .configuration && failure?.message.contains(names) == true, "\(String(describing: failure))")
        }
        #expect(try TLSMode.named("layered") == .layered)
        #expect(try Role.named("receiver") == .receiver)
        #expect(try Durability.named("configuration") == .configuration)
        #expect(try ExpiryPolicy.named("connection-close") == .connectionClose)
        #expect(try DistributionMode.named("move") == .move)
    }

    @Test func theDefaultsAreTheLibrarys() throws {
        #expect(defaultMaxFrameSize == 131_072 && defaultIdleTimeOut == .seconds(60))
        #expect(WeidaAMQP.port == 5672 && securePort == 5671)
        #expect(defaultChannelMax == 255 && defaultHandleMax == 255 && defaultWindow == 400)
        #expect(defaultHandshakeTimeout == .seconds(15) && defaultCloseBudget == .seconds(5) && defaultWriteTimeout == .seconds(10))
        #expect(maxTimeout == .milliseconds(31_536_000_000) && defaultMaxMessageSize == 16_777_216)
        #expect(sourceDescriptor == 0x28 && targetDescriptor == 0x29)
        #expect(defaultContainerID == "weida-amqp-swift", "this package's, as Python's is weida-amqp-py")
        #expect(unmappedChannelCondition == "amqp:not-allowed")
        let s = try validated(ConnectOptions())
        let expected: (String, UInt32, UInt16, UInt32) = (defaultContainerID, defaultMaxFrameSize, defaultChannelMax, UInt32(defaultChannelMax) + 1)
        #expect((s.containerID, s.maxFrameSize, s.channelMax, s.maxSessions) == expected)
        #expect(s.idleTimeOut == defaultIdleTimeOut && s.advertisedIdleTimeOut == defaultIdleTimeOut / 2)
        #expect(s.offeredCapabilities.isEmpty && s.desiredCapabilities.isEmpty)
        #expect(s.tlsMode == nil && !s.hasTLS && s.tlsServerName == nil && s.hostname == nil)
        #expect(s.handshakeTimeout == defaultHandshakeTimeout && s.closeBudget == defaultCloseBudget)
        #expect(s.writeTimeout == defaultWriteTimeout && s.maxResolvedAddresses == defaultMaxResolvedAddresses)
        #expect(s.saslMechanism == nil && s.saslUsername == nil && s.saslAuthzID == nil)
    }

    @Test func theOptionsReadBackThePasswordNever() throws {
        let s = try validated(
            ConnectOptions(
                containerID: "app", hostname: "broker.example", maxFrameSize: 4096, channelMax: 7,
                idleTimeOut: .seconds(30), sasl: .plain(username: "guest", password: "s3cret"),
                handshakeTimeout: .seconds(5), tls: TLS(verify: false), tlsMode: .layered,
                tlsServerName: "broker.example", offeredCapabilities: ["a"], desiredCapabilities: ["b", "c"],
                closeBudget: .seconds(2), writeTimeout: .seconds(3), maxResolvedAddresses: 2))
        #expect(s.containerID == "app" && s.hostname == "broker.example" && s.maxFrameSize == 4096)
        #expect(s.channelMax == 7 && s.maxSessions == 8)
        #expect(s.idleTimeOut == .seconds(30) && s.advertisedIdleTimeOut == .seconds(15))
        #expect(s.offeredCapabilities == ["a"] && s.desiredCapabilities == ["b", "c"])
        #expect(s.tlsMode == .layered && s.hasTLS && s.tlsServerName == "broker.example")
        #expect(s.handshakeTimeout == .seconds(5) && s.closeBudget == .seconds(2) && s.writeTimeout == .seconds(3))
        #expect(s.maxResolvedAddresses == 2)
        #expect(s.saslMechanism == "PLAIN" && s.saslUsername == "guest" && s.saslAuthzID == nil)
        #expect(!"\(s)".contains("s3cret"), "the password is never handed back")
        #expect(!"\(SASL.plain(username: "guest", password: "s3cret"))".contains("s3cret"))
        let anonymous = try validated(ConnectOptions(sasl: .anonymous))
        #expect(anonymous.saslMechanism == "ANONYMOUS" && anonymous.saslAuthzID == nil && anonymous.saslUsername == nil)
        let external = try validated(ConnectOptions(sasl: .external(authzid: "alice")))
        #expect(external.saslMechanism == "EXTERNAL" && external.saslAuthzID == "alice" && external.saslUsername == nil)
        let anyone = try validated(ConnectOptions(sasl: .external()))
        #expect(anyone.saslMechanism == "EXTERNAL" && (anyone.saslAuthzID ?? "").isEmpty, "none: whatever the TLS layer says")
    }

    @Test func anIdleTimeOutOfZeroIsNoneAndAdvertisesNothing() throws {
        let s = try validated(ConnectOptions(idleTimeOut: .zero))
        #expect(s.idleTimeOut == nil && s.advertisedIdleTimeOut == nil)
    }

    @Test func theTLSTermsAreTheLibrarys() async throws {
        let s = try validated(ConnectOptions(tls: TLS(serverName: "example.org", verify: false)))
        #expect(s.hasTLS && s.tlsMode == .direct, "TLS terms alone are direct (amqps)")
        let notAKey = amqpError(sync: {
            try ConnectOptions(tls: TLS(identity: .pem(certificates: Data("x"), privateKey: Data("y")), verify: false)).validate()
        })
        #expect(notAKey?.kind == .configuration)
        // Verifying with no anchor is refused where the connect builds the
        // terms, before a socket is opened: the port is never dialled.
        let noAnchor = await amqpError { try await connect("127.0.0.1", port: 9, options: ConnectOptions(tls: TLS())) }
        #expect(noAnchor?.kind == .configuration)
        let modeAlone = await amqpError { try await connect("127.0.0.1", port: 9, options: ConnectOptions(tlsMode: .layered)) }
        #expect(modeAlone?.kind == .configuration, "a mode without terms")
    }

    @Test func theSessionOptionsReadBackTheDefaultsTheLibrarys() throws {
        let defaults = try SessionOptions().settings()
        #expect(defaults == SessionSettings(incomingWindow: defaultWindow, outgoingWindow: defaultWindow, handleMax: defaultHandleMax, offeredCapabilities: [], desiredCapabilities: []))
        let set = try SessionOptions(incomingWindow: 0, outgoingWindow: 9, handleMax: 0, offeredCapabilities: ["o"], desiredCapabilities: ["d"]).settings()
        #expect(set == SessionSettings(incomingWindow: 0, outgoingWindow: 9, handleMax: 0, offeredCapabilities: ["o"], desiredCapabilities: ["d"]), "zero is a value of its own")
    }

    @Test func theLinkDefaultsAreValidForBothRoles() throws {
        let sender = try AttachOptions().validate("orders", .sender, address: "/queues/orders")
        #expect(sender.name == "orders" && sender.role == .sender && sender.target?.address == "/queues/orders")
        #expect(sender.sndSettleMode == .mixed && sender.rcvSettleMode == .first && sender.maxMessageSize == defaultMaxMessageSize)
        #expect(sender.source != nil)
        let receiver = try AttachOptions().validate("invoices", .receiver, address: "/queues/invoices")
        #expect(receiver.role == .receiver && receiver.source?.address == "/queues/invoices")
    }

    @Test func everySettleModeIsAccepted() throws {
        for mode in SenderSettleMode.allCases {
            #expect(try AttachOptions(sndSettleMode: mode).validate("o", .sender, address: "q").sndSettleMode == mode)
        }
        for mode in ReceiverSettleMode.allCases {
            #expect(try AttachOptions(rcvSettleMode: mode).validate("o", .receiver, address: "q").rcvSettleMode == mode)
        }
    }

    @Test func theTerminusOfThisEndIsNotNamedTwice() {
        let twice = amqpError(sync: { try AttachOptions(target: Target("x")).validate("o", .sender, address: "q") })
        #expect(twice?.kind == .invalidArgument, "an address and a target")
        let dynamic = amqpError(sync: { try AttachOptions(dynamic: true, source: Source("x")).validate("o", .receiver) })
        #expect(dynamic?.kind == .invalidArgument, "dynamic and a source")
    }

    @Test func aWholeTerminusAndTheOtherEnds() throws {
        let s = try AttachOptions(source: Source("other"), target: Target("q", durable: .configuration)).validate("o", .sender)
        #expect(s.target?.address == "q" && s.target?.durable == .configuration && s.source?.address == "other")
        let r = try AttachOptions(source: Source(dynamic: true), target: Target("back")).validate("o", .receiver)
        #expect(r.source?.dynamic == true && r.source?.address == nil && r.target?.address == "back")
    }

    @Test func theAddressGoesInTheTerminusOfTheRole() throws {
        let sender = try AttachOptions().validate("o", .sender, address: "q")
        let receiver = try AttachOptions().validate("o", .receiver, address: "q")
        #expect(sender.target?.address == "q" && sender.source?.address == nil)
        #expect(receiver.source?.address == "q" && receiver.target?.address == nil)
        let dynamic = try AttachOptions(dynamic: true).validate("o", .receiver)
        #expect(dynamic.source?.dynamic == true && dynamic.source?.address == nil)
    }

    @Test func theFurtherOptionsOfAnAttachAreReadBackAsWritten() throws {
        let s = try AttachOptions(maxMessageSize: 0, initialDeliveryCount: 9, offeredCapabilities: ["o"], desiredCapabilities: ["d"])
            .validate("o", .sender, address: "q")
        #expect(s.maxMessageSize == 0 && s.initialDeliveryCount == 9 && s.offeredCapabilities == ["o"] && s.desiredCapabilities == ["d"])
        #expect(try AttachOptions(maxMessageSize: 1024).validate("o", .sender, address: "q").maxMessageSize == 1024)
        let huge = amqpError(sync: { try AttachOptions(maxMessageSize: .max).validate("o", .sender, address: "q") })
        #expect(huge?.kind == .invalidArgument)
    }
}

@Suite struct ContextTests {
    @Test func aContextOwnsAReactorAndTheWorkerThreadsAreAtLeastOne() async throws {
        let context = try Context()
        context.close()
        context.close()
        #expect(amqpError(sync: { try Context(workerThreads: 0) })?.kind == .invalidArgument)
        let failure = await amqpError { try await connect("127.0.0.1", port: 1, options: ConnectOptions(workerThreads: 0)) }
        #expect(failure?.kind == .invalidArgument)
    }

    @Test func aClosedContextRefusesAConnectWithClosed() async throws {
        let context = try Context(workerThreads: 1)
        context.close()
        let failure = await amqpError { try await context.connect("127.0.0.1", port: 1) }
        #expect(failure?.code == .closed && failure?.kind == .handleClosed)
    }

    @Test func aConnectRefusesWhatItCannotSendBeforeItStarts() async {
        // Refused before any socket is opened, so the port is never dialled.
        #expect(await amqpError { try await connect("127.0.0.1", port: 9, options: ConnectOptions(maxFrameSize: 511)) }?.kind == .configuration)
        #expect(await amqpError { try await connect("127.0.0.1\u{0}", port: 9) }?.kind == .invalidArgument)
    }

    @Test func theLibraryIsTheVersionWeidaReports() {
        #expect(WeidaAMQP.version == String(cString: weida_version()) && !WeidaAMQP.version.isEmpty)
    }
}
