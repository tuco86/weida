// The unit tier: MQTT's reason codes as kinds and the mapping from what the
// library recorded, the values, the matcher and the refusals, the options of
// a CONNECT and of a session, and the contexts (the Python package's
// tests/unit/). Every one is a rule of MQTT 5.0 enforced before a byte is
// sent; no socket, no file: a connect here is refused before it starts.

import CWeida
import Foundation
import Security
import Testing

@testable import WeidaMQTT

/// The 36 kinds named for MQTT reason codes, by the Python class name, with
/// their bytes.
let coded: [String: UInt8] = [
    "AdministrativeAction": 0x98, "BadAuthenticationMethod": 0x8C, "BadUserNameOrPassword": 0x86,
    "Banned": 0x8A, "ClientIdentifierNotValid": 0x85, "ConnectionRateExceeded": 0x9F,
    "DisconnectWithWillMessage": 0x04, "ImplementationSpecificError": 0x83, "KeepAliveTimeout": 0x8D,
    "MalformedPacket": 0x81, "MaximumConnectTime": 0xA0, "MessageRateTooHigh": 0x96,
    "NormalDisconnection": 0x00, "NotAuthorized": 0x87, "PacketTooLarge": 0x95,
    "PayloadFormatInvalid": 0x99, "ProtocolError": 0x82, "QosNotSupported": 0x9B, "QuotaExceeded": 0x97,
    "ReceiveMaximumExceeded": 0x93, "RetainNotSupported": 0x9A, "ServerBusy": 0x89, "ServerMoved": 0x9D,
    "ServerShuttingDown": 0x8B, "ServerUnavailable": 0x88, "SessionTakenOver": 0x8E,
    "SharedSubscriptionsNotSupported": 0x9E, "SubscriptionIdentifiersNotSupported": 0xA1, "Success": 0x00,
    "TopicAliasInvalid": 0x94, "TopicFilterInvalid": 0x8F, "TopicNameInvalid": 0x90,
    "UnspecifiedError": 0x80, "UnsupportedProtocolVersion": 0x84, "UseAnotherServer": 0x9C,
    "WildcardSubscriptionsNotSupported": 0xA2,
]

/// The 14 kinds of failures MQTT gives no byte.
let uncoded = [
    "ConnectionClosed", "NotConnected", "Timeout", "Configuration", "InvalidTopic", "UnexpectedPacket",
    "AuthenticationMethodMismatch", "AuthenticationFailed", "SessionPresentWithoutState", "QuotaExhausted",
    "AcknowledgementLengthMismatch", "EncodeError", "Io", "Runtime",
]

/// What the C ABI adds to the family: its own codes.
let abi = ["InvalidArgument", "Closed", "Panic", "Interrupted"]

/// A throwaway self-signed certificate: a trust anchor needs no private key.
let anchor = Data(
    """
    -----BEGIN CERTIFICATE-----
    MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw
    ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz
    MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0
    IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ
    5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu
    V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E
    BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC
    Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==
    -----END CERTIFICATE-----

    """)

/// `anchor` as Security's certificate.
func anchorCertificate() throws -> SecCertificate {
    let base64 = String(decoding: anchor, as: UTF8.self)
        .split(separator: "\n")
        .filter { !$0.hasPrefix("-----") }
        .joined()
    let der = try #require(Data(base64Encoded: base64))
    return try #require(SecCertificateCreateWithData(nil, der as CFData))
}

@Suite struct ErrorTests {
    @Test func theFamilyIsThe51ClassesOfThePythonPackageAndTheABICodes() {
        #expect(coded.count + uncoded.count + 1 == 51, "the 50 subclasses and the base of the Python package")
        let names = Set(MQTTError.Kind.allCases.map(\.rawValue))
        #expect(names == Set(coded.keys).union(uncoded).union(abi).union(["MqttError"]))
        #expect(MQTTError.Kind.allCases.count == 55)
        // Every kind the mapping can answer is one of the family.
        let answered = [MQTTError.connectKinds, MQTTError.disconnectKinds, MQTTError.unavailableKinds]
            .flatMap(\.values) + Array(MQTTError.plainKinds.values)
        #expect(answered.allSatisfy { names.contains($0.rawValue) })
    }

    @Test func aCodedKindCarriesItsByte() {
        for (name, byte) in coded {
            let kind = MQTTError.Kind(rawValue: name)
            #expect(kind?.reasonCode == byte, "\(name)")
        }
    }

    @Test func aFailureWithNoByteHasNone() {
        for name in uncoded + abi + ["MqttError"] {
            #expect(MQTTError.Kind(rawValue: name)?.reasonCode == nil, "\(name)")
        }
    }

    @Test func anErrorCarriesItsCodeKindMessageAndCause() {
        var failure = MQTTError(code: .connectionRefused, reason: 0x87, message: "the broker said no")
        #expect(failure.kind == .notAuthorized)
        #expect(failure.kind.rawValue == "NotAuthorized", "Python's errno")
        #expect(failure.reasonCode == 0x87, "the byte is on the instance, for a log")
        #expect(failure.message == "the broker said no")
        #expect(failure.condition == nil)
        #expect(failure.description == "weida_mqtt: the broker said no")
        struct Locked: Error {}
        failure.cause = Locked()
        #expect(failure.cause is Locked)
        #expect(failure == MQTTError(code: .connectionRefused, reason: 0x87, message: "the broker said no"))
    }

    @Test func everyCodeIsTheHeadersCodeWithItsDescription() {
        #expect(MQTTError.Code.allCases.count == 24, "the 19 library codes and the 5 of the ABI")
        #expect(Set(MQTTError.Code.allCases).count == 24)
        for code in MQTTError.Code.allCases {
            #expect(code.description != "unknown error", "\(code.rawValue)")
            #expect(MQTTError(code: code, reason: -1, message: "").message == code.description)
        }
        #expect(MQTTError.Code.runtime.rawValue == 19 && MQTTError.Code.panic.rawValue == 104)
        #expect(MQTTError.Code(rawValue: 9999).description == "unknown error")
    }

    @Test func aRefusedConnectIsTheKindOfItsConnackCode() {
        #expect(MQTTError.kind(of: .connectionRefused, reason: 0x87) == .notAuthorized)
        #expect(MQTTError.kind(of: .connectionRefused, reason: 0x86) == .badUserNameOrPassword)
    }

    @Test func aServerDisconnectIsTheKindOfItsDisconnectCode() {
        #expect(MQTTError.kind(of: .serverDisconnected, reason: 0x8E) == .sessionTakenOver)
        #expect(MQTTError.kind(of: .serverDisconnected, reason: 0x00) == .normalDisconnection)
    }

    @Test func aRefusedFeatureIsTheKindOfTheCodeTheServerWouldHaveSent() {
        let expected: [Int32: MQTTError.Kind] = [
            0x9A: .retainNotSupported, 0x9B: .qosNotSupported, 0x9E: .sharedSubscriptionsNotSupported,
            0xA1: .subscriptionIdentifiersNotSupported, 0xA2: .wildcardSubscriptionsNotSupported,
            0x94: .topicAliasInvalid,
        ]
        for (reason, kind) in expected {
            #expect(MQTTError.kind(of: .unavailable, reason: reason) == kind)
        }
        #expect(MQTTError.kind(of: .unavailable, reason: 0) == .configuration)
    }

    @Test func aProtocolFailureIsTheCodeThisClientWouldSend() {
        #expect(MQTTError.kind(of: .protocol, reason: 0x81) == .malformedPacket)
        #expect(MQTTError.kind(of: .protocol, reason: 0x82) == .protocolError)
        #expect(MQTTError.kind(of: .protocol, reason: -1) == .protocolError)
        #expect(MQTTError.kind(of: .protocol, reason: 0) == .protocolError, "0 is none, not a normal disconnect")
    }

    @Test func aReasonByteNoKindNamesIsNotSilentlyAnotherKind() {
        let failure = MQTTError(code: .connectionRefused, reason: 0x42, message: "x")
        #expect(failure.kind == .unspecifiedError)
        #expect(failure.reasonCode == 0x80, "the byte of UnspecifiedError")
    }

    @Test func theFailuresWithNoByteMapOneToOne() {
        let expected: [MQTTError.Code: MQTTError.Kind] = [
            .connectionClosed: .connectionClosed, .unexpectedPacket: .unexpectedPacket,
            .authenticationFailed: .authenticationFailed, .receiveMaximumExceeded: .receiveMaximumExceeded,
            .invalidTopic: .invalidTopic, .notConnected: .notConnected, .timeout: .timeout, .io: .io,
            .runtime: .runtime, .encode: .encodeError,
        ]
        for (code, kind) in expected {
            #expect(MQTTError.kind(of: code, reason: -1) == kind)
            // ReceiveMaximumExceeded is a code without a byte of its own and
            // a kind named for 0x93: the kind carries the byte.
            #expect(MQTTError(code: code, reason: -1, message: "x").reasonCode == kind.reasonCode)
        }
    }

    @Test func aCallersOwnWaitGivingUpIsATimeoutAndTheABICodesAreTheirKinds() {
        // EAGAIN is not the library's Timeout (a connect that ran out) but
        // means the same to the caller of a receive; a Swift caller's own
        // wait ends with CancellationError instead and never sees it.
        #expect(MQTTError.kind(of: .again, reason: -1) == .timeout)
        #expect(MQTTError.kind(of: .intr, reason: -1) == .interrupted)
        #expect(MQTTError.kind(of: .inval, reason: -1) == .invalidArgument)
        #expect(MQTTError.kind(of: .closed, reason: -1) == .closed)
        #expect(MQTTError.kind(of: .panic, reason: -1) == .panic)
    }

    @Test func aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        let failure = MQTTError(code: MQTTError.Code(rawValue: 4242), reason: -1, message: "from a newer library")
        #expect(failure.kind == .mqttError)
        #expect(failure.code.rawValue == 4242)
        #expect(failure.message == "from a newer library")
        #expect(failure.reasonCode == nil)
    }

    @Test func anIoFailureCarriesTheOSError() {
        #expect(MQTTError(code: .io, reason: -1, message: "refused", osCode: 111).osCode == 111)
        #expect(MQTTError(code: .timeout, reason: -1, message: "late", osCode: 111).osCode == nil)
    }

    @Test func aRefusedTopicFilterCarriesTheRuleItBroke() async throws {
        let failure = try #require(await mqttError { try checkTopicFilter("a/#/b") })
        #expect(failure.code == .invalidTopic && failure.kind == .invalidTopic)
        #expect(failure.reasonCode == nil, "the grammar has no code")
        #expect(failure.message.contains("#"))
        #expect(failure.condition?.isEmpty == false, "the library names the rule")
    }

    @Test func aSuccessIsReturned() throws {
        #expect(try matches("a/+", "a/b"))
    }

    @Test func theABICodesAreNotConfusedWithAnEarlierFailure() async throws {
        // An earlier failure leaves a record on the thread; an ABI code the
        // library returns reads its own, one the Swift side finds reads none.
        _ = try? checkTopicFilter("a/#/b")
        let status = weida_mqtt_check_topic_name(nil, 0)
        let inval = MQTTError(status: status)
        #expect(inval.code == .inval && inval.kind == .invalidArgument)
        #expect(!inval.message.contains("#"))
        let session = try Session("c")
        session.close()
        _ = try? checkTopicFilter("a/#/b")
        let closed = try #require(await mqttError { try session.clear() })
        #expect(closed.kind == .closed && closed.message == MQTTError.Code.closed.description)
    }
}

@Suite struct ValueTests {
    @Test func aMessageCarriesWhatAPublisherSets() throws {
        let message = Message(
            "room/12/temperature", Data("21.5"), qos: .exactlyOnce, retain: true, contentType: "text/plain",
            responseTopic: "room/12/ack", correlationData: Data("req-7"), messageExpiry: .seconds(60),
            payloadFormatUTF8: true, userProperties: [UserProperty("unit", "celsius"), UserProperty("unit", "C")])
        weida_mqtt_message_drop(try message.build())
        #expect(message.description == "Message(topic: \"room/12/temperature\", 4 bytes, qos: 2, retain: true)")
    }

    @Test func thePayloadDefaultsToEmptyRatherThanNone() {
        // An MQTT payload may be zero length (3.3.3).
        #expect(Message("a/b").payload == Data())
        #expect(Will("status/c").payload == Data())
    }

    @Test func theDeleteIsRetainOneAndAnEmptyPayload() throws {
        // [MQTT-3.3.1-6]: it removes the retained message, is delivered to
        // current subscribers as a normal message, and is itself not stored.
        let delete = Message.deleteRetained("room/12/temperature", qos: .atLeastOnce)
        #expect(delete.retain && delete.payload.isEmpty && delete.qos == .atLeastOnce)
        weida_mqtt_message_drop(try delete.build())
    }

    @Test func aQoSOutsideZeroOneAndTwoIsNoValueAndTheLibraryRefusesIt() throws {
        for qos: Int32 in [3, 4, 255, -1] {
            #expect(QoS(rawValue: qos) == nil)
        }
        let message = try Message("a/b").build()
        defer { weida_mqtt_message_drop(message) }
        #expect(weida_mqtt_message_set_qos(message, 3) == -WEIDA_MQTT_EINVAL)
    }

    @Test func aSubscriptionCarriesTheFourOptionsOf3831() throws {
        let subscription = Subscription(
            "room/+/temperature", qos: .exactlyOnce, noLocal: true, retainAsPublished: true,
            retainHandling: .doNotSend)
        weida_mqtt_subscription_drop(try subscription.build())
        #expect(try !subscription.isShared)
    }

    @Test func retainHandlingThreeIsAProtocolErrorAndNotAValue() throws {
        // "It is a Protocol Error to send a Retain Handling of 3" (3.8.3.1).
        #expect(RetainHandling(rawValue: 3) == nil)
        let subscription = try Subscription("a/+", qos: .atLeastOnce).build()
        defer { weida_mqtt_subscription_drop(subscription) }
        #expect(weida_mqtt_subscription_set_retain_handling(subscription, 3) == -WEIDA_MQTT_EINVAL)
    }

    @Test func aSharePrefixMakesASubscriptionShared() async throws {
        #expect(try Subscription(sharePrefix + "group/room/+", qos: .atLeastOnce).isShared)
        #expect(try !Subscription("room/+", qos: .atLeastOnce).isShared)
        #expect(try splitShared(sharePrefix + "group/room/+") == Shared(name: "group", filter: "room/+"))
        #expect(try splitShared("room/+") == nil)
        #expect(await mqttError { try splitShared(sharePrefix + "g") }?.kind == .invalidTopic)
    }

    @Test func theSpecificationsOwnWorkedExamplesMatch() throws {
        // `#` matches the parent level as well as everything below it; an
        // empty level is a level; `/finance` matches `+/+` and `/+` but not
        // `+`.
        #expect(try matches("sport/tennis/player1/#", "sport/tennis/player1"))
        #expect(try matches("sport/tennis/player1/#", "sport/tennis/player1/ranking"))
        #expect(try matches("sport/#", "sport"))
        #expect(try matches("sport/+", "sport/"))
        #expect(try !matches("sport/+", "sport"))
        #expect(try !matches("sport/tennis/+", "sport/tennis/player1/ranking"))
        #expect(try matches("+/+", "/finance"))
        #expect(try matches("/+", "/finance"))
        #expect(try !matches("+", "/finance"))
    }

    @Test func aLeadingWildcardNeverMatchesADollarTopic() throws {
        // [MQTT-4.7.2-1], about the filter's first character.
        #expect(try !matches("#", "$SYS/broker/uptime"))
        #expect(try !matches("+/broker/uptime", "$SYS/broker/uptime"))
        #expect(try matches("$SYS/#", "$SYS/broker/uptime"))
        #expect(try matches("$SYS/+/uptime", "$SYS/broker/uptime"))
        #expect(try matches("#", "SYS/broker/uptime"))
    }

    @Test func aSharedFilterMatchesOnItsFilterAlone() throws {
        // "Neither $share nor the ShareName is considered when matching."
        #expect(try matches("$share/g/sport/+", "sport/tennis"))
        #expect(try !matches("$share/g/sport/+", "other/tennis"))
    }

    @Test func theGrammarOf471() async throws {
        for legal in ["sport", "sport/tennis/#", "sport/+/player1", "+", "#", "/", "$SYS/#"] {
            try checkTopicFilter(legal)
        }
        for illegal in ["sport/tennis#", "sport/#/ranking", "sp+rt", "", "$share/g"] {
            #expect(await mqttError { try checkTopicFilter(illegal) }?.kind == .invalidTopic, "\(illegal)")
        }
    }

    @Test func aTopicNameIsNotAPattern() async throws {
        try checkTopicName("room/12/temperature")
        try checkTopicName("$SYS/broker/uptime")
        for illegal in ["room/+", "room/#", ""] {
            #expect(await mqttError { try checkTopicName(illegal) }?.kind == .invalidTopic, "\(illegal)")
        }
        // A zero-length name is legal with an established Topic Alias.
        try checkTopicName("", allowEmpty: true)
    }

    @Test func aNulByteIsRefusedNotTruncated() async throws {
        let filter = try #require(await mqttError { try matches("a\0b", "a") })
        #expect(filter.kind == .invalidArgument && filter.message.contains("filter"))
        let topic = try #require(await mqttError { try Message("a\0b").build() })
        #expect(topic.kind == .invalidArgument && topic.message.contains("topic"))
        let property = await mqttError { try Message("a", userProperties: [UserProperty("k", "v\0")]).build() }
        #expect(property?.kind == .invalidArgument)
        let client = try #require(await mqttError { try ConnectOptions("a\0b").validate() })
        #expect(client.kind == .invalidArgument && client.message.contains("client ID"))
    }

    @Test func aNegativeDurationIsRefusedNamingIt() async throws {
        let expiry = try #require(await mqttError { try Message("t", messageExpiry: .seconds(-1)).build() })
        #expect(expiry.kind == .invalidArgument && expiry.message.contains("messageExpiry"))
        let will = ConnectOptions("c", will: Will("status/c", delay: .seconds(-1)))
        let delay = try #require(await mqttError { try will.validate() })
        #expect(delay.kind == .invalidArgument && delay.message.contains("delay"))
    }

    @Test func aCompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted() {
        let cases: [(Completion, String, Bool, Bool)] = [
            (Completion(.sent), "Completion(sent)", true, false),
            (Completion(.acknowledged, reasonCode: 0x10), "Completion(acknowledged, 0x10)", true, false),
            (Completion(.complete, reasonCode: 0x00), "Completion(complete, 0x00)", true, false),
            (Completion(.refused, reasonCode: 0x87), "Completion(refused, 0x87)", false, true),
        ]
        for (completion, text, accepted, isError) in cases {
            #expect(completion.description == text)
            #expect(completion.accepted == accepted)
            #expect(completion.isError == isError)
        }
        #expect(Completion(library: WEIDA_MQTT_COMPLETION_SENT, reason: -1) == Completion(.sent))
    }

    @Test func theConstantsAreTheHeaders() {
        #expect(normalDisconnection == 0x00 && disconnectWithWillMessage == 0x04)
        #expect(defaultReceiveMaximum == 65_535 && defaultTopicAliasMaximum == 0)
        #expect(maxTopicBytes == 65_535 && sharePrefix == "$share/")
        #expect(maxKeepAlive == .seconds(65_535))
        #expect(MQTTError.disconnectKinds[Int32(normalDisconnection)] == .normalDisconnection)
        #expect(MQTTError.disconnectKinds[Int32(disconnectWithWillMessage)] == .disconnectWithWillMessage)
    }
}

@Suite struct OptionTests {
    @Test func theDefaultsAreTheProtocolsAndAccepted() throws {
        let options = ConnectOptions()
        #expect(options.clientID == "" && options.cleanStart && options.keepAlive == .seconds(60))
        #expect(options.sessionExpiry == nil && options.will == nil && options.tls == nil)
        #expect(!options.requestResponseInformation && options.requestProblemInformation)
        #expect(options.userProperties.isEmpty)
        try options.validate()
    }

    @Test func everyOptionIsOneTheLibraryTakes() throws {
        let options = ConnectOptions(
            "c", cleanStart: false, keepAlive: .milliseconds(30_500), sessionExpiry: .seconds(300),
            userName: "alice", password: Data("secret"),
            will: Will(
                "status/c", Data("gone"), qos: .atLeastOnce, retain: true, delay: .seconds(5),
                messageExpiry: .seconds(60), contentType: "text/plain", responseTopic: "status/ack",
                correlationData: Data("w")),
            userProperties: [UserProperty("a", "1"), UserProperty("a", "2")], receiveMaximum: 7,
            maximumPacketSize: 1 << 20, topicAliasMaximum: 4, maxSubscriptionIDs: 16, incomingQueue: 128,
            connectTimeout: .seconds(3), pingTimeout: .seconds(2), writeTimeout: .seconds(4),
            requestResponseInformation: true, requestProblemInformation: false, authenticationMethod: "SCRAM",
            authenticationData: Data("first"), tls: TLS(anchorsPEM: [anchor], serverName: "localhost"),
            maxUserProperties: 8, incomingQueueBytes: 1 << 20, maxInflight: 10, maxInflightBytes: 1 << 20,
            maxAliasBytes: 4096, maxAddresses: 2)
        try options.validate()
    }

    @Test func aValueTheLibraryCannotUseIsRefused() async throws {
        let refused = [
            ConnectOptions(receiveMaximum: 0),
            ConnectOptions(maximumPacketSize: .max),
            ConnectOptions(keepAlive: maxKeepAlive + .seconds(1)),
        ]
        for options in refused {
            #expect(await mqttError { try options.validate() }?.kind == .configuration)
        }
        #expect(await mqttError { try ConnectOptions(maxInflight: 0).validate() }?.kind == .configuration)
    }

    @Test func aStringWithANulIsRefusedNotTruncated() async throws {
        let property = ConnectOptions(userProperties: [UserProperty("a\0", "b")])
        #expect(await mqttError { try property.validate() }?.kind == .invalidArgument)
        #expect(await mqttError { try ConnectOptions(userName: "a\0").validate() }?.kind == .invalidArgument)
    }

    @Test func anUnusableOptionIsRefusedWhereItIsChecked() async throws {
        // Authentication Data without an Authentication Method is a Protocol
        // Error ([MQTT-3.1.2-33]), refused naming the option.
        let failure = try #require(await mqttError { try ConnectOptions("c", authenticationData: Data("x")).validate() })
        #expect(failure.kind == .configuration && failure.message.lowercased().contains("authentication"))
    }

    @Test func aWillTopicIsATopicName() async throws {
        // [MQTT-3.1.3-10]: no wildcards, never zero-length; no alias exists
        // before the CONNACK.
        for illegal in ["status/+", "status/#", ""] {
            let kind = await mqttError { try ConnectOptions("c", will: Will(illegal, Data("gone"))).validate() }?.kind
            #expect(kind == .invalidTopic || kind == .configuration, "\(illegal)")
        }
        try ConnectOptions("c", will: Will("status/c")).validate()
    }

    @Test func keepAliveZeroIsLegalAndMeansOff() throws {
        // 3.1.2.10: zero disables the mechanism, and with it the server's
        // liveness detection.
        try ConnectOptions("c", keepAlive: .zero).validate()
    }

    @Test func aNegativeIntervalIsRefusedNamingIt() async throws {
        let options: [(String, ConnectOptions)] = [
            ("keepAlive", ConnectOptions(keepAlive: .seconds(-1))),
            ("sessionExpiry", ConnectOptions(sessionExpiry: .seconds(-1))),
            ("connectTimeout", ConnectOptions(connectTimeout: .seconds(-1))),
            ("pingTimeout", ConnectOptions(pingTimeout: .seconds(-1))),
            ("writeTimeout", ConnectOptions(writeTimeout: .seconds(-1))),
        ]
        for (name, refused) in options {
            let failure = await mqttError { try refused.validate() }
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name)")
        }
    }

    @Test func aTrustAnchorIsEnoughToBuildTheOptions() throws {
        try ConnectOptions("c", tls: TLS(anchorsPEM: [anchor], serverName: "localhost")).validate()
    }

    @Test func anchorsArePEMCertificatesOrBoth() throws {
        let certificate = try anchorCertificate()
        for tls in [
            TLS(anchorsPEM: [anchor + anchor]),
            TLS(anchorsPEM: [anchor, anchor]),
            TLS(anchors: [certificate]),
            TLS(anchors: [certificate], anchorsPEM: [anchor]),
        ] {
            try ConnectOptions(tls: tls).validate()
        }
    }

    @Test func verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt() async {
        // It could only fail every handshake.
        #expect(await mqttError { try ConnectOptions("c", tls: TLS()).validate() }?.kind == .configuration)
    }

    @Test func notVerifyingNeedsNoAnchor() throws {
        try ConnectOptions("c", tls: TLS(verify: false)).validate()
    }

    @Test func textThatIsNotPEMIsRefused() async {
        let bad = Data("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")
        #expect(await mqttError { try ConnectOptions("c", tls: TLS(anchorsPEM: [bad])).validate() }?.kind == .configuration)
    }

    @Test func aServerNameThatIsNeitherADNSNameNorAnAddressIsRefused() async {
        let tls = TLS(anchorsPEM: [anchor], serverName: "not a name!")
        #expect(await mqttError { try ConnectOptions("c", tls: tls).validate() }?.kind == .configuration)
    }

    @Test func theShapeOfAnIdentityIsChecked() async throws {
        // A chain whose key is no key, and no certificate at all.
        let notAKey = TLS(anchorsPEM: [anchor], identity: .pem(certificates: anchor, privateKey: Data("k")))
        #expect(await mqttError { try ConnectOptions(tls: notAKey).validate() }?.kind == .configuration)
        let key = try #require(SecKeyCreateRandomKey(
            [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeySizeInBits: 256] as CFDictionary, nil))
        let none = TLS(anchorsPEM: [anchor], identity: .certificates([], privateKey: key))
        #expect(await mqttError { try ConnectOptions(tls: none).validate() }?.kind == .invalidArgument)
    }
}

@Suite struct SessionTests {
    @Test func aFreshSessionIsEmpty() throws {
        let session = try Session("c")
        defer { session.close() }
        #expect(try session.clientID == "c")
        #expect(try session.inFlight == 0 && session.awaitingPubrel == 0 && session.isEmpty)
        #expect(try session.subscriptions.isEmpty)
        #expect(try session.matching("a/b").isEmpty)
    }

    @Test func theLimitsComeFromTheOptions() throws {
        let session = try Session("c", options: ConnectOptions("c", receiveMaximum: 7))
        defer { session.close() }
        #expect(try session.receiveMaximum == 7)
        #expect(try session.sendQuota == 7, "until a CONNACK declares the server's own")
    }

    @Test func theDefaultsAreTheLibrarysLimits() throws {
        let session = try Session("c")
        defer { session.close() }
        #expect(try session.receiveMaximum > 0)
        #expect(try session.sendQuota == session.receiveMaximum, "nothing is in flight")
    }

    @Test func unusableLimitsAreRefusedBySessionToo() async {
        #expect(await mqttError { try Session("c", options: ConnectOptions(maximumPacketSize: .max)) }?.kind == .configuration)
        #expect(await mqttError { try Session("a\0b") }?.kind == .invalidArgument)
    }

    @Test func aSessionCanBeCleared() throws {
        let session = try Session("c")
        defer { session.close() }
        try session.clear()
    }

    @Test func aClosedSessionIsRefusedWithClosed() async throws {
        let session = try Session("c")
        session.close()
        #expect(await mqttError { try session.inFlight }?.kind == .closed)
        #expect(await mqttError { try session.clientID }?.kind == .closed)
        #expect(await mqttError { try session.clear() }?.kind == .closed)
        #expect(await mqttError { try session.subscriptions }?.kind == .closed)
        #expect(session.description == "Session(closed)")
        session.close()
    }

    @Test func theDescriptionNamesTheSession() throws {
        let session = try Session("c")
        defer { session.close() }
        #expect(session.description == "Session(clientID: \"c\", inFlight: 0)")
    }
}

@Suite struct ContextTests {
    @Test func theAmbientReactorIsAbsent() async {
        // libweida_mqtt owns its reactor and has no constructor that joins an
        // ambient one.
        let failure = await mqttError { try Context.current() }
        #expect(failure?.kind == .runtime && failure?.message.isEmpty == false)
    }

    @Test func aContextOwnsAReactor() throws {
        for threads in [1, nil] {
            let context = try Context(workerThreads: threads)
            #expect(context.description == "Context()")
            context.close()
            context.close()
        }
    }

    @Test func theWorkerThreadsAreAtLeastOne() async {
        #expect(await mqttError { try Context(workerThreads: 0) }?.kind == .invalidArgument)
        #expect(await mqttError { try Context(workerThreads: -1) }?.kind == .invalidArgument)
    }

    @Test func aConnectRefusesWhatItCannotSendBeforeItStarts() async throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let unusable = ConnectOptions(authenticationData: Data("x"))
        #expect(await mqttError { try await context.connect("127.0.0.1:1883", options: unusable) }?.kind == .configuration)
        #expect(await mqttError { try await context.connect("127.0.0.1:1883\0") }?.kind == .invalidArgument)
    }

    @Test func aClosedContextRefusesAConnectWithClosed() async throws {
        let context = try Context(workerThreads: 1)
        context.close()
        #expect(await mqttError { try await context.connect("127.0.0.1:1883") }?.kind == .closed)
    }

    @Test func anAuthenticatorServesOneConnectAndAFailedOneClosesIt() async throws {
        let closed = try Context(workerThreads: 1)
        closed.close()
        let authenticator = try Authenticator()
        #expect(await mqttError { try await closed.connect("127.0.0.1:1883", authenticator: authenticator) }?.kind == .closed)
        // The failed connect closed the authenticator: its loop has nothing
        // to serve and ends at once.
        for try await request in authenticator.requests() {
            Issue.record("a closed authenticator served \(request)")
        }
        let open = try Context(workerThreads: 1)
        defer { open.close() }
        let again = await mqttError { try await open.connect("127.0.0.1:1883", authenticator: authenticator) }
        #expect(again?.kind == .invalidArgument, "an authenticator a second time")
        #expect(await mqttError { try Authenticator(bound: .seconds(-1)) }?.kind == .invalidArgument)
    }

    @Test func theLibraryIsTheVersionWeidaReports() {
        // One archive serves every target of the package.
        #expect(!version.isEmpty)
        #expect(version == String(cString: weida_version()))
    }
}
