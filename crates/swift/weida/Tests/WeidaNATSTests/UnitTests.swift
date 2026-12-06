// The unit tier: the library's failures as kinds and the mapping from what
// the library recorded, the options and their credential forms, the TLS
// terms, the values and the subject functions, the signer's queue, and
// connects refused before they start (the Python package's tests/unit/). No
// socket, no file: a connect here is refused before it dials.

import CWeida
import Foundation
import Security
import Testing

@testable import WeidaNATS

/// The Python package's class names of the variants of weida_nats::Error,
/// in the library's order (codes 1 to 25).
let libraryKinds = [
    "Io", "Runtime", "Decode", "Encode", "Protocol", "Server", "AuthenticationRequired", "NonceMissing",
    "Signature", "TlsRequired", "TlsUnsupported", "Tls", "PayloadTooLarge", "ControlLineTooLong",
    "HeadersUnsupported", "NoResponders", "RequestTimeout", "StaleConnection", "HandshakeTimeout",
    "WriteTimeout", "ConnectionGone", "TooManySubscriptions", "TooManyPendingRequests", "InvalidSubject",
    "Configuration",
]

/// What the C ABI adds to the family: its own codes.
let abiKinds = ["InvalidArgument", "Closed", "Panic", "Interrupted"]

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
    @Test func theFamilyIsTheLibrarysEnumAndTheABICodes() {
        // One kind per variant of weida_nats::Error, in the library's order,
        // each the class of its name; the ABI's four; the base.
        #expect(libraryKinds.count == 25)
        for (index, name) in libraryKinds.enumerated() {
            let code = NATSError.Code(rawValue: Int32(index + 1))
            #expect(NATSError.kinds[code]?.rawValue == name, "code \(index + 1)")
        }
        let names = Set(NATSError.Kind.allCases.map(\.rawValue))
        #expect(names == Set(libraryKinds).union(abiKinds).union(["NatsError"]))
        #expect(NATSError.Kind.allCases.count == 30, "Python's 29 classes and the base")
        #expect(Set(NATSError.kinds.values).isSubset(of: NATSError.Kind.allCases))
    }

    @Test func theTwoFailuresOfRequestReplyAreDistinctKinds() {
        let noResponders = NATSError(code: .noResponders, message: "nobody")
        let timeout = NATSError(code: .requestTimeout, message: "the window closed")
        #expect(noResponders.kind == .noResponders && timeout.kind == .requestTimeout)
        #expect(noResponders.kind != timeout.kind && noResponders != timeout)
    }

    @Test func anErrorCarriesItsCodeKindMessageAndCause() {
        var failure = NATSError(code: .payloadTooLarge, message: "17 octets is above the bound")
        #expect(failure.kind == .payloadTooLarge && failure.kind.rawValue == "PayloadTooLarge", "Python's errno")
        #expect(failure.message == "17 octets is above the bound")
        #expect(failure.condition == nil && failure.max == nil && failure.osCode == nil && failure.cause == nil)
        #expect(failure.description == "weida_nats: 17 octets is above the bound")
        struct Locked: Error {}
        failure.cause = Locked()
        #expect(failure.cause is Locked)
        #expect(failure == NATSError(code: .payloadTooLarge, message: "17 octets is above the bound"), "equal but for the cause")
        #expect(NATSError(code: .io, message: "").message == NATSError.Code.io.description, "no text is the code's")
    }

    @Test func everyCodeIsTheHeadersCodeWithItsDescription() {
        #expect(NATSError.Code.allCases.count == 30, "the 25 library codes and the 5 of the ABI")
        #expect(Set(NATSError.Code.allCases).count == 30)
        for code in NATSError.Code.allCases {
            #expect(code.description != "unknown error", "\(code.rawValue)")
            #expect(NATSError.kinds[code] != nil, "\(code.rawValue)")
        }
        #expect(NATSError.Code.configuration.rawValue == 25 && NATSError.Code.panic.rawValue == 104)
        #expect(NATSError.Code(rawValue: 9999).description == "unknown error")
    }

    @Test func aCallersOwnWaitGivingUpIsARequestTimeout() {
        // EAGAIN is not the library's RequestTimeout (a window that closed)
        // but means the same to the caller of a receive; a Swift caller's
        // own wait ends with CancellationError instead and never sees it.
        #expect(NATSError(code: .again, message: "").kind == .requestTimeout)
    }

    @Test func theOtherABICodes() {
        // EINVAL is a caller's mistake: Python's InvalidArgument, a
        // ValueError there.
        let expected: [NATSError.Code: NATSError.Kind] = [
            .intr: .interrupted, .inval: .invalidArgument, .closed: .closed, .panic: .panic,
        ]
        for (code, kind) in expected {
            #expect(NATSError(code: code, message: "").kind == kind)
        }
    }

    @Test func aCodeThisPackageDoesNotKnowIsTheBase() {
        let failure = NATSError(code: NATSError.Code(rawValue: 4242), message: "from a newer library")
        #expect(failure.kind == .natsError && failure.code.rawValue == 4242 && failure.message == "from a newer library")
    }

    @Test func anIoFailureCarriesTheOSError() {
        #expect(NATSError(code: .io, message: "refused", osCode: 61).osCode == 61)
        #expect(NATSError(code: .tls, message: "refused", osCode: 61).osCode == nil, "an OS error on a failure that is no Io")
    }

    @Test func theBoundAndTheRuleAreFields() {
        #expect(NATSError(code: .payloadTooLarge, message: "too large", max: 16).max == 16)
        let invalid = NATSError(code: .invalidSubject, message: "bad", condition: "an empty token")
        #expect(invalid.condition == "an empty token" && invalid.max == nil)
    }

    @Test func aRefusedSubjectCarriesTheRuleItBroke() async {
        let failure = await natsError { try checkPublishSubject("a..b") }
        #expect(failure?.kind == .invalidSubject && failure?.code == .invalidSubject)
        #expect(failure?.message.isEmpty == false && failure?.condition?.isEmpty == false && failure?.max == nil)
    }

    @Test func theABICodesAreNotConfusedWithAnEarlierFailure() async throws {
        // An earlier failure leaves a record on the thread; the ABI's own
        // codes must not read it, whether the library returned them or the
        // Swift side.
        _ = try? checkPublishSubject("a..b")
        let signer = try Signer()
        signer.close()
        let closed = await natsError { try signer.setBound(.seconds(1)) }
        #expect(closed?.kind == .closed && closed?.condition == nil)
        // A failure the Swift side makes without a text is the code's.
        #expect(Lib.failure(code: WEIDA_NATS_EINVAL, message: nil).message == NATSError.Code.inval.description)
    }
}

@Suite struct OptionTests {
    /// The Python keyword of every property of ConnectOptions but `tls`,
    /// which is connect's own keyword there.
    static let keywords: [String: String] = [
        "name": "name", "verbose": "verbose", "pedantic": "pedantic", "headers": "headers",
        "noResponders": "no_responders", "echo": "echo", "requireTLS": "require_tls",
        "tlsServerName": "tls_server_name", "pingInterval": "ping_interval", "maxPingsOut": "max_pings_out",
        "inboxPrefix": "inbox_prefix", "maxSubscriptions": "max_subscriptions",
        "maxPendingRequests": "max_pending_requests", "subscriptionQueue": "subscription_queue",
        "maxQueuedBytes": "max_queued_bytes", "outgoingQueue": "outgoing_queue", "refusalQueue": "refusal_queue",
        "maxConnectURLs": "max_connect_urls", "maxHeaderEntries": "max_header_entries",
        "maxControlLine": "max_control_line", "maxInboundControlLine": "max_inbound_control_line",
        "maxInfoLine": "max_info_line", "maxInboundPayload": "max_inbound_payload",
        "handshakeTimeout": "handshake_timeout", "writeTimeout": "write_timeout",
        "maxResolvedAddresses": "max_resolved_addresses",
        "token": "token", "user": "user", "password": "password", "jwt": "jwt", "signer": "signer",
        "nkeySigner": "nkey_signer",
    ]

    @Test func thereAre32OptionsAndTLS() {
        #expect(Self.keywords.count == 32, "Python's connect has 32 keywords")
        #expect(Set(Self.keywords.values).count == 32)
        let properties = Mirror(reflecting: ConnectOptions()).children.compactMap(\.label)
        #expect(properties.count == 33)
        #expect(Set(properties) == Set(Self.keywords.keys).union(["tls"]))
    }

    @Test func theDefaultsAreAccepted() throws {
        try ConnectOptions().validate()
    }

    @Test func noRespondersNeedsHeaders() async throws {
        let failure = await natsError { try ConnectOptions(headers: false, noResponders: true).validate() }
        #expect(failure?.kind == .configuration && failure?.message.contains("no_responders") == true)
        // The default no_responders is on, so headers off alone is refused
        // too; turning both off is not.
        #expect(await natsError { try ConnectOptions(headers: false).validate() }?.kind == .configuration)
        try ConnectOptions(headers: false, noResponders: false).validate()
    }

    @Test func theLibrarysValidationHasTheLastWord() async throws {
        let refused: [(String, ConnectOptions)] = [
            ("a refusal queue above its maximum", ConnectOptions(refusalQueue: maxRefusalQueue + 1)),
            ("a subscription queue above 2^61 - 1", ConnectOptions(subscriptionQueue: 1 << 62)),
            ("an outgoing queue above 2^61 - 1", ConnectOptions(outgoingQueue: 1 << 62)),
            // A duration that rounds to no millisecond is the library's zero.
            ("a ping interval of less than half a millisecond", ConnectOptions(pingInterval: .microseconds(400))),
            ("a handshake timeout of less than half a millisecond", ConnectOptions(handshakeTimeout: .microseconds(1))),
            ("an inbox prefix that does not end in a dot", ConnectOptions(inboxPrefix: "_INBOX")),
            ("no pings out", ConnectOptions(maxPingsOut: 0)),
            ("no subscriptions", ConnectOptions(maxSubscriptions: 0)),
        ]
        for (name, options) in refused {
            #expect(await natsError { try options.validate() }?.kind == .configuration, "\(name)")
        }
        // 0 is a value of the two bounds that are preferences, not refusals.
        try ConnectOptions(maxConnectURLs: 0, maxHeaderEntries: 0).validate()
    }

    @Test func aNegativeDurationIsAConfigurationErrorNamingIt() async {
        let refused: [(String, ConnectOptions)] = [
            ("pingInterval", ConnectOptions(pingInterval: .seconds(-1))),
            ("handshakeTimeout", ConnectOptions(handshakeTimeout: .seconds(-1))),
            ("writeTimeout", ConnectOptions(writeTimeout: .milliseconds(-1))),
        ]
        for (name, options) in refused {
            let failure = await natsError { try options.validate() }
            #expect(failure?.kind == .configuration && failure?.message.contains(name) == true, "\(name)")
        }
    }

    @Test func aDurationIsWholeMillisecondsRoundedAndANegativeOneIsRefused() async throws {
        let expected: [(Duration, UInt64)] = [
            (.microseconds(400), 0), (.microseconds(600), 1), (.milliseconds(1500), 1500), (.seconds(3600), 3_600_000),
        ]
        for (duration, ms) in expected {
            #expect(try millis(duration, "the window") == ms, "\(duration)")
        }
        let failure = await natsError { try millis(.milliseconds(-1), "the window") }
        #expect(failure?.kind == .configuration && failure?.message.contains("window") == true)
    }

    @Test func aStringWithANulIsRefusedNotTruncated() async {
        let refused: [(String, ConnectOptions)] = [
            ("name", ConnectOptions(name: "a\0b")),
            ("inbox prefix", ConnectOptions(inboxPrefix: "_I\0.")),
            ("TLS server name", ConnectOptions(tlsServerName: "local\0host")),
            ("token", ConnectOptions(token: "s\0")),
            ("password", ConnectOptions(user: "u", password: "p\0")),
            ("JWT", ConnectOptions(jwt: "eyJ\0")),
        ]
        for (name, options) in refused {
            let failure = await natsError { try options.validate() }
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name)")
        }
    }

    @Test func everyOptionWithAValidValueBuilds() throws {
        let options = ConnectOptions(
            name: "unit", verbose: true, pedantic: true, headers: true, noResponders: true, echo: false,
            requireTLS: false, tlsServerName: "localhost", pingInterval: .seconds(30), maxPingsOut: 3,
            inboxPrefix: "_INBOX.unit.", maxSubscriptions: 10, maxPendingRequests: 10, subscriptionQueue: 8,
            maxQueuedBytes: 1024, outgoingQueue: 8, refusalQueue: 4, maxConnectURLs: 4, maxHeaderEntries: 4,
            maxControlLine: 4096, maxInboundControlLine: 4096, maxInfoLine: 4096, maxInboundPayload: 4096,
            handshakeTimeout: .seconds(5), writeTimeout: .seconds(5), maxResolvedAddresses: 2)
        try options.validate()
        let (kind, signer) = try options.credentialsKind()
        #expect(kind == WEIDA_NATS_CREDENTIALS_NONE && signer == nil)
        // Echo nil sends nothing (the server's default); true and false are
        // values.
        for echo in [nil, true, false] as [Bool?] {
            try ConnectOptions(echo: echo).validate()
        }
    }

    @Test func theCredentialFormIsTheOneGiven() throws {
        let signer = try Signer()
        defer { signer.close() }
        let forms: [(String, ConnectOptions, Int32, Signer?)] = [
            ("none is the default", ConnectOptions(), WEIDA_NATS_CREDENTIALS_NONE, nil),
            ("a token", ConnectOptions(token: "s3cret"), WEIDA_NATS_CREDENTIALS_TOKEN, nil),
            ("an empty token is a value", ConnectOptions(token: ""), WEIDA_NATS_CREDENTIALS_TOKEN, nil),
            ("a user and a password", ConnectOptions(user: "u", password: "p"), WEIDA_NATS_CREDENTIALS_USER_PASSWORD, nil),
            ("a JWT without a signer signs nothing", ConnectOptions(jwt: "eyJ"), WEIDA_NATS_CREDENTIALS_JWT, nil),
            ("a JWT with a signer signs the nonce", ConnectOptions(jwt: "eyJ", signer: signer), WEIDA_NATS_CREDENTIALS_JWT, signer),
            ("an NKey always signs", ConnectOptions(nkeySigner: signer), WEIDA_NATS_CREDENTIALS_NKEY, signer),
        ]
        for (name, options, kind, expected) in forms {
            let (got, made) = try options.credentialsKind()
            #expect(got == kind && made === expected, "\(name)")
        }
    }

    @Test func twoFormsAreAContradictionNotAnOrderOfFields() async throws {
        let signer = try Signer()
        defer { signer.close() }
        let refused: [(String, ConnectOptions)] = [
            ("a token and a user", ConnectOptions(token: "t", user: "u", password: "p")),
            ("a token and a JWT", ConnectOptions(token: "t", jwt: "eyJ")),
            ("a JWT and an NKey", ConnectOptions(jwt: "eyJ", nkeySigner: signer)),
            ("a password and an NKey", ConnectOptions(password: "p", nkeySigner: signer)),
        ]
        for (name, options) in refused {
            let failure = await natsError { try options.validate() }
            #expect(failure?.kind == .configuration && failure?.message.contains("one credential form") == true, "\(name)")
        }
    }

    @Test func aUserWithoutAPasswordIsRefused() async {
        let user = await natsError { try ConnectOptions(user: "u").validate() }
        #expect(user?.kind == .configuration && user?.message.contains("together") == true)
        #expect(await natsError { try ConnectOptions(password: "p").validate() }?.kind == .configuration)
    }

    @Test func aSignerWithoutAJWTIsRefused() async throws {
        let signer = try Signer()
        defer { signer.close() }
        let failure = await natsError { try ConnectOptions(signer: signer).validate() }
        #expect(failure?.kind == .configuration && failure?.message.contains("jwt") == true)
    }

    @Test func aConnectRefusesWhatItCannotSendBeforeItStarts() async throws {
        // Nothing listens on port 1, and nothing needs to: each is refused
        // before anything is dialled.
        let key = try #require(SecKeyCreateRandomKey(
            [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeySizeInBits: 256] as CFDictionary, nil))
        let refused: [(String, String, ConnectOptions, Int, NATSError.Kind)] = [
            ("no_responders without headers", "127.0.0.1", ConnectOptions(headers: false), 1, .configuration),
            ("an unbounded queue", "127.0.0.1", ConnectOptions(subscriptionQueue: 1 << 62), 1, .configuration),
            ("a negative worker count", "127.0.0.1", ConnectOptions(), -1, .configuration),
            ("no worker thread", "127.0.0.1", ConnectOptions(), 0, .runtime),
            ("a host with a NUL", "127.0.0.1\0", ConnectOptions(), 1, .invalidArgument),
            ("two credential forms", "127.0.0.1", ConnectOptions(token: "t", jwt: "j"), 1, .configuration),
            (
                "terms without a certificate", "127.0.0.1",
                ConnectOptions(tls: TLS(identity: .certificates([], privateKey: key), verify: false)), 1, .invalidArgument
            ),
        ]
        for (name, host, options, threads, kind) in refused {
            let failure = await natsError {
                try await Connection.connect(host, port: 1, options: options, workerThreads: threads)
            }
            #expect(failure?.kind == kind, "\(name)")
        }
        // A cancelled task does not hide the refusal: it precedes the wait.
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await Connection.connect("127.0.0.1", port: 1, options: ConnectOptions(headers: false))
        }
        #expect(await natsError { try await cancelled.value }?.kind == .configuration)
    }

    @Test func aRefusedConnectLeavesItsSignerUnclaimed() async throws {
        // A refusal before anything starts leaves the signer to the next
        // connect.
        let signer = try Signer()
        defer { signer.close() }
        let options = ConnectOptions(headers: false, nkeySigner: signer)
        #expect(await natsError { try await Connection.connect("127.0.0.1", port: 1, options: options) }?.kind == .configuration)
        let bad = Data("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")
        let terms = ConnectOptions(nkeySigner: signer, tls: TLS(anchorsPEM: [bad]))
        #expect(await natsError { try await Connection.connect("127.0.0.1", port: 1, options: terms) }?.kind == .configuration)
        try signer.claim()
        #expect(await natsError { try signer.claim() }?.kind == .invalidArgument, "a signer serves one connect")
    }

    @Test func theAmbientReactorIsAbsent() async {
        // libweida_nats owns its reactor and has no constructor that joins an
        // ambient one.
        let failure = await natsError { try Connection.connectCurrent() }
        #expect(failure?.kind == .runtime && failure?.message.contains("ambient") == true)
    }

    @Test func aReactorNeedsAWorkerThreadAndCloseWithItsLastUser() async throws {
        #expect(await natsError { try Reactor(workerThreads: 0) }?.kind == .runtime, "the library's refusal")
        let reactor = try Reactor(workerThreads: 1)
        #expect(reactor.acquire())
        reactor.release()
        #expect(!reactor.handle.isClosed, "one user is left")
        reactor.release()
        #expect(reactor.handle.isClosed && !reactor.acquire(), "the last user's release closes it")
    }
}

@Suite struct TLSTermsTests {
    @Test func aTrustAnchorIsEnoughToBuildTheTerms() throws {
        try ConnectOptions(tls: TLS(anchorsPEM: [anchor], serverName: "localhost")).validate()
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

    @Test func verifyingWithNoAnchorIsTheConnectsRefusal() throws {
        // The library builds the terms into a configuration in the connect
        // (docs/c/nats.md, "Decisions"), so the terms alone build; the
        // connect refuses them (TLSTests).
        try ConnectOptions(tls: TLS()).validate()
    }

    @Test func notVerifyingNeedsNoAnchor() throws {
        try ConnectOptions(tls: TLS(verify: false)).validate()
    }

    @Test func textThatIsNotPEMIsRefused() async {
        let bad = Data("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")
        #expect(await natsError { try ConnectOptions(tls: TLS(anchorsPEM: [bad])).validate() }?.kind == .configuration)
    }

    @Test func aServerNameThatIsNeitherADNSNameNorAnAddressIsRefused() async {
        let tls = TLS(anchorsPEM: [anchor], serverName: "not a name!")
        #expect(await natsError { try ConnectOptions(tls: tls).validate() }?.kind == .configuration)
    }

    @Test func theShapeOfAnIdentityIsChecked() async throws {
        // A chain whose key is no key, and no certificate at all.
        let notAKey = TLS(anchorsPEM: [anchor], identity: .pem(certificates: anchor, privateKey: Data("k")))
        #expect(await natsError { try ConnectOptions(tls: notAKey).validate() }?.kind == .configuration)
        let key = try #require(SecKeyCreateRandomKey(
            [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeySizeInBits: 256] as CFDictionary, nil))
        let none = TLS(anchorsPEM: [anchor], identity: .certificates([], privateKey: key))
        #expect(await natsError { try ConnectOptions(tls: none).validate() }?.kind == .invalidArgument)
    }
}

@Suite struct ValueTests {
    @Test func aHeaderBlockIsBuiltFromTheEntriesAndANulIsRefused() async throws {
        let entries = [Header("Link", "a"), Header("Link", "b")]
        let length = try withHeaders(entries, status: noResponders, statusDescription: "No Responders") { block in
            weida_nats_headers_len(block)
        }
        #expect(length == 2, "a repeated name is a second entry")
        #expect(try withHeaders(nil, status: nil, statusDescription: nil) { $0 } == nil, "no block for none")
        #expect(try withHeaders([], status: nil, statusDescription: nil) { $0 } != nil, "an empty block is a block")
        let refused: [(String, [Header])] = [("header name", [Header("a\0b", "x")]), ("header value", [Header("a", "x\0")])]
        for (name, headers) in refused {
            let failure = await natsError { try withHeaders(headers, status: nil, statusDescription: nil) { _ in } }
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name)")
        }
        // The status line has three digits: above 999 the library refuses it,
        // whether or not a 16-bit number holds it.
        for status in [1000, 70000] {
            let failure = await natsError { try withHeaders(nil, status: status, statusDescription: nil) { _ in } }
            #expect(failure?.kind == .invalidArgument, "\(status)")
        }
        try withHeaders(nil, status: 999, statusDescription: nil) { _ in }
    }

    @Test func aRefusalKindThePackageDoesNotKnowIsUnknown() {
        let expected: [Int32: RefusalKind] = [
            0: .permissionViolation, 1: .invalidSubject, 2: .subscriptionLimit, -1: .unknown, 99: .unknown,
        ]
        for (value, kind) in expected {
            #expect(RefusalKind(library: value) == kind, "\(value)")
        }
        #expect(RefusalKind.permissionViolation.description == "PERMISSION_VIOLATION")
        #expect(RefusalKind.unknown.description == "UNKNOWN")
    }

    @Test func aStateIsOneOfThree() {
        #expect(State.Kind.allCases.map(\.description) == ["connected", "closed", "failed"], "Python's names")
        #expect(State.Kind.allCases.map(\.rawValue) == [WEIDA_NATS_STATE_CONNECTED, WEIDA_NATS_STATE_CLOSED, WEIDA_NATS_STATE_FAILED])
    }

    @Test func matchesFollowsTheServersRule() async throws {
        let cases: [(String, String, Bool)] = [
            ("orders.*", "orders.created", true),
            ("orders.*", "orders.eu.created", false),
            ("orders.>", "orders.eu.created", true),
            ("orders.>", "orders", false),
            ("orders.created", "orders.created", true),
            ("orders.created", "orders.cancelled", false),
        ]
        for (pattern, subject, expected) in cases {
            #expect(try matches(pattern, subject) == expected, "\(pattern) and \(subject)")
        }
        let failure = await natsError { try matches("a\0", "a") }
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("pattern") == true)
    }

    @Test func aPublishSubjectHasNoWildcardAndNoEmptyToken() async throws {
        try checkPublishSubject("orders.created")
        for bad in ["", "a..b", "orders.*", "orders.>.created", "a b"] {
            #expect(await natsError { try checkPublishSubject(bad) }?.kind == .invalidSubject, "\(bad)")
        }
    }

    @Test func aSubscribeSubjectMayHaveWildcardsInTheirPlace() async throws {
        for good in ["orders.*", "orders.>", "*.created"] {
            try checkSubscribeSubject(good)
        }
        let failure = await natsError { try checkSubscribeSubject("orders.>.created") }
        #expect(failure?.kind == .invalidSubject && failure?.condition?.isEmpty == false, "a > that is not last")
    }

    @Test func aQueueGroupIsAName() async throws {
        try checkQueueGroup("builders")
        for bad in ["", "two words", "tab\there"] {
            #expect(await natsError { try checkQueueGroup(bad) }?.kind == .invalidSubject, "\(bad)")
        }
    }

    @Test func theModuleConstantsAreTheLibrarys() {
        #expect(noResponders == 503 && defaultPort == 4222 && inboxPrefix == "_INBOX.")
        #expect(subjectSeparator == "." && subjectMatchOne == "*" && subjectMatchMany == ">")
        #expect(defaultPingInterval == .seconds(120) && defaultHandshakeTimeout == .seconds(15))
        #expect(defaultWriteTimeout == .seconds(10) && maxRefusalQueue == 65536 && defaultMaxPingsOut == 2)
    }

    @Test func theLibraryIsTheVersionWeidaReports() {
        // One archive serves every target of the package.
        #expect(!version.isEmpty)
        #expect(version == String(cString: weida_version()))
    }
}

@Suite struct SignerTests {
    @Test func aSignerHasABoundAndAClosedOneIsRefused() async throws {
        let signer = try Signer(bound: .milliseconds(50))
        try signer.setBound(.seconds(1))
        #expect(await natsError { try signer.setBound(.seconds(-1)) }?.kind == .configuration)
        #expect(await natsError { try Signer(bound: .seconds(-1)) }?.kind == .configuration)
        #expect(signer.description == "Signer()")
        // A loop over a closed signer has nothing to serve and ends at once.
        signer.close()
        for try await request in signer.requests() {
            Issue.record("a closed signer served \(request)")
        }
        #expect(await natsError { try signer.setBound(.seconds(1)) }?.kind == .closed)
        signer.close()
    }
}
