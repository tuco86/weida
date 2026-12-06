// The unit tier: the 14 variants of the Rust Error as kinds and the mapping
// from what the library recorded, fields, methods, statuses, versions and
// URLs, the options and TLS terms, contexts, closed handles, and what the
// library refuses in a request's op before it dials or in a bind before it
// binds (the Python package's tests/unit/). No socket, no file.

import CWeida
import Foundation
import Security
import Testing
import WeidaCore
import WeidaTestSupport

@testable import WeidaHTTP

/// The kinds of the Rust Error's variants, by the Python class name, in the
/// library's code order (docs/c/http.md: codes 1 to 14).
let variants = [
    "Io", "Runtime", "DecodeError", "EncodeError", "Tls", "Timeout", "ProtocolError", "Reset", "GoingAway",
    "ConnectionClosed", "TooLarge", "Unsupported", "Configuration", "InvalidUrl",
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

/// Where nothing is ever dialled: every request a unit test makes is
/// refused by its op first.
let nowhere = "http://127.0.0.1:9/"

/// A client on a reactor of one thread.
func newClient() throws -> Client {
    try Client(context: Context(workerThreads: 1))
}

@Suite struct ErrorTests {
    @Test func theFamilyIsThe14VariantsAndTheABICodes() {
        let names = Set(HTTPError.Kind.allCases.map(\.rawValue))
        #expect(names == Set(variants).union(abi).union(["HttpError"]), "Python's 18 classes and the base")
        #expect(HTTPError.Kind.allCases.count == 19)
        // Every kind the mapping answers is one of the family, and every one
        // of the family but the base is answered for some code.
        #expect(Set(HTTPError.kinds.values.map(\.rawValue)) == names.subtracting(["HttpError"]))
    }

    @Test func theCodesAreTheLibrarysInDeclarationOrder() {
        for (i, name) in variants.enumerated() {
            let code = HTTPError.Code(rawValue: Int32(i + 1))
            #expect(HTTPError(code: code, message: "").kind.rawValue == name, "code \(i + 1)")
        }
    }

    @Test func everyCodeIsTheHeadersCodeWithItsDescription() {
        #expect(HTTPError.Code.allCases.count == 19, "the 14 library codes and the 5 of the ABI")
        #expect(Set(HTTPError.Code.allCases).count == 19)
        for code in HTTPError.Code.allCases {
            #expect(code.description != "unknown error", "\(code.rawValue)")
            #expect(HTTPError(code: code, message: "").message == code.description)
        }
        #expect(HTTPError.Code.invalidURL.rawValue == 14 && HTTPError.Code.panic.rawValue == 104)
        #expect(HTTPError.Code(rawValue: 9999).description == "unknown error")
    }

    @Test func anErrorCarriesItsCodeKindAndMessage() {
        let failure = HTTPError(code: .invalidURL, message: "why")
        #expect(failure.kind == .invalidURL && failure.kind.rawValue == "InvalidUrl", "Python's errno")
        #expect(failure.message == "why" && failure.description == "weida_http: why")
        #expect(failure.condition == nil && failure.osCode == nil && failure.reasonCode == nil && failure.max == nil)
        #expect(failure == HTTPError(code: .invalidURL, message: "why"))
        #expect(failure != HTTPError(code: .invalidURL, message: "else"))
    }

    @Test func aCallersOwnWaitGivingUpIsATimeout() {
        // EAGAIN is not the library's Timeout (a step that ran out) but
        // means the same to the caller of a blocking call; a Swift caller's
        // own wait ends with CancellationError instead and never sees it.
        #expect(HTTPError(code: .again, message: "").kind == .timeout)
        #expect(HTTPError(code: .timeout, message: "").kind == .timeout)
        #expect(HTTPError(code: .again, message: "") != HTTPError(code: .timeout, message: ""), "two codes, one kind")
        #expect(HTTPError(code: .intr, message: "").kind == .interrupted)
        #expect(HTTPError(code: .inval, message: "").kind == .invalidArgument)
        #expect(HTTPError(code: .closed, message: "").kind == .closed)
        #expect(HTTPError(code: .panic, message: "").kind == .panic)
    }

    @Test func aCodeTheHeaderDoesNotHaveIsTheBase() {
        let failure = HTTPError(code: HTTPError.Code(rawValue: 77), message: "unheard of")
        #expect(failure.kind == .httpError && failure.code.rawValue == 77 && failure.message == "unheard of")
    }

    @Test func anIoFailureKeepsTheOSError() {
        #expect(HTTPError(code: .io, message: "refused", osCode: 61).osCode == 61)
        #expect(HTTPError(code: .io, message: "refused").osCode == nil, "0 is none")
        #expect(HTTPError(code: .timeout, message: "late", osCode: 61).osCode == nil)
    }

    @Test func aResetKeepsTheCodeAndATooLargeTheCap() {
        let reset = HTTPError(code: .reset, message: "", reason: 8)
        #expect(reset.kind == .reset && reset.reasonCode == 8 && reset.max == nil)
        // 0 is a reset code of its own (HTTP/2's NO_ERROR), not none.
        #expect(HTTPError(code: .reset, message: "").reasonCode == 0)
        let large = HTTPError(code: .tooLarge, message: "", reason: 3, max: 4)
        #expect(large.kind == .tooLarge && large.max == 4 && large.reasonCode == nil)
        let other = HTTPError(code: .decode, message: "", reason: 3, max: 4)
        #expect(other.max == nil && other.reasonCode == nil, "a cap or a reset code on a failure that is neither")
    }

    @Test func theConditionIsKept() {
        #expect(HTTPError(code: .timeout, message: "slow", condition: "the TCP connect").condition == "the TCP connect")
    }

    @Test func aURLTheLibraryRefusesNamesTheRule() async throws {
        let failure = try #require(await httpError { try HTTPURL("ftp://example.test/") })
        #expect(failure.kind == .invalidURL && failure.message.contains("ftp"))
    }

    @Test func anABICodeIsNotConfusedWithAnEarlierFailure() async throws {
        // An earlier failure leaves a record on the thread; the ABI's own
        // codes must not read it, whether the library returned them or the
        // Swift side.
        _ = try? HTTPURL("ftp://example.test/")
        let client = try newClient()
        client.close()
        let closed = try #require(await httpError { try await client.request(.get, "http://127.0.0.1:1/") })
        #expect(closed.kind == .closed && !closed.message.contains("ftp"))
        _ = try? HTTPURL("ftp://example.test/")
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        let invalid = try #require(await httpError { try await server.bindTCP("localhost:80") })
        #expect(invalid.kind == .invalidArgument && !invalid.message.contains("ftp"))
        #expect(Lib.inval("").message == HTTPError.Code.inval.description, "a Swift failure without a text")
    }
}

@Suite struct FieldTests {
    @Test func namesAreCaseInsensitiveAndKeptLowercased() throws {
        var fields = Fields()
        try fields.add("Content-Type", "text/plain")
        #expect(fields["CONTENT-type"] == "text/plain" && fields.contains("content-TYPE"))
        #expect(fields.fields == [Field(name: "content-type", rawValue: Data("text/plain"), isSensitive: false)])
    }

    @Test func aNameMayRepeatAndOrderIsKept() throws {
        let fields = try Fields(["set-cookie": "a=1", "accept": "*/*", "Set-Cookie": "b=2"])
        #expect(fields["set-cookie"] == "a=1", "the first value")
        #expect(fields.values("SET-COOKIE") == ["a=1", "b=2"])
        #expect(fields.map(\.name) == ["set-cookie", "accept", "set-cookie"] && fields.count == 3)
    }

    @Test func aMissingName() throws {
        let fields = try Fields(["a": "1"])
        #expect(fields["b"] == nil && fields.values("b").isEmpty && !fields.contains("b"))
        let none = Fields()
        #expect(none.isEmpty && none.count == 0 && none["a"] == nil && none.fields.isEmpty)
    }

    @Test func setReplacesEveryValueOfTheName() throws {
        var fields = try Fields(["a": "1", "b": "x", "A": "2"])
        try fields.set("a", "3")
        #expect(fields.values("a") == ["3"] && fields["b"] == "x")
        #expect(fields.map(\.name) == ["b", "a"], "after the others")
    }

    @Test func removeSaysWhetherThereWasOne() throws {
        var fields = try Fields(["a": "1"])
        let first = fields.remove("A")
        let second = fields.remove("a")
        #expect(first && !second && fields.isEmpty)
    }

    @Test func pairsAndACopyConvert() throws {
        let pairs = try Fields([("a", "1"), ("a", "2")])
        #expect(pairs.values("a") == ["1", "2"])
        let original = try Fields(["a": "1"])
        var copy = original
        try copy.add("b", "2")
        #expect(original.count == 1 && copy.count == 2, "a copy is a value of its own")
        #expect(original == (try Fields(["A": "1"])))
        #expect(original != (try Fields(["a": "2"])))
        #expect(Fields() == (try Fields([(String, String)]())))
    }

    @Test func valuesAreOctetsReadAsISO88591() async throws {
        var fields = Fields()
        try fields.add("x", "caf\u{E9}")
        try fields.add("y", Data([0xFF, 0xFE]))
        #expect(fields.fields[0].rawValue == Data([0x63, 0x61, 0x66, 0xE9]), "é is one octet")
        #expect(fields["x"] == "caf\u{E9}")
        #expect(fields["y"] == "\u{FF}\u{FE}" && fields.fields[1].rawValue == Data([0xFF, 0xFE]))
        let failure = await httpError { try fields.add("z", "\u{20AC}") }
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("ISO-8859-1") == true)
        #expect(fields.count == 2)
    }

    @Test func theLibraryJudgesWhatTheWireCannotCarry() async throws {
        var fields = Fields()
        for (name, value) in [("bad name", "x"), ("", "x"), ("a", "line\r\nbreak"), ("a", " padded "), ("a", "nul\u{0}")] {
            let failure = await httpError { try fields.add(name, value) }
            #expect(failure?.kind == .encodeError, "\(name.debugDescription): \(value.debugDescription)")
        }
        #expect(fields.isEmpty, "a refused field is not added")
        #expect(await httpError { try fields.set("bad name", "x") }?.kind == .encodeError)
        #expect(await httpError { try Fields(["bad name": "x"]) }?.kind == .encodeError)
        let nul = await httpError { try fields.add("a\u{0}b", "x") }
        #expect(nul?.kind == .invalidArgument && nul?.message.contains("name") == true)
    }

    @Test func aSensitiveValueNeverPrints() throws {
        var fields = Fields()
        try fields.add("authorization", "Bearer secret", sensitive: true)
        try fields.add("accept", "*/*")
        let printed = fields.description
        #expect(!printed.contains("secret") && printed.contains("<redacted>") && printed.contains("*/*"))
        #expect(fields["authorization"] == "Bearer secret", "the value is there to send")
        #expect(fields.fields[0].isSensitive && !fields.fields[1].isSensitive)
    }
}

@Suite struct ValueTests {
    @Test func theNineMethodsAreTokens() throws {
        let nine: [HTTPMethod] = [.get, .head, .post, .put, .delete, .options, .patch, .trace, .connect]
        #expect(nine.map(\.rawValue) == ["GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE", "CONNECT"])
        for method in nine + ["PROPFIND", "get", "M-SEARCH"] {
            #expect(try HTTPMethod(token: method.rawValue) == method)
        }
    }

    @Test func aNonTokenIsRefusedAsTheLibraryRefusesIt() async {
        for bad in ["", "GE T", "GET\r\n", "G(T", "caf\u{E9}"] {
            #expect(await httpError { try HTTPMethod(token: bad) }?.kind == .encodeError, "\(bad.debugDescription)")
        }
    }

    @Test func theSixStatusesAreTheLibrarys() {
        let six: [Status] = [.ok, .noContent, .badRequest, .notFound, .internalServerError, .notImplemented]
        #expect(six.map(\.code) == [200, 204, 400, 404, 500, 501])
    }

    @Test func aStatusIsClassifiedByItsHundreds() {
        let cases: [(Status, Bool, Bool, Bool)] = [
            (100, true, false, false), (199, true, false, false), (200, false, true, false), (299, false, true, false),
            (301, false, false, true), (404, false, false, false), (999, false, false, false),
            // Outside 100 to 999 the library refuses to classify.
            (99, false, false, false), (1000, false, false, false), (-1, false, false, false),
        ]
        for (status, informational, success, redirection) in cases {
            #expect(
                status.isInformational == informational && status.isSuccess == success
                    && status.isRedirection == redirection, "\(status)")
        }
    }

    @Test func aStatusOutsideThreeDigitsIsRefused() async throws {
        for code in [0, 99, 1000, -1, 70000] {
            #expect(await httpError { try Status(code: code) }?.kind == .protocolError, "\(code)")
        }
        #expect(try Status(code: 204) == .noContent)
        // The literal is the caller's word, which the library judges where
        // it is used (a respond).
        #expect(Status(1000).code == 1000)
    }

    @Test func aVersionIsSpelledAsHttpxSpellsIt() {
        #expect(Version.allCases.map(\.description) == ["HTTP/1.1", "HTTP/2", "HTTP/3"])
    }

    @Test func theEnumerationsAreTheLibrarysConstants() throws {
        #expect(HTTPProtocol.allCases.map(\.library) == [0, 1, 2, 3])
        #expect(ClientAuth.allCases.map(\.library) == [0, 1, 2])
        #expect(try Version.allCases.map(\.self) == [0, 1, 2].map { try Version(library: $0) })
        #expect(scheme(0) == "http" && scheme(1) == "https")
    }

    @Test func theDefaultLimitsAreTheRustLibrarys() {
        // Limits::DEFAULT, asserted equal in the C crate.
        #expect(defaultMaxHeadBytes == 64 * 1024 && defaultMaxFields == 128)
        #expect(defaultMaxChunkLine == 1024 && defaultMaxFrameSize == 16384)
    }

    @Test func aURLReadsBackItsPartsWithTheSchemesDefaultPort() throws {
        let url = try HTTPURL("http://example.test/a/b?c=d#frag")
        #expect(url.scheme == "http" && url.host == "example.test" && url.port == 80)
        #expect(url.pathAndQuery == "/a/b?c=d" && url.authority == "example.test", "a fragment is dropped")
        let secure = try HTTPURL("https://example.test")
        #expect(secure.port == 443 && secure.pathAndQuery == "/")
    }

    @Test func aPortThatIsNotTheDefaultIsInTheAuthority() throws {
        let url = try HTTPURL("http://127.0.0.1:8080/x")
        #expect(url.port == 8080 && url.authority == "127.0.0.1:8080" && url.description == "http://127.0.0.1:8080/x")
    }

    @Test func anIPv6HostIsWithoutBracketsAndInBracketsInTheAuthority() throws {
        let url = try HTTPURL("https://[::1]:8443/")
        #expect(url.host == "::1" && url.authority == "[::1]:8443")
    }

    @Test func aURLTheClientCannotRequestIsRefusedNamingTheRule() async {
        for bad in ["ftp://example.test/", "http://user:pw@example.test/", "example.test", "http://exa mple.test/", ""] {
            let failure = await httpError { try HTTPURL(bad) }
            #expect(failure?.kind == .invalidURL && failure?.message.isEmpty == false, "\(bad.debugDescription)")
        }
        let nul = await httpError { try HTTPURL("http://a\u{0}b/") }
        #expect(nul?.kind == .invalidArgument && nul?.message.contains("NUL") == true)
    }

    @Test func aURLIsAHashableValue() throws {
        let a = try HTTPURL("http://example.test/")
        let b = try HTTPURL("http://example.test/")
        #expect(a == b && Set([a, b]).count == 1 && a.description == "http://example.test/")
    }

    @Test func anAddressIsWrittenAsABindTakesIt() {
        #expect(Address(host: "127.0.0.1", port: 80).description == "127.0.0.1:80")
        #expect(Address(host: "::1", port: 8443).description == "[::1]:8443")
    }
}

@Suite struct OptionTests {
    @Test func theDefaultsAreAccepted() throws {
        try ClientOptions().validate()
        try ServerOptions().validate()
    }

    @Test func everyClientSettingIsOneTheLibraryTakes() throws {
        try ClientOptions(
            tls: TLS(anchorsPEM: [anchor]), protocol: .http2, connectTimeout: .milliseconds(2500),
            idleTimeout: .seconds(30), maxIdlePerOrigin: 2, maxResolvedAddresses: 4, streamWindow: 65535,
            connectionWindow: 131070,
            limits: Limits(maxHeadBytes: 1 << 14, maxFields: 16, maxChunkLine: 256, maxFrameSize: 1 << 15)
        ).validate()
        // 0 is a value of its own for the idle connections: keep none.
        try ClientOptions(idleTimeout: .zero, maxIdlePerOrigin: 0).validate()
        for p in HTTPProtocol.allCases {
            try ClientOptions(protocol: p).validate()
        }
    }

    @Test func everyServerSettingIsOneTheLibraryTakes() throws {
        try ServerOptions(
            maxConnections: 10, acceptQueue: 2, maxConcurrentStreams: 50, headerTimeout: .milliseconds(1500),
            idleTimeout: .seconds(20), closeTimeout: .milliseconds(500), streamWindow: 65535,
            connectionWindow: 131070, limits: Limits(maxFields: 16)
        ).validate()
        try ServerOptions(headerTimeout: .zero, idleTimeout: .zero, closeTimeout: .zero).validate()
    }

    @Test func theLibraryRefusesClientOptionsThatCannotWorkNamingTheOption() async {
        let cases: [(String, ClientOptions)] = [
            ("stream_window", ClientOptions(streamWindow: 1 << 31)),
            ("connection_window", ClientOptions(connectionWindow: .max)),
            ("max_resolved_addresses", ClientOptions(maxResolvedAddresses: 0)),
        ]
        for (name, options) in cases {
            let failure = await httpError { try options.validate() }
            #expect(failure?.kind == .configuration && failure?.message.contains(name) == true, "\(name)")
        }
    }

    @Test func theLibraryRefusesServerOptionsThatCannotWorkNamingTheOption() async {
        let cases: [(String, ServerOptions)] = [
            ("stream_window", ServerOptions(streamWindow: 1 << 31)),
            ("connection_window", ServerOptions(connectionWindow: 1 << 31)),
            ("max_connections", ServerOptions(maxConnections: 0)),
            ("accept_queue", ServerOptions(acceptQueue: 0)),
        ]
        for (name, options) in cases {
            let failure = await httpError { try options.validate() }
            #expect(failure?.kind == .configuration && failure?.message.contains(name) == true, "\(name)")
        }
    }

    @Test func theLimitsAreValidatedWithTheOptions() async throws {
        #expect(await httpError { try ClientOptions(limits: Limits(maxFrameSize: 100)).validate() }?.kind == .configuration)
        #expect(await httpError { try ServerOptions(limits: Limits(maxFrameSize: 1 << 24)).validate() }?.kind == .configuration)
        #expect(await httpError { try ClientOptions(limits: Limits(maxFields: 0)).validate() }?.kind == .configuration)
        for size: UInt32 in [16384, 1 << 24 - 1] {
            try ClientOptions(limits: Limits(maxFrameSize: size)).validate()
        }
    }

    @Test func aNegativeDurationIsRefusedNamingIt() async {
        let client = await httpError { try ClientOptions(connectTimeout: .seconds(-1)).validate() }
        #expect(client?.kind == .invalidArgument && client?.message.contains("connectTimeout") == true)
        let server = await httpError { try ServerOptions(closeTimeout: .milliseconds(-5)).validate() }
        #expect(server?.kind == .invalidArgument && server?.message.contains("closeTimeout") == true)
    }

    @Test func aClientAndAServerTakeOptions() async throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let client = await httpError { try Client(options: ClientOptions(streamWindow: 1 << 31), context: context) }
        #expect(client?.kind == .configuration)
        let server = await httpError { try Server(options: ServerOptions(streamWindow: 1 << 31), context: context) }
        #expect(server?.kind == .configuration)
        try Client(context: context).close()
        try Server(context: context).close()
    }

    @Test func verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt() async {
        // It could only fail every handshake.
        let failure = await httpError { try ClientOptions(tls: TLS()).validate() }
        #expect(failure?.kind == .tls && failure?.message.isEmpty == false)
    }

    @Test func notVerifyingNeedsNoAnchor() throws {
        try ClientOptions(tls: TLS(verify: false)).validate()
    }

    @Test func anchorsThatAreNotPEMAreRefusedWhenTheOptionsAreBuilt() async {
        let failure = await httpError { try ClientOptions(tls: TLS(anchorsPEM: [Data("this is not PEM")])).validate() }
        #expect(failure?.kind == .tls)
    }

    @Test func anchorsArePEMOrCertificates() throws {
        let certificate = try #require(try Lib.pemCertificates(anchor).first)
        try ClientOptions(tls: TLS(anchors: [certificate])).validate()
        try ClientOptions(tls: TLS(anchors: [certificate], anchorsPEM: [anchor, anchor])).validate()
    }

    @Test func theTermsHaveNoServerName() async {
        // The name the certificate must carry is the host of each URL.
        let failure = await httpError { try ClientOptions(tls: TLS(anchorsPEM: [anchor], serverName: "example.test")).validate() }
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("server name") == true)
    }

    @Test func theShapeOfAnIdentityIsChecked() async throws {
        let attributes: [CFString: Any] = [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeySizeInBits: 256]
        let key = try #require(SecKeyCreateRandomKey(attributes as CFDictionary, nil))
        let certificate = try #require(try Lib.pemCertificates(anchor).first)
        let noChain = TLSIdentity.certificates([], privateKey: key)
        let client = await httpError { try ClientOptions(tls: TLS(anchorsPEM: [anchor], identity: noChain)).validate() }
        #expect(client?.kind == .invalidArgument)
        let publicKey = try #require(SecKeyCopyPublicKey(key))
        let notPrivate = TLSIdentity.certificates([certificate], privateKey: publicKey)
        let wrongKey = await httpError { try ClientOptions(tls: TLS(anchorsPEM: [anchor], identity: notPrivate)).validate() }
        #expect(wrongKey?.kind == .invalidArgument)
        // A server's terms are refused before a bind starts.
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        for identity in [noChain, notPrivate] {
            #expect(await httpError { try await server.bindTLS("127.0.0.1:0", tls: ServerTLS(identity: identity)) }?.kind == .invalidArgument)
            #expect(await httpError { try await server.bindQUIC("127.0.0.1:0", tls: ServerTLS(identity: identity)) }?.kind == .invalidArgument)
        }
    }

    @Test func serverTermsThatAreNotPEMAreRefusedBeforeABindStarts() async throws {
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        let terms = [
            ServerTLS(identity: .pem(certificates: Data("not a chain"), privateKey: Data("not a key"))),
            ServerTLS(
                identity: nil,
                clientAnchorsPEM: [Data("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")]),
        ]
        for tls in terms {
            #expect(await httpError { try await server.bindTLS("127.0.0.1:0", tls: tls) }?.kind == .tls)
            #expect(await httpError { try await server.bindQUIC("127.0.0.1:0", tls: tls) }?.kind == .tls)
        }
    }
}

@Suite struct ContextTests {
    @Test func theAmbientReactorIsAbsent() async {
        // libweida_http owns its reactor and has no constructor that joins
        // an ambient one.
        let failure = await httpError { try Context.current() }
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
        #expect(await httpError { try Context(workerThreads: 0) }?.kind == .invalidArgument)
    }

    @Test func aClosedContextRefusesWithClosed() async throws {
        let context = try Context(workerThreads: 1)
        context.close()
        #expect(await httpError { try Client(context: context) }?.kind == .closed)
        #expect(await httpError { try Server(context: context) }?.kind == .closed)
    }

    @Test func aClientOutlivesItsContext() async throws {
        // What a context made holds the reactor (R13): closing the context
        // first leaves the client working.
        let context = try Context(workerThreads: 1)
        let client = try Client(context: context)
        defer { client.close() }
        context.close()
        #expect(await httpError { try await client.request(.get, "ftp://x/") }?.kind == .invalidURL)
    }

    @Test func theLibraryIsTheVersionWeidaReports() {
        // One archive serves every target of the package.
        #expect(!WeidaHTTP.version.isEmpty && WeidaHTTP.version == String(cString: weida_version()))
    }
}

@Suite struct RequestTests {
    @Test func aMethodThatIsNotATokenIsRefusedByTheRequest() async throws {
        let client = try newClient()
        defer { client.close() }
        #expect(await httpError { try await client.request("GE T", nowhere) }?.kind == .encodeError)
    }

    @Test func aURLTheClientCannotRequest() async throws {
        let client = try newClient()
        defer { client.close() }
        for url in ["ftp://127.0.0.1/", "127.0.0.1/", "http://user:pw@127.0.0.1/"] {
            #expect(await httpError { try await client.request(.get, url) }?.kind == .invalidURL, "\(url)")
        }
    }

    @Test func connectIsAMethodAndIsRefusedNamingTheFeature() async throws {
        let client = try newClient()
        defer { client.close() }
        let failure = await httpError { try await client.request(.connect, nowhere) }
        #expect(failure?.kind == .unsupported && failure?.condition == "CONNECT")
    }

    @Test func httpsNeedsTLSTermsOnTheOptions() async throws {
        let client = try newClient()
        defer { client.close() }
        #expect(await httpError { try await client.request(.get, "https://127.0.0.1:1/") }?.kind == .configuration)
    }

    @Test func aConnectionSpecificFieldIsRefused() async throws {
        let client = try newClient()
        defer { client.close() }
        let failure = await httpError { try await client.request(.get, nowhere, headers: Fields(("connection", "close"))) }
        #expect(failure?.kind == .configuration)
    }

    @Test func theClientServesOnAfterRefusals() async throws {
        let client = try newClient()
        defer { client.close() }
        for _ in 0..<2 {
            #expect(await httpError { try await client.request(.get, "ftp://x/") }?.kind == .invalidURL)
        }
    }

    @Test func aRefusedOpenIsRefusedAsARequestIs() async throws {
        let client = try newClient()
        defer { client.close() }
        #expect(await httpError { try await client.open(.put, "ftp://x/") }?.kind == .invalidURL)
    }

    @Test func aMethodAndAURLWithANulAreRefusedNotTruncated() async throws {
        let client = try newClient()
        defer { client.close() }
        let calls: [(String, () async throws -> Any)] = [
            ("the method", { try await client.request("GE\u{0}T", nowhere) }),
            ("the URL", { try await client.request(.get, nowhere + "\u{0}") }),
            ("the URL", { try await client.open(.get, nowhere + "\u{0}") }),
        ]
        for (argument, call) in calls {
            let failure = await httpError { try await call() }
            #expect(failure?.kind == .invalidArgument && failure?.message == "\(argument) holds a NUL byte")
        }
    }

    @Test func everyFormOfFieldsReachesTheLibrary() async throws {
        // Each of these reaches the library, which refuses the CONNECT.
        let client = try newClient()
        defer { client.close() }
        let forms: [Fields?] = [Fields(("a", "1")), Fields(("a", "1"), ("a", "2")), Fields(), nil]
        for headers in forms {
            let failure = await httpError { try await client.request(.connect, nowhere, headers: headers, body: Data()) }
            #expect(failure?.kind == .unsupported, "\(String(describing: headers))")
        }
    }

    @Test func anAddressThatIsNotIPAndPort() async throws {
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        for address in ["localhost:80", "127.0.0.1", "", "127.0.0.1:0\u{0}"] {
            #expect(await httpError { try await server.bindTCP(address) }?.kind == .invalidArgument, "\(address.debugDescription)")
        }
    }

    @Test func anAcceptOfACancelledTaskLosesNothing() async throws {
        // A task cancelled already tries once, finds nothing, and the next
        // accept starts afresh.
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        for _ in 0..<2 {
            let accept = Task {
                withUnsafeCurrentTask { $0?.cancel() }
                return try await server.accept()
            }
            await #expect(throws: CancellationError.self) { try await accept.value }
        }
    }

    @Test func aServerNobodyBoundShutsDownAtOnce() async throws {
        // B-395: an accept on such a server is not ended by the shutdown, so
        // this test takes none after it.
        let server = try Server(context: Context(workerThreads: 1))
        defer { server.close() }
        try await server.shutdown()
    }

    @Test func aClosedHandleRefusesWithClosedAndClosingTwiceIsFine() async throws {
        let server = try Server(context: Context(workerThreads: 1))
        server.close()
        server.close()
        #expect(await httpError { try await server.accept() }?.kind == .closed)
        #expect(await httpError { try await server.bindTCP("127.0.0.1:0") }?.kind == .closed)
        #expect(await httpError { try await server.shutdown() }?.kind == .closed)
        let client = try newClient()
        client.close()
        client.close()
        #expect(await httpError { try await client.request(.get, "http://127.0.0.1:1/") }?.kind == .closed)
        #expect(await httpError { try await client.open(.get, "http://127.0.0.1:1/") }?.kind == .closed)
    }

    @Test func aClientAndAServerCanShareOneContext() throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let client = try Client(context: context)
        defer { client.close() }
        let server = try Server(context: context)
        defer { server.close() }
        #expect(client.description == "Client()" && server.description == "Server()")
    }
}
