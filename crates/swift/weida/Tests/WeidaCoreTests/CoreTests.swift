// The unit tier of WeidaCore: the ABI's shared codes, values, handles that
// never reach C, and the TLS terms built with libweida_mqtt's and
// libweida_http's builders in memory. No descriptor, file or socket.

import CryptoKit
import CWeida
import Foundation
import Security
import Testing
import WeidaCore

@Test func everyLibraryAnswersWithTheABIsOwnCodes() {
    let libraries: [(String, [Int32])] = [
        ("mqtt", [WEIDA_MQTT_EAGAIN, WEIDA_MQTT_EINTR, WEIDA_MQTT_EINVAL, WEIDA_MQTT_ECLOSED, WEIDA_MQTT_EPANIC]),
        ("nats", [WEIDA_NATS_EAGAIN, WEIDA_NATS_EINTR, WEIDA_NATS_EINVAL, WEIDA_NATS_ECLOSED, WEIDA_NATS_EPANIC]),
        ("amqp", [WEIDA_AMQP_EAGAIN, WEIDA_AMQP_EINTR, WEIDA_AMQP_EINVAL, WEIDA_AMQP_ECLOSED, WEIDA_AMQP_EPANIC]),
        ("nng", [WEIDA_NNG_EAGAIN, WEIDA_NNG_EINTR, WEIDA_NNG_EINVAL, WEIDA_NNG_ECLOSED, WEIDA_NNG_EPANIC]),
        ("zmq", [WEIDA_ZMQ_EAGAIN, WEIDA_ZMQ_EINTR, WEIDA_ZMQ_EINVAL, WEIDA_ZMQ_ECLOSED, WEIDA_ZMQ_EPANIC]),
        ("http", [WEIDA_HTTP_EAGAIN, WEIDA_HTTP_EINTR, WEIDA_HTTP_EINVAL, WEIDA_HTTP_ECLOSED, WEIDA_HTTP_EPANIC]),
    ]
    for (name, codes) in libraries {
        #expect(codes == [ABI.again, ABI.intr, ABI.inval, ABI.closed, ABI.panic], "\(name)")
    }
}

@Test func onlyEagainIsNotYetAndAnyOtherFailureIsThrown() throws {
    #expect(try TestLib.pending(-ABI.again) == nil)
    #expect(try TestLib.pending(3) == 3)
    #expect(throws: TestError(code: 7, message: "status -7")) { try TestLib.pending(-7) }
}

@Test func millisRoundToTheNearestAndRefuseANegativeDuration() throws {
    #expect(try TestLib.millis(.microseconds(1_499), argument: "a timeout") == 1)
    #expect(try TestLib.millis(.microseconds(1_500), argument: "a timeout") == 2)
    #expect(try TestLib.millis(.seconds(3), argument: "a timeout") == 3_000)
    #expect(try TestLib.millis(.seconds(Int64.max), argument: "a timeout") == .max)
    #expect(try TestLib.optionalMillis(nil, argument: "a timeout") == -1)
    #expect(throws: TestError(code: ABI.inval, message: "a timeout is negative")) {
        try TestLib.millis(.milliseconds(-1), argument: "a timeout")
    }
    #expect(micros(1_500) == .microseconds(1_500))
}

@Test func aStringWithANulIsEinvalNamingItsArgument() {
    let error = TestError(code: ABI.inval, message: "a topic holds a NUL byte")
    #expect(throws: error) { try TestLib.withCString("a\0b", argument: "a topic") { _ in } }
    #expect(throws: error) { try TestLib.withOptionalCString("a\0b", argument: "a topic") { _ in } }
    #expect(throws: error) { try TestLib.withCStrings(["ok", "a\0b"], argument: "a topic") { _, _ in } }
}

@Test func stringArraysReachCInOrder() throws {
    let seen = try TestLib.withCStrings(["one", "", "drei"]) { strings, count in
        (0..<count).map { String(cString: strings![$0]!) }
    }
    #expect(seen == ["one", "", "drei"])
    #expect(try TestLib.withOptionalCString(nil) { $0 == nil })
}

@Test func anOptionalOutIsItsValueOnlyWhenPresent() {
    #expect(present(UInt64(0)) { $0.pointee = 7; return 1 } == 7)
    #expect(present(UInt64(0)) { $0.pointee = 7; return 0 } == nil)
    #expect(list(3) { $0 * 2 } == [0, 2, 4])
    #expect(string(nil, 3) == nil)
    #expect(bytes(nil, 3).isEmpty)
}

@Test func emptyBytesAreNotNone() throws {
    // R7: optional bytes are NULL with length 0 for none and a non-NULL
    // pointer with length 0 for an empty value, both ways.
    #expect(withBytes(Data()) { pointer, count in pointer != nil && count == 0 })
    #expect(withBytes(Data([1, 2, 3])[3...]) { pointer, count in pointer != nil && count == 0 })
    #expect(withOptionalBytes(Data()) { pointer, count in pointer != nil && count == 0 })
    #expect(withOptionalBytes(nil) { pointer, count in pointer == nil && count == 0 })
    #expect(withOptionalBytes(Data("abc".utf8)) { pointer, count in bytes(pointer, count) } == Data("abc".utf8))
    #expect(optionalBytes(nil, 0) == nil)
    var byte: UInt8 = 7
    #expect(optionalBytes(&byte, 0) == Data())
    #expect(optionalBytes(&byte, 1) == Data([7]))
}

@Test func ownedBytesAndListsAreCopiedOut() throws {
    var message: OpaquePointer?
    try withBytes(Data("hello".utf8)) { data, count in
        try TestLib.check(weida_amqp_message_new_data(data, count, &message))
    }
    var encoded: OpaquePointer?
    try TestLib.check(weida_amqp_message_encode(message, &encoded))
    weida_amqp_message_drop(message)
    let wire = takeBytes(encoded, data: weida_amqp_bytes_data, drop: weida_amqp_bytes_drop)
    #expect(!wire.isEmpty)
    var back: OpaquePointer?
    var offset = 0
    var length = 0
    var used = 0
    try withBytes(wire) { data, count in
        try TestLib.check(weida_amqp_message_decode(data, count, &back, &offset, &length, &used))
    }
    defer { weida_amqp_message_drop(back) }
    #expect(used == wire.count)
    let body = list(weida_amqp_message_body_count(back)) { i in
        var n = 0
        let data = weida_amqp_message_body_data(back, i, &n)
        return bytes(data, n)
    }
    #expect(body == [Data("hello".utf8)])
}

@Test func closingAHandleDropsItOnceAndClosesWhatItHolds() {
    let drops = Counter()
    let handle = Handle<TestLib>(fake) { _ in drops.add() }
    let attached = Probe()
    let kept = Probe()
    handle.attach(attached)
    handle.giveBack(kept)
    handle.close()
    handle.close()
    #expect(drops.value == 1)
    #expect(attached.closed == 1)
    #expect(kept.closed == 1)
    #expect(handle.isClosed)
    #expect(throws: TestError(code: ABI.closed, message: "code \(ABI.closed)")) { try handle.call { _ in } }
}

@Test func whatReachesAClosedHandleIsClosedAtOnce() {
    let handle = Handle<TestLib>(fake) { _ in }
    handle.close()
    let attached = Probe()
    let kept = Probe()
    handle.attach(attached)
    handle.giveBack(kept)
    #expect(attached.closed == 1)
    #expect(kept.closed == 1)
}

@Test func aHandleNeverClosedIsDroppedWithItsLastReference() {
    let drops = Counter()
    let attached = Probe()
    do {
        let handle = Handle<TestLib>(fake) { _ in drops.add() }
        handle.attach(attached)
    }
    #expect(drops.value == 1)
    #expect(attached.closed == 1)
}

@Test func aConsumingCallTakesThePointerWithoutTheDrop() throws {
    let drops = Counter()
    let handle = Handle<TestLib>(fake) { _ in drops.add() }
    let attached = Probe()
    handle.attach(attached)
    let got = try handle.consume { $0 }
    #expect(got == fake)
    #expect(attached.closed == 1)
    #expect(throws: TestError.self) { try handle.consume { _ in } }
    handle.close()
    #expect(drops.value == 0)
}

@Test func callAllHandsOnThePointersInOrderOrRefusesAClosedOne() throws {
    let first = Handle<TestLib>(OpaquePointer(bitPattern: 0x20)!) { _ in }
    let second = Handle<TestLib>(OpaquePointer(bitPattern: 0x30)!) { _ in }
    let got = try Handle.callAll([second, first, second]) { $0 }
    #expect(got == [second, first, second].map { try! $0.call { $0 } })
    second.close()
    let calls = Counter()
    #expect(throws: TestError.self) { try Handle.callAll([first, second]) { _ in calls.add() } }
    #expect(calls.value == 0)
}

@Test func aGivenBackResultIsTakenBeforeTheLibraryIsAsked() async throws {
    let handle = Handle<TestLib>(fake) { _ in }
    handle.giveBack("not an Int")
    handle.giveBack(42)
    let asked = Counter()
    let got: Int = try await handle.take(fd: { _, _ in -ABI.inval }) { _ in
        asked.add()
        return nil
    }
    #expect(got == 42)
    #expect(asked.value == 0)
    let text: String = try await handle.take(fd: { _, _ in -ABI.inval }) { _ in nil }
    #expect(text == "not an Int")
}

// The TLS terms, built with the library's own builder.

/// libweida_mqtt's `tls_client` functions, as its target names them.
let mqttTLS = TLSClientFunctions(
    new: weida_mqtt_tls_client_new,
    addAnchorsPEM: weida_mqtt_tls_client_add_anchors_pem,
    addAnchorsPath: weida_mqtt_tls_client_add_anchors_path,
    setIdentityPEM: weida_mqtt_tls_client_set_identity_pem,
    setServerName: weida_mqtt_tls_client_set_server_name,
    setVerify: { weida_mqtt_tls_client_set_verify($0, $1 ? WEIDA_MQTT_TLS_VERIFY_PEER : WEIDA_MQTT_TLS_VERIFY_NONE) },
    drop: weida_mqtt_tls_client_drop
)

/// Builds `terms` and hands them to a fresh connect option's `set_tls`,
/// which is where the library judges them; its status.
func mqttTakes(_ terms: TLSClient) throws -> Int32 {
    var options: OpaquePointer?
    try MQTT.check(weida_mqtt_connect_options_new("swift", &options))
    defer { weida_mqtt_connect_options_drop(options) }
    return try MQTT.withTLSClient(terms, mqttTLS) { weida_mqtt_connect_options_set_tls(options, $0) }
}

@Test func termsWithAnchorsAndAnIdentityAreTakenAndVerifyingNeedsAnAnchor() throws {
    let material = try generatedPEM(for: ["localhost"])
    let anchors = try MQTT.pemCertificates(material.certificates)
    try #require(anchors.count == 1)
    let identity = TLSIdentity.pem(certificates: material.certificates, privateKey: material.key)
    #expect(try mqttTakes(TLSClient(anchors: anchors, identity: identity, serverName: "localhost")) == 0)
    #expect(try mqttTakes(TLSClient(anchorsPEM: [material.certificates])) == 0)
    #expect(try mqttTakes(TLSClient()) == -WEIDA_MQTT_ECONFIGURATION)
    #expect(try mqttTakes(TLSClient(verify: false)) == 0)
}

@Test func materialTheLibraryRefusesFailsTheBuildWithItsError() {
    let broken = Data("-----BEGIN CERTIFICATE-----\nnot base64\n-----END CERTIFICATE-----\n".utf8)
    let calls = Counter()
    #expect {
        try MQTT.withTLSClient(TLSClient(anchorsPEM: [broken]), mqttTLS) { _ in calls.add() }
    } throws: { error in
        (error as? TestError)?.code == WEIDA_MQTT_ECONFIGURATION
    }
    #expect(calls.value == 0)
}

@Test func argumentsTheSwiftSideRefusesAreEinval() {
    let httpTLS = TLSClientFunctions(
        new: weida_http_tls_client_new,
        addAnchorsPEM: weida_http_tls_client_add_anchors_pem,
        addAnchorsPath: weida_http_tls_client_add_anchors_path,
        setIdentityPEM: weida_http_tls_client_set_identity_pem,
        setServerName: nil,
        setVerify: { weida_http_tls_client_set_verify($0, $1 ? WEIDA_HTTP_TLS_VERIFY_PEER : WEIDA_HTTP_TLS_VERIFY_NONE) },
        drop: weida_http_tls_client_drop
    )
    let cases: [(String, () throws -> Void)] = [
        ("a server name http has none of", { try HTTP.withTLSClient(TLSClient(serverName: "a"), httpTLS) { _ in } }),
        ("a NUL in the server name", { try MQTT.withTLSClient(TLSClient(serverName: "a\0b"), mqttTLS) { _ in } }),
        ("an anchor file that is no file", {
            try MQTT.withTLSClient(TLSClient(anchorFiles: [URL(string: "https://example.com/ca.pem")!]), mqttTLS) { _ in }
        }),
        ("no certificate", { _ = try MQTT.identityPEM(.certificates([], privateKey: privateKey())) }),
        ("no anchor certificate", { _ = try MQTT.anchorsPEM([]) }),
    ]
    for (name, body) in cases {
        do {
            try body()
            Issue.record("\(name): no error")
        } catch let error as TestError {
            #expect(error.code == ABI.inval, "\(name): \(error.message)")
        } catch {
            Issue.record("\(name): \(error)")
        }
    }
}

@Test func securitysIdentityReachesTheLibraryAsTheSameKeyAndChain() throws {
    let material = try generatedPEM(for: ["localhost"])
    let certificates = try MQTT.pemCertificates(material.certificates)
    let key = try P256.Signing.PrivateKey(pemRepresentation: keyBlock(material.key))
    let pem = try MQTT.identityPEM(.certificates(certificates, privateKey: privateKey(key)))
    #expect(pem.chain == pemEncode(certificates))
    let back = try P256.Signing.PrivateKey(pemRepresentation: keyBlock(pem.key))
    #expect(back.rawRepresentation == key.rawRepresentation)
    #expect(try mqttTakes(TLSClient(anchors: certificates, identity: .pem(certificates: pem.chain, privateKey: pem.key))) == 0)
}

/// A private SecKey: `key`, or a fresh P-256 key.
func privateKey(_ key: P256.Signing.PrivateKey = P256.Signing.PrivateKey()) throws -> SecKey {
    let attributes: [CFString: Any] = [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeyClass: kSecAttrKeyClassPrivate]
    var error: Unmanaged<CFError>?
    guard let secKey = SecKeyCreateWithData(key.x963Representation as CFData, attributes as CFDictionary, &error) else {
        throw error!.takeRetainedValue() as Error
    }
    return secKey
}

/// The PRIVATE KEY block of `pem`, which may hold certificates too.
func keyBlock(_ pem: Data) throws -> String {
    let text = String(decoding: pem, as: UTF8.self)
    let begin = try #require(text.range(of: "-----BEGIN PRIVATE KEY-----"))
    let end = try #require(text.range(of: "-----END PRIVATE KEY-----"))
    return String(text[begin.lowerBound..<end.upperBound])
}
