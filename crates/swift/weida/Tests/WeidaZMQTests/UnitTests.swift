// The unit tier: errors and kinds, the three identities, the option table,
// the shapes of the socket types, the values (the Python package's
// tests/unit/, as the Go package ported them). No socket binds, connects or
// waits; a context and sockets are made, and plain calls the library answers
// at once are made on them.

import CWeida
import Foundation
import Testing
import WeidaCore

@testable import WeidaZMQ

@Suite struct ErrorTests {
    static let errnoNames = [
        "EAGAIN", "EFSM", "ETERM", "EHOSTUNREACH", "EMFILE", "EINVAL", "EPROTONOSUPPORT", "ENOCOMPATPROTO",
        "EACCES", "EADDRINUSE", "EADDRNOTAVAIL", "ENOTSOCK", "EINTR", "EMTHREAD", "EMSGSIZE", "ENOTSUP",
        "ETIMEDOUT", "ENOENT", "EIO",
    ]

    @Test func theFamilyIsThe19ErrnosAndTheABICodes() {
        let names = Set(ZMQError.Kind.allCases.map(\.rawValue))
        #expect(names == Set(ErrorTests.errnoNames + ["InvalidArgument", "Closed", "Panic", "Interrupted", "ZmqError"]))
        #expect(ErrorTests.errnoNames.count == 19)
    }

    @Test func theLibrarysNamesThatTheABIRenamedMapBack() {
        // EINVAL and EINTR are the library's; the ABI's own codes of the same
        // names are the caller's mistake and a signal.
        #expect(ZMQError.kinds[.invalidValue] == .EINVAL)
        #expect(ZMQError.kinds[.interrupted] == .EINTR)
        #expect(ZMQError.kinds[.inval] == .invalidArgument)
        #expect(ZMQError.kinds[.intr] == .interrupted)
        #expect(ZMQError.kinds[.again] == .EAGAIN)
    }

    @Test func everyCodeIsTheHeadersWithItsKindAndDescription() {
        #expect(ZMQError.Code.allCases.count == 23)
        for code in ZMQError.Code.allCases {
            #expect(ZMQError.kinds[code] != nil, "\(code.rawValue)")
            #expect(!code.description.isEmpty && code.description != ZMQError.Code(rawValue: 4242).description)
        }
        // The ABI's five are the same numbers in every library (R9).
        #expect(ZMQError.Code.again.rawValue == ABI.again)
        #expect(ZMQError.Code.intr.rawValue == ABI.intr)
        #expect(ZMQError.Code.inval.rawValue == ABI.inval)
        #expect(ZMQError.Code.closed.rawValue == ABI.closed)
        #expect(ZMQError.Code.panic.rawValue == ABI.panic)
    }

    @Test func aFailureCarriesItsErrnoAndItsCause() throws {
        // A malformed endpoint is the library's EINVAL with its own words.
        var out: OpaquePointer?
        let status = weida_zmq_endpoint_parse("tcp://", &out)
        let failure = ZMQError(status: status)
        #expect(failure.code == .invalidValue && failure.kind == .EINVAL && failure.errno == "EINVAL")
        #expect(!failure.message.isEmpty && !failure.message.hasPrefix("EINVAL: "))
        #expect(failure.description.hasPrefix("weida_zmq: EINVAL: "))
        // A transport this library does not implement is named, not called a
        // typo.
        let unsupported = ZMQError(status: weida_zmq_endpoint_parse("udp://127.0.0.1:5555", &out))
        #expect(unsupported.kind == .EPROTONOSUPPORT && unsupported.errno == "EPROTONOSUPPORT")
    }

    @Test func aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        let failure = ZMQError(code: ZMQError.Code(rawValue: 4242), errno: nil, message: "from a newer library")
        #expect(failure.kind == .zmqError && failure.code.rawValue == 4242)
        #expect(failure.message == "from a newer library")
    }

    @Test func everyFailureOfAnEndpointIsItsOwnKind() async throws {
        let context = try Context()
        let socket = try DealerSocket(context)
        defer { socket.close() }
        #expect(await zmqError { try await socket.connect("udp://127.0.0.1:5555") }?.kind == .EPROTONOSUPPORT)
        #expect(await zmqError { try await socket.unbind("inproc://never-bound") }?.kind == .ENOENT)
        #expect(await zmqError { try await socket.connect("tcp://") }?.kind == .EINVAL)
    }

    @Test func aStringWithANulIsRefusedNotTruncated() async throws {
        let socket = try PairSocket(try Context())
        defer { socket.close() }
        let failure = await zmqError { try await socket.connect("inproc://a\0b") }
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("endpoint") == true)
        #expect(await zmqError { try ZapReply.allowed(requestID: Data(), userID: "ad\0min") }?.kind == .invalidArgument)
    }

    @Test func aNegativeDurationIsRefusedNamingIt() async throws {
        var options = SocketOptions()
        let failure = await zmqError { try options.set("ZMQ_RCVTIMEO", .duration(.milliseconds(-1))) }
        #expect(failure?.kind == .EINVAL && failure?.message.contains("ZMQ_RCVTIMEO") == true)
        #expect(await zmqError { try Context(closeBudget: .seconds(-1)) }?.kind == .EINVAL)
    }
}

@Suite struct IdentityTests {
    @Test func curveKeysAreTakenAs32BytesOr40CharactersOfZ85() async throws {
        let (publicKey, secretKey) = try curveKeypair()
        #expect(publicKey.bytes.count == 32 && publicKey.z85.count == 40)
        // Both forms name the same key.
        #expect(try CurveKey(publicKey.bytes) == publicKey)
        #expect(try CurveKey(z85: publicKey.z85) == publicKey)
        #expect(try CurveKey(Data(publicKey.z85.utf8)) == publicKey)
        // X25519 derives the public key from the secret one.
        #expect(try secretKey.publicKey() == publicKey)
        #expect(publicKey != secretKey)
        for wrong in [Data(), Data("too short"), Data(repeating: 0x78, count: 31), Data(String(repeating: "Z", count: 39))] {
            #expect(await zmqError { try CurveKey(wrong) }?.kind == .EINVAL)
        }
    }

    @Test func aCurveKeyNeverShowsItsOctets() throws {
        let (publicKey, secretKey) = try curveKeypair()
        for key in [publicKey, secretKey, try CurveKey(z85: secretKey.z85)] {
            var dumped = ""
            dump(key, to: &dumped)
            for text in [
                key.description, String(describing: key), String(reflecting: key), "\(key)", "\([key])",
                "\(["k": key])", dumped,
            ] {
                #expect(!text.contains(key.z85) && !text.contains(key.z85.prefix(8)))
                #expect(!text.lowercased().contains(key.bytes.map { String(format: "%02x", $0) }.joined()))
                #expect(text.contains("CurveKey"), "it still says what it is: \(text)")
            }
        }
    }

    @Test func curveKeysCompareByEveryOctetAndWorkAsDictionaryKeys() throws {
        let key = try CurveKey(Data(0..<32))
        #expect(key == (try CurveKey(Data(0..<32))))
        for position in 0..<32 {
            var other = [UInt8](0..<32)
            other[position] ^= 1
            #expect(key != (try CurveKey(Data(other))), "\(position)")
        }
        // Equal keys hash equal: a ZAP handler's allow list is a set of them.
        let (publicKey, secretKey) = try curveKeypair()
        let twin = try CurveKey(z85: secretKey.z85)
        #expect(twin.hashValue == secretKey.hashValue)
        #expect([secretKey: "s", publicKey: "p"][twin] == "s")
        #expect(Set([publicKey, try CurveKey(publicKey.bytes), secretKey]).count == 2)
    }

    @Test func theThreeIdentitiesConvertToNothingElse() async throws {
        let routingID = try RoutingID(Data("worker-3"))
        let user = ZapUserID("admin")
        // A routing id is octets a peer asserts about itself, checked here.
        #expect(routingID.bytes == Data("worker-3"))
        #expect(user == "admin" && user.text == "admin")
        for wrong in [Data(), Data([0]) + Data("leading-zero"), Data(repeating: 0x78, count: 256)] {
            #expect(await zmqError { try RoutingID(wrong) }?.kind == .EINVAL)
        }
        // Three types: no conversion between them exists, and none to a weida
        // identity; the compiler holds that (a CurveKey is no RoutingID).
        #expect(!(routingID as Any is CurveKey) && !(user as Any is RoutingID))
    }
}

@Suite struct OptionTests {
    /// One value per honoured socket row, in the kind that row takes.
    static let honouredSocketValues: [String: OptionValue] = [
        "ZMQ_SNDHWM": 500,
        "ZMQ_RCVHWM": 500,
        "ZMQ_MAXMSGSIZE": 4096,
        "ZMQ_SNDTIMEO": .duration(.milliseconds(250)),
        "ZMQ_RCVTIMEO": .duration(.milliseconds(250)),
        "ZMQ_RECONNECT_IVL": .duration(.milliseconds(100)),
        "ZMQ_RECONNECT_IVL_MAX": .duration(.seconds(1)),
        "ZMQ_HANDSHAKE_IVL": .duration(.seconds(5)),
        "ZMQ_CONNECT_TIMEOUT": .duration(.seconds(2)),
        "ZMQ_HEARTBEAT_IVL": .duration(.seconds(1)),
        "ZMQ_HEARTBEAT_TIMEOUT": .duration(.seconds(3)),
        "ZMQ_HEARTBEAT_TTL": .duration(.seconds(4)),
        "ZMQ_TCP_KEEPALIVE": true,
        "ZMQ_TCP_KEEPALIVE_IDLE": .duration(.seconds(60)),
        "ZMQ_TCP_KEEPALIVE_INTVL": .duration(.seconds(10)),
        "ZMQ_TCP_KEEPALIVE_CNT": 5,
        "ZMQ_IMMEDIATE": true,
        "ZMQ_BACKLOG": 42,
        "ZMQ_ROUTING_ID": .bytes(Data("worker-3")),
        "ZMQ_IDENTITY": .bytes(Data("worker-3")),
        "ZMQ_ROUTER_MANDATORY": true,
        "ZMQ_ROUTER_HANDOVER": true,
        "ZMQ_PROBE_ROUTER": true,
        "ZMQ_REQ_CORRELATE": true,
        "ZMQ_REQ_RELAXED": false,
        "ZMQ_SUBSCRIBE": .bytes(Data("topic")),
        "ZMQ_UNSUBSCRIBE": .bytes(Data("topic")),
        "ZMQ_XPUB_VERBOSE": true,
        "ZMQ_XPUB_VERBOSER": true,
        "ZMQ_XPUB_MANUAL": true,
        "ZMQ_XPUB_WELCOME_MSG": .bytes(Data("hello")),
        "ZMQ_PLAIN_SERVER": true,
        "ZMQ_PLAIN_USERNAME": "admin",
        "ZMQ_PLAIN_PASSWORD": "secret",
        "ZMQ_CURVE_SERVER": true,
        "ZMQ_CURVE_PUBLICKEY": .bytes(Data(repeating: 0x30, count: 32)),
        "ZMQ_CURVE_SECRETKEY": .bytes(Data(repeating: 0x31, count: 32)),
        "ZMQ_CURVE_SERVERKEY": .bytes(Data(repeating: 0x32, count: 32)),
        "ZMQ_ZAP_DOMAIN": "global",
        "ZMQ_ZAP_ENFORCE_DOMAIN": true,
    ]

    static let honouredContextValues: [String: OptionValue] = [
        "ZMQ_MAX_SOCKETS": 64,
        "ZMQ_LINGER": .duration(.milliseconds(500)),
    ]

    @Test func theWholeTableIsReachable() {
        #expect(ZMQOption.all.count == 98)
        for row in ZMQOption.all {
            #expect(ZMQOption.named(row.name) == row)
            if row.honoured {
                #expect(row.binding?.isEmpty == false && row.reason == nil && row.refusal == nil, "\(row.name)")
            } else {
                #expect(row.reason != nil && row.refusal?.isEmpty == false && row.binding == nil, "\(row.name)")
            }
        }
        #expect(ZMQOption.named("ZMQ_NOT_AN_OPTION") == nil)
        // A read-only libzmq option is not in the table, because it is not set.
        #expect(ZMQOption.named("ZMQ_LAST_ENDPOINT") == nil)
    }

    @Test func everyRowIsHonouredOrRefusedAndNeverIgnored() async throws {
        var seenReasons = Set<Refusal>()
        for row in ZMQOption.all {
            // ZMQ_LINGER's home here is the context, whatever libzmq's scope.
            let contextScope = row.scope == .context || row.name == "ZMQ_LINGER"
            if row.honoured {
                let value = try #require(
                    (contextScope ? OptionTests.honouredContextValues : OptionTests.honouredSocketValues)[row.name],
                    "\(row.name) is honoured but this test has no value")
                if contextScope {
                    var options = ContextOptions()
                    try options.set(row.name, value)
                } else {
                    var options = SocketOptions()
                    try options.set(row.name, value)
                }
                #expect(try ZMQOption.honouredBinding(row.name) == row.binding)
                continue
            }
            let refused = await zmqError {
                if contextScope {
                    var options = ContextOptions()
                    try options.set(row.name, 1)
                } else {
                    var options = SocketOptions()
                    try options.set(row.name, 1)
                }
            }
            #expect(refused?.kind == .EINVAL && refused?.message.contains(row.name) == true, "\(row.name)")
            #expect(await zmqError { try ZMQOption.honouredBinding(row.name) }?.kind == .EINVAL)
            seenReasons.insert(try #require(row.reason))
        }
        #expect(seenReasons == Set(Refusal.allCases))
    }

    @Test(arguments: [
        ("ZMQ_TOS", Refusal.absent),
        ("ZMQ_WSS_TRUST_SYSTEM", .noTransport),
        ("ZMQ_ROUTER_NOTIFY", .draftOnly),
        ("ZMQ_IPC_FILTER_UID", .zapInstead),
        ("ZMQ_IO_THREADS", .runtimeInstead),
    ])
    func oneRowOfEachRefusalReasonNamesItsReason(name: String, reason: Refusal) async throws {
        let row = try #require(ZMQOption.named(name))
        #expect(row.reason == reason && !row.honoured)
        let refused = await zmqError {
            if row.scope == .socket {
                var options = SocketOptions()
                try options.set(name, 1)
            } else {
                var options = ContextOptions()
                try options.set(name, 1)
            }
        }
        #expect(refused?.kind == .EINVAL && refused?.errno == "EINVAL" && refused?.message.contains(name) == true)
    }

    @Test func theTwoDeliberateDefaultChangesAreReadableAsSuch() async throws {
        // 1. ZMQ_LINGER: libzmq's default is infinite; here it is finite, and
        // the row says so.
        let linger = try #require(ZMQOption.named("ZMQ_LINGER"))
        #expect(linger.honoured && linger.binding?.contains("finite") == true)
        #expect(linger.binding?.contains("close_budget") == true)
        #expect(defaultCloseBudget == .seconds(1))
        #expect(try Context().closeBudget == defaultCloseBudget)
        // 2. ZMQ_MAXMSGSIZE: libzmq's default is no limit; here a number.
        let maxMessageSize = try #require(ZMQOption.named("ZMQ_MAXMSGSIZE"))
        #expect(maxMessageSize.honoured && maxMessageSize.binding?.contains("bounded by default") == true)
        #expect(defaultMaxMessageSize == 1024 * 1024)
        // Neither is a silence: both are settable back.
        var options = SocketOptions()
        try options.set("ZMQ_MAXMSGSIZE", .integer(8 * 1024 * 1024))
        var contextOptions = ContextOptions()
        try contextOptions.set("ZMQ_LINGER", .duration(.seconds(30)))
        #expect(try Context(options: contextOptions).closeBudget == .seconds(30))
        // libzmq's "wait forever" is the value this library refuses to have.
        let forever = await zmqError { try contextOptions.set("ZMQ_LINGER", .none) }
        #expect(forever?.kind == .EINVAL && forever?.message.contains("finite") == true)
    }

    @Test func anOptionOfTheOtherScopeSaysWhereItLives() async {
        var socketOptions = SocketOptions()
        #expect(await zmqError { try socketOptions.set("ZMQ_MAX_SOCKETS", 10) }?.message.contains("ContextOptions") == true)
        var contextOptions = ContextOptions()
        #expect(await zmqError { try contextOptions.set("ZMQ_SNDHWM", 10) }?.message.contains("SocketOptions") == true)
    }

    @Test func aValueTheOptionCannotTakeIsRefusedWhereItIsGiven() async {
        var options = SocketOptions()
        for (name, value) in [
            ("ZMQ_SNDHWM", "many"), ("ZMQ_SNDHWM", -1), ("ZMQ_IMMEDIATE", "yes"),
            ("ZMQ_RCVTIMEO", .duration(.milliseconds(-1000))), ("ZMQ_RCVTIMEO", 250),
            ("ZMQ_ROUTING_ID", .bytes(Data())), ("ZMQ_CURVE_PUBLICKEY", .bytes(Data("too short"))),
            ("ZMQ_PLAIN_USERNAME", .bytes(Data("admin"))), ("ZMQ_TCP_KEEPALIVE", 2),
            ("ZMQ_TCP_KEEPALIVE_IDLE", .duration(.milliseconds(1500))), ("ZMQ_NOT_AN_OPTION", 1),
            ("max_peers", -1), ("subscription_form", 1), ("router_bind_identity_to_user", 1),
        ] as [(String, OptionValue)] {
            #expect(await zmqError { try options.set(name, value) }?.kind == .EINVAL, "\(name) \(value)")
        }
        // The library's own ceilings go by their field's name.
        #expect(throws: Never.self) {
            try options.set("max_peers", 16)
            try options.set("subscription_form", .subscriptionForm(.legacyMessage))
            try options.set("router_bind_identity_to_user", true)
        }
    }

    @Test func theContextOptionsAndTheArgumentsAgree() throws {
        var options = ContextOptions()
        try options.set("ZMQ_MAX_SOCKETS", 7)
        #expect(try Context(options: options).maxSockets == 7)
        // The argument is written at the call site, so it wins.
        #expect(try Context(options: options, maxSockets: 9).maxSockets == 9)
    }

    @Test func aKeepaliveTuningOptionWithoutTheKeepaliveIsRefusedAtConstruction() async throws {
        // libzmq ignores _IDLE, _INTVL and _CNT unless ZMQ_TCP_KEEPALIVE is 1;
        // this library refuses the combination where the socket is made.
        let context = try Context()
        var options = SocketOptions()
        try options.set("ZMQ_TCP_KEEPALIVE_IDLE", .duration(.seconds(60)))
        let refused = await zmqError { try PullSocket(context, options: options) }
        #expect(refused?.kind == .EINVAL && refused?.message.contains("ZMQ_TCP_KEEPALIVE") == true)
        #expect(await zmqError { try options.validate() }?.kind == .EINVAL)
        try options.set("ZMQ_TCP_KEEPALIVE", true)
        try options.validate()
        try PullSocket(context, options: options).close()
        // The sentinels are libzmq's: -1 and .none leave it to the OS, 0 is off.
        for value: OptionValue in [.none, -1, 0, false, 1, true] {
            var keepalive = SocketOptions()
            try keepalive.set("ZMQ_TCP_KEEPALIVE", value)
        }
    }

    @Test func aSubscriptionOptionIsRefusedForASocketThatDoesNotSubscribe() async throws {
        var options = SocketOptions()
        try options.set("ZMQ_SUBSCRIBE", .bytes(Data("weather.")))
        let refused = await zmqError { try PushSocket(try Context(), options: options) }
        #expect(refused?.kind == .EINVAL && refused?.message.contains("ZMQ_SUBSCRIBE") == true)
    }
}

@Suite struct SurfaceTests {
    /// What a type has: receives, transmits, reports, reports at once,
    /// publishes, subscribes, is a device end.
    struct Shape: CustomStringConvertible {
        let type: Any.Type
        let families: Set<String>

        var description: String { "\(type)" }
    }

    static func families(_ type: Any.Type) -> Set<String> {
        var have: Set<String> = []
        if type is any Receiving.Type { have.insert("receives") }
        if type is any Transmitting.Type { have.insert("transmits") }
        if type is any Reporting.Type { have.insert("reports") }
        if type is any ReportingNow.Type { have.insert("reportsNow") }
        if type is any Publishing.Type { have.insert("publishes") }
        if type is any Subscribing.Type { have.insert("subscribes") }
        if type is any DeviceEnd.Type { have.insert("device") }
        if type is Socket.Type { have.insert("endpoints") }
        return have
    }

    static let shapes: [Shape] = [
        Shape(type: ReqSocket.self, families: ["receives", "transmits", "endpoints"]),
        Shape(type: RepSocket.self, families: ["receives", "reports", "endpoints"]),
        Shape(type: DealerSocket.self, families: ["receives", "transmits", "device", "endpoints"]),
        Shape(type: RouterSocket.self, families: ["receives", "reports", "reportsNow", "device", "endpoints"]),
        Shape(type: PubSocket.self, families: ["publishes", "device", "endpoints"]),
        Shape(type: SubSocket.self, families: ["receives", "subscribes", "device", "endpoints"]),
        Shape(type: XPubSocket.self, families: ["receives", "publishes", "subscribes", "device", "endpoints"]),
        Shape(type: XSubSocket.self, families: ["receives", "publishes", "subscribes", "device", "endpoints"]),
        Shape(type: PushSocket.self, families: ["transmits", "device", "endpoints"]),
        Shape(type: PullSocket.self, families: ["receives", "device", "endpoints"]),
        Shape(type: PairSocket.self, families: ["receives", "transmits", "device", "endpoints"]),
        // A half has the operations of its direction only, and no endpoint
        // surface.
        Shape(type: DealerSend.self, families: ["transmits"]),
        Shape(type: DealerRecv.self, families: ["receives"]),
        Shape(type: RouterSend.self, families: ["reports", "reportsNow"]),
        Shape(type: RouterRecv.self, families: ["receives"]),
        Shape(type: PairSend.self, families: ["transmits"]),
        Shape(type: PairRecv.self, families: ["receives"]),
        Shape(type: XPubPublish.self, families: ["publishes"]),
        Shape(type: XPubRecv.self, families: ["receives", "subscribes"]),
        Shape(type: XSubSend.self, families: ["publishes", "subscribes"]),
        Shape(type: XSubRecv.self, families: ["receives"]),
    ]

    @Test(arguments: shapes)
    func aSocketTypeHasWhatItsPatternHas(shape: Shape) {
        // zmq_socket(3)'s table as the compiler's: a PubSocket has no recv.
        #expect(SurfaceTests.families(shape.type) == shape.families)
    }

    @Test func everySocketTypeSaysWhatItIs() throws {
        let context = try Context()
        let sockets: [(Socket, SocketType)] = [
            (try ReqSocket(context), .req), (try RepSocket(context), .rep), (try DealerSocket(context), .dealer),
            (try RouterSocket(context), .router), (try PubSocket(context), .pub), (try SubSocket(context), .sub),
            (try XPubSocket(context), .xpub), (try XSubSocket(context), .xsub), (try PushSocket(context), .push),
            (try PullSocket(context), .pull), (try PairSocket(context), .pair),
        ]
        for (socket, type) in sockets {
            #expect(socket.socketType == type)
            #expect(socket.description == "\(socket.kind.name)(\(type.name))")
        }
        #expect(try context.socketCount == 11)
        #expect(context.description == "Context(sockets: 11, maxSockets: 1023)")
        sockets.forEach { $0.0.close() }
        #expect(try context.socketCount == 0)
    }

    @Test func aRefusedValueIsRefusedWhereItIsConfigured() async {
        let zero = await zmqError { try Context(maxSockets: 0) }
        #expect(zero?.kind == .EINVAL && zero?.errno == "EINVAL" && zero?.message.contains("ZMQ_MAX_SOCKETS") == true)
        #expect(await zmqError { try Context(workerThreads: -1) }?.kind == .EINVAL)
        #expect(await zmqError { try Context(closeBudget: .milliseconds(-1)) }?.kind == .EINVAL)
    }

    @Test func theSocketCeilingIsTheContexts() async throws {
        let context = try Context(maxSockets: 1)
        let first = try PairSocket(context)
        defer { first.close() }
        let full = await zmqError { try PairSocket(context) }
        #expect(full?.kind == .EMFILE && full?.errno == "EMFILE")
        #expect(first.socketType == .pair)
    }

    @Test func currentAndSharingAreTheConstructorsTheABIHas() async throws {
        #expect(await zmqError { try Context.current() }?.kind == .EMTHREAD)
        let owned = try Context(maxSockets: 17, workerThreads: 2, closeBudget: .milliseconds(500))
        #expect(try owned.maxSockets == 17 && owned.workerThreads == 2 && owned.closeBudget == .milliseconds(500))
        let shared = try Context.sharing(owned, maxSockets: 3)
        #expect(try shared.workerThreads == 2 && shared.maxSockets == 3)
        #expect(try Context.owned(maxSockets: 5).maxSockets == 5)
    }

    @Test func theCloseBudgetIsFiniteByDefault() throws {
        #expect(try Context().closeBudget == .seconds(1))
        #expect(defaultMaxSockets == 1023 && monitorCapacity == 1024)
        #expect(zapEndpoint == "inproc://zeromq.zap.01")
    }

    @Test func aClosedObjectIsRefusedWithoutCallingTheLibrary() async throws {
        let context = try Context()
        let socket = try PairSocket(context)
        socket.close()
        socket.close()  // twice is nothing
        // A closed socket answers what libzmq answers after zmq_close.
        #expect(await zmqError { try socket.recvNowait() }?.kind == .ENOTSOCK)
        #expect(await zmqError { try socket.sendNowait(frames("x")) }?.kind == .ENOTSOCK)
        #expect(await zmqError { try await socket.connect("inproc://anywhere") }?.kind == .ENOTSOCK)
        #expect(try context.socketCount == 0)
        context.close()
        #expect(await zmqError { try context.socketCount }?.kind == .closed)
        #expect(await zmqError { try PairSocket(context) }?.kind == .closed)
        #expect(context.description == "Context(closed)")
    }
}

@Suite struct ValueTests {
    @Test func aMessageCrossesACHandleWhole() throws {
        for message in [
            frames("one"), frames("one", "", "three"), frames(""),
            Multipart(Data(Array(repeating: [UInt8(0), 0xFF], count: 1000).joined()), Data("x")),
        ] {
            let back = try message.withC { m in
                var copy: OpaquePointer?
                try check(weida_zmq_message_new(&copy))
                for index in 0..<weida_zmq_message_len(m) {
                    var n = 0
                    let data = weida_zmq_message_frame_data(m, index, &n)
                    try check(weida_zmq_message_add_frame(copy, data, n))
                }
                return Multipart(taking: copy!)
            }
            #expect(back == message)
        }
    }

    @Test func aMessageOfNoFramesDoesNotExist() async throws {
        let empty = await zmqError { try Multipart([]) }
        #expect(empty?.kind == .EINVAL && empty?.errno == "EINVAL")
        // The smallest message is one empty frame, the envelope delimiter.
        let delimiter = try Multipart([Data()])
        #expect(delimiter.count == 1 && delimiter[0].isEmpty)
    }

    @Test func aMultipartIsASequenceOfFrames() {
        let message = frames("one", "", "three")
        #expect(message.count == 3 && message[0] == Data("one") && message[1].isEmpty && message.last == Data("three"))
        #expect(Array(message) == [Data("one"), Data(), Data("three")])
        #expect(message == [Data("one"), Data(), Data("three")])
        #expect(message == frames("one", "", "three") && message != frames("one"))
        #expect(message.description == "Multipart(3 frame(s), bytes: [3, 0, 5])")
    }

    @Test func theReportsSayWhatTheySay() {
        #expect(Sent.queued.description == "queued" && Sent.dropped.description == "dropped")
        #expect(MonitorEvent(id: .connected, endpoint: "").name == "CONNECTED")
        #expect(MonitorEvent(id: .handshakeFailedAuth, endpoint: "").name == "HANDSHAKE_FAILED_AUTH")
        let accepted = MonitorEvent(id: .accepted, endpoint: "tcp://127.0.0.1:5555")
        #expect(accepted.description == "MonitorEvent(ACCEPTED tcp://127.0.0.1:5555)")
        #expect(MonitorEvent(id: MonitorEvents(rawValue: 0x8000), endpoint: "").name == "EVENT_0x8000")
        #expect(SocketType.dealer.name == "DEALER" && SocketType.xsub.description == "XSUB")
        #expect(ZapStatus.authenticationFailure.description == "400")
    }

    @Test func theControlWordsAreLibzmqs() {
        for (message, word) in [
            (ProxyControl.pause, "PAUSE"), (ProxyControl.resume, "RESUME"), (ProxyControl.terminate, "TERMINATE"),
            (ProxyControl.statistics, "STATISTICS"),
        ] {
            #expect(message == [Data(word)])
        }
    }

    @Test func whatIsNoStatisticsReplyOrMonitorEventIsRefused() async throws {
        #expect(await zmqError { try ProxyStatistics(decoding: frames("not", "eight")) } != nil)
        #expect(await zmqError { try MonitorEvent(decoding: frames("x")) } != nil)
        let eight = try Multipart((1...8).map { Data([UInt8($0), 0, 0, 0, 0, 0, 0, 0]) })
        let statistics = try ProxyStatistics(decoding: eight)
        #expect(statistics.frontendMessagesIn == 1 && statistics.backendBytesOut == 8 && statistics.refused == 0)
    }

    @Test func zapRepliesReadBackAsTheyWereWritten() async throws {
        let id = Data("request-7")
        let reply = try ZapReply(decoding: try ZapReply.allowed(requestID: id, userID: "admin", metadata: Data("meta")))
        #expect(reply.allowed && reply.status == .allowed && reply.requestID == id)
        #expect(reply.userID == ZapUserID("admin") && reply.metadata == Data("meta"))
        for status in [ZapStatus.temporaryError, .authenticationFailure, .internalError] {
            let refusal = try ZapReply(decoding: try ZapReply.refused(requestID: id, status: status, text: "no"))
            #expect(!refusal.allowed && refusal.status == status && refusal.text == "no")
        }
        #expect(await zmqError { try ZapReply.refused(requestID: id, status: ZapStatus(rawValue: 201), text: "no") }?.kind
            == .invalidArgument)
        #expect(await zmqError { try ZapRequest(decoding: frames("not", "a", "request")) }?.kind == .ENOCOMPATPROTO)
        #expect(await zmqError { try ZapReply(decoding: frames("x")) }?.kind == .ENOCOMPATPROTO)
    }

    @Test func theLibraryIsTheVersionWeidaReports() {
        #expect(WeidaZMQ.version == String(cString: weida_version()))
    }
}
