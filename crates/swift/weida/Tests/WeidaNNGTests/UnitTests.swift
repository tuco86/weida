// The unit tier: NNG's errno vocabulary as kinds and what every NNGError
// carries, the options and the option table, the values, the TLS terms
// without certificates, the surface of the socket types and the context
// (the Python package's tests/unit: test_errors.py, test_options.py,
// test_convert.py, test_values.py, test_surfaces.py). No socket does I/O, no
// file is read and no process runs; a context is a reactor's threads.

import CWeida
import Foundation
import Security
import Testing
import WeidaCore
import WeidaTestSupport

@testable import WeidaNNG

/// The 23 kinds of the library's variants, the Python package's classes
/// named for NNG's errno.
let nngKinds: [NNGError.Kind] = [
    .state, .timedOut, .objectClosed, .msgSize, .connRefused, .connAborted, .connReset, .unreachable, .addrInUse,
    .addrInval, .notSup, .invalidValue, .wouldBlock, .proto, .peerAuth, .perm, .noEnt, .readOnly, .writeOnly,
    .canceled, .interrupted, .noFiles, .sysErr,
]

@Suite struct ErrorTests {
    @Test func theFamilyIsThe23KindsAndTheABICodes() {
        #expect(nngKinds.count == 23 && Set(nngKinds).count == 23)
        let family = Set(nngKinds + [.invalidArgument, .closed, .panic])
        #expect(family.count == 26 && NNGError.Kind.allCases.count == 27)
        for (code, kind) in NNGError.kinds {
            #expect(family.contains(kind), "code \(code.rawValue) is \(kind), which is no kind of the family")
        }
        for kind in nngKinds {
            #expect(kind.rawValue.hasPrefix("E") && kind.rawValue.uppercased() == kind.rawValue, "\(kind) is not named for NNG's errno")
        }
        #expect(NNGError.Kind.nngError.rawValue == "NngError" && NNGError.Kind.invalidArgument.rawValue == "InvalidArgument")
    }

    @Test func everyVariantOfTheLibraryHasItsOwnKind() {
        var seen: [NNGError.Kind: Int32] = [:]
        for raw in Int32(1)...23 {
            let kind = NNGError.Code(rawValue: raw).kind
            #expect(kind != .nngError, "code \(raw) has no kind")
            #expect(seen[kind] == nil, "codes \(seen[kind] ?? 0) and \(raw) are both \(kind)")
            seen[kind] = raw
        }
        #expect(seen.count == 23)
    }

    @Test func everyCodeIsTheHeadersCodeWithItsDescription() {
        #expect(NNGError.Code.allCases.count == 28 && Set(NNGError.Code.allCases).count == 28)
        for code in NNGError.Code.allCases {
            #expect(code.description != "unknown error" && code.kind != .nngError, "code \(code.rawValue)")
            let failure = Lib.failure(code: code.rawValue, message: nil)
            #expect(failure.code == code && failure.message == code.description && failure.kind == code.kind)
        }
        #expect(NNGError.Code.state.rawValue == WEIDA_NNG_ESTATE && NNGError.Code.closed.rawValue == WEIDA_NNG_ECLOSED)
        #expect(ABI.closed == NNGError.Code.closed.rawValue && ABI.again == NNGError.Code.again.rawValue)
    }

    @Test func anUnknownCodeIsAnUnknownError() {
        #expect(NNGError.Code(rawValue: 9999).description == "unknown error")
    }

    @Test func anErrorCarriesItsKindCauseAndCondition() {
        var failure = NNGError(code: .state, message: "NNG_ESTATE: no request is outstanding", condition: "NNG_ESTATE")
        #expect(failure.kind == .state && failure.code == .state)
        #expect(failure.message == "no request is outstanding" && failure.condition == "NNG_ESTATE")
        // The text is the library's again, condition first.
        #expect(failure.description == "weida_nng: NNG_ESTATE: no request is outstanding")
        #expect(failure.cause == nil)
        failure.cause = ServingStopped()
        #expect(failure.cause is PipeEventsStopped)
        // Equal in everything but the cause.
        #expect(failure == NNGError(code: .state, message: "NNG_ESTATE: no request is outstanding", condition: "NNG_ESTATE"))
        let plain = Lib.failure(code: ABI.closed, message: nil)
        #expect(plain.description == "weida_nng: \(NNGError.Code.closed.description)" && plain.condition == nil)
    }

    @Test func theFourNamesThatReadLikeAnABICodeAreTheNNGNames() {
        let names: [(NNGError.Code, NNGError.Kind, String)] = [
            (.objectClosed, .objectClosed, "ECLOSED"), (.invalidValue, .invalidValue, "EINVAL"),
            (.wouldBlock, .wouldBlock, "EAGAIN"), (.interrupted, .interrupted, "EINTR"),
        ]
        for (code, kind, name) in names {
            #expect(code.kind == kind && kind.rawValue == name)
        }
    }

    @Test func theABIsOwnCodesAreNotThoseFour() {
        #expect(NNGError.Code.closed.kind == .closed)
        #expect(NNGError.Code.inval.kind == .invalidArgument)
        #expect(NNGError.Code.panic.kind == .panic)
        #expect(NNGError.Code.intr.kind == .interrupted)
    }

    @Test func aCallersOwnWaitGivingUpIsATimeout() {
        // The ABI's EAGAIN is not the library's ETIMEDOUT (a bound the
        // library kept ran out) but means the same to the caller of a
        // blocking receive; a Swift caller's own wait ends with
        // CancellationError and never sees it.
        #expect(NNGError.Code.again.kind == .timedOut)
    }

    @Test func aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        let failure = NNGError(code: NNGError.Code(rawValue: 4242), message: "from a newer library", condition: nil)
        #expect(failure.kind == .nngError && failure.message == "from a newer library" && failure.code.rawValue == 4242)
    }

    @Test func nothingIsStrippedThatIsNotThePrefix() {
        #expect(NNGError(code: .invalidValue, message: "max_ttl is zero", condition: "NNG_EINVAL").message == "max_ttl is zero")
        #expect(NNGError(code: .state, message: "", condition: "NNG_ESTATE").message == NNGError.Code.state.description)
    }

    @Test func aReceiveThatWouldBlockIsNNGsEAGAIN() {
        let failure = NNGError.wouldBlock
        #expect(failure.kind == .wouldBlock && failure.code == .wouldBlock && failure.condition == "NNG_EAGAIN")
        #expect(failure.kind != .timedOut)
    }

    @Test func aRefusedTransportCarriesTheReasonAndItsNNGName() throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let failure = try #require(nngError(sync: { try socket.dialNowait("ws://127.0.0.1:1") }))
        let condition = try #require(failure.condition)
        #expect(condition.hasPrefix("NNG_E") && !failure.message.hasPrefix(condition) && !failure.message.isEmpty)
    }

    @Test func theABICodesAreNotConfusedWithAnEarlierFailure() throws {
        // An earlier failure leaves a record on the thread; the ABI's own
        // codes must not read it, whether the library returned them or the
        // Swift side.
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let socket = try PullSocket(context)
        _ = try? socket.dialNowait("ws://127.0.0.1:1")
        let nul = try #require(nngError(sync: { try socket.dialNowait("inproc://a\0b") }))
        #expect(nul.kind == .invalidArgument && !nul.message.contains("ws") && nul.condition == nil && nul.message.contains("URL"))
        socket.close()
        _ = try? socket.dialNowait("ws://127.0.0.1:1")
        let closed = try #require(nngError(sync: { try socket.dialNowait("inproc://closed") }))
        #expect(closed.kind == .closed && !closed.message.contains("ws") && closed.condition == nil)
        #expect(Lib.inval("").message == NNGError.Code.inval.description)
    }
}

@Suite struct OptionTests {
    @Test func theOptionTableAnswersForEveryNameItCarries() {
        let rows = NNGOption.all
        #expect(rows.count >= 50)
        for row in rows {
            #expect(row.name.hasPrefix("NNG_OPT_") && !row.note.isEmpty, "\(row)")
            if row.honoured {
                #expect(row.refusal == nil && row.honouredBy?.isEmpty == false, "an honoured row with a refusal or nothing that honours it: \(row)")
            } else {
                #expect(row.refusal?.isEmpty == false && row.honouredBy == nil, "a refused row without a reason: \(row)")
            }
        }
    }

    @Test func theTableIsTheLibrarysFiftyRowsHonouredAndRefused() {
        #expect(NNGOption.all.count == 50 && NNGOption.all.filter(\.honoured).count == 34)
        #expect(Set(NNGOption.all.map(\.scope)) == Set(Scope.allCases))
    }

    @Test func aNameNNGDoesNotHaveIsNotInTheTable() throws {
        let row = try #require(NNGOption.named("NNG_OPT_RECVMAXSZ"))
        #expect(row.honoured && row.name == "NNG_OPT_RECVMAXSZ")
        #expect(NNGOption.named("NNG_OPT_INVENTED") == nil && NNGOption.named("NNG_OPT\0RECVMAXSZ") == nil)
        try NNGOption.requireHonoured("NNG_OPT_RECVMAXSZ")
        #expect(nngError(sync: { try NNGOption.requireHonoured("NNG_OPT_INVENTED") })?.kind == .invalidValue)
    }

    @Test func aRefusedOptionSaysWhy() throws {
        let zerotier = try #require(NNGOption.named("NNG_OPT_ZT_HOME"))
        #expect(!zerotier.honoured && zerotier.refusal?.contains("experimental") == true)
        let websocket = try #require(NNGOption.named("NNG_OPT_WS_PROTOCOL"))
        #expect(!websocket.honoured && websocket.refusal?.contains("transport") == true)
        let refused = try #require(nngError(sync: { try NNGOption.requireHonoured("NNG_OPT_ZT_HOME") }))
        #expect(refused.kind == .notSup && refused.message.contains("experimental"))
    }

    @Test(arguments: [
        SocketOptions(maxPipes: 0),
        SocketOptions(handshakeTimeout: .zero),
        SocketOptions(maxAddresses: 0),
        SocketOptions(maxPipesPerPeer: 0),
        SocketOptions(maxTLSHandshakes: 0),
        SocketOptions(messageTimeout: .zero),
        SocketOptions(idleTimeout: .zero),
        SocketOptions(resendTime: .zero),
        SocketOptions(maxTTL: 0),
        SocketOptions(maxTTL: 256),
        SocketOptions(sendDepth: maxQueueDepth + 1),
        SocketOptions(recvDepth: maxQueueDepth + 1),
        SocketOptions(reconnectMin: .seconds(2), reconnectMax: .seconds(1)),
    ])
    func anImpossibleConfigurationIsRefusedAtConfigurationTime(options: SocketOptions) throws {
        let failure = try #require(nngError(sync: { try options.validate() }))
        #expect(failure.kind == .invalidValue && failure.code == .invalidValue && !failure.message.isEmpty, "\(options)")
        #expect(nngError(sync: { try options.resolved() })?.code == .invalidValue)
    }

    @Test func aNegativeValueIsRefusedNamingIt() {
        let options: [(String, SocketOptions)] = [
            ("recvTimeout", SocketOptions(recvTimeout: .seconds(-1))),
            ("sendTimeout", SocketOptions(sendTimeout: .seconds(-1))),
            ("reconnectMin", SocketOptions(reconnectMin: .seconds(-1))),
            ("surveyTime", SocketOptions(surveyTime: .seconds(-1))),
            ("idleTimeout", SocketOptions(idleTimeout: .seconds(-1))),
            ("sendDepth", SocketOptions(sendDepth: -1)),
            ("maxPipes", SocketOptions(maxPipes: -1)),
            ("maxTTL", SocketOptions(maxTTL: -1)),
        ]
        for (name, options) in options {
            let failure = nngError(sync: { try options.validate() })
            #expect(failure?.kind == .invalidArgument && failure?.message.contains(name) == true, "\(name): \(String(describing: failure))")
        }
    }

    @Test func theConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable() throws {
        let defaults = try SocketOptions().resolved()
        #expect(defaults.maxPipesPerPeer == 256 && defaults.messageTimeout == nil && defaults.idleTimeout == nil)
        let tuned = try SocketOptions(
            maxPipesPerPeer: 8, maxTLSHandshakes: 4, messageTimeout: .milliseconds(2500), idleTimeout: .seconds(30)
        ).resolved()
        #expect(tuned.maxPipesPerPeer == 8 && tuned.maxTLSHandshakes == 4)
        #expect(tuned.messageTimeout == .milliseconds(2500) && tuned.idleTimeout == .seconds(30))
    }

    @Test func theDefaultsAreTheLibrarysOwnNumbers() throws {
        let defaults = try SocketOptions().resolved()
        #expect(defaults.recvMaxSize == defaultRecvMaxSize && defaults.maxPipes == defaultMaxPipes)
        #expect(defaults.surveyTime == defaultSurveyTime && defaults.resendTime == defaultResendTime)
        #expect(defaults.handshakeTimeout == defaultHandshakeTimeout && defaults.subPreferNew == true)
        // NNG's default is to wait forever, and the depths are the
        // protocol's own.
        #expect(defaults.sendTimeout == nil && defaults.recvTimeout == nil)
        #expect(defaults.sendDepth == nil && defaults.recvDepth == nil)
        #expect(defaults.reconnectMin == .milliseconds(100) && defaults.reconnectMax == .zero && defaults.maxTTL == 8)
        #expect(defaults.maxAddresses == 8 && defaults.maxTLSHandshakes == 64)
        #expect(nngMaxTTL == 15 && specMaxTTL == 255 && maxAddrLen == 128 && pipeQueueCapacity == 1024)
        #expect(defaultMaxSockets == 1023 && maxQueueDepth == 8192 && defaultCloseBudget == .seconds(1))
    }

    @Test func everyOptionIsReadBackAsWritten() throws {
        // The library's values, so every property is readable: the PyO3
        // binding had no getter for six of them.
        let tls = TLS(serverName: "localhost", authMode: .none)
        let options = SocketOptions(
            recvMaxSize: 4096, sendDepth: 16, recvDepth: 32, sendTimeout: .milliseconds(1500),
            recvTimeout: .milliseconds(2500), reconnectMin: .milliseconds(250), reconnectMax: .seconds(4), maxPipes: 64,
            handshakeTimeout: .seconds(3), maxAddresses: 4, maxPipesPerPeer: 8, maxTLSHandshakes: 2,
            messageTimeout: .seconds(5), idleTimeout: .seconds(60), subPreferNew: false, resendTime: .seconds(7),
            maxTTL: 4, surveyTime: .milliseconds(500), subscribe: [Data("a"), Data("b")], tls: tls)
        let read = try options.resolved()
        #expect(read.recvMaxSize == 4096 && read.sendDepth == 16 && read.recvDepth == 32)
        #expect(read.sendTimeout == .milliseconds(1500) && read.recvTimeout == .milliseconds(2500))
        #expect(read.reconnectMin == .milliseconds(250) && read.reconnectMax == .seconds(4) && read.maxPipes == 64)
        #expect(read.handshakeTimeout == .seconds(3) && read.maxAddresses == 4 && read.maxPipesPerPeer == 8)
        #expect(read.maxTLSHandshakes == 2 && read.messageTimeout == .seconds(5) && read.idleTimeout == .seconds(60))
        #expect(read.subPreferNew == false && read.resendTime == .seconds(7) && read.maxTTL == 4)
        #expect(read.surveyTime == .milliseconds(500) && read.subscribe == [Data("a"), Data("b")])
        #expect(read.tls?.serverName == "localhost" && read.tls?.authMode == AuthMode.none)
    }

    @Test func zeroIsAValueWhereNoneAndZeroDiffer() throws {
        // recvMaxSize 0 is unlimited, a depth of 0 a rendezvous, a timeout
        // of 0 does not wait.
        let read = try SocketOptions(recvMaxSize: 0, sendDepth: 0, recvTimeout: .zero).resolved()
        #expect(read.recvMaxSize == 0 && read.sendDepth == 0 && read.recvTimeout == .zero)
    }

    @Test func millisecondsRoundNotTruncate() throws {
        for (given, want) in [
            (Duration.microseconds(400), Duration.zero), (.microseconds(600), .milliseconds(1)),
            (.milliseconds(1500), .milliseconds(1500)),
        ] {
            #expect(try SocketOptions(recvTimeout: given).resolved().recvTimeout == want, "\(given)")
        }
    }

    @Test func aNegativeCloseBudgetIsRefusedNotAPanic() {
        let failure = nngError(sync: { try Context(closeBudget: .seconds(-1)) })
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("closeBudget") == true)
    }

    @Test func aContextOfNoWorkerThreadsIsRefusedByTheLibrary() {
        let failure = nngError(sync: { try Context.owned(workerThreads: 0) })
        #expect(failure?.kind == .invalidValue && failure?.code == .invalidValue && failure?.condition == "NNG_EINVAL")
    }

    @Test func theCountsAreNotNegative() {
        #expect(nngError(sync: { try Context(maxSockets: -1) })?.kind == .invalidArgument)
        #expect(nngError(sync: { try Context(workerThreads: -1) })?.kind == .invalidArgument)
        #expect(nngError(sync: { try Context.owned(workerThreads: -1) })?.kind == .invalidArgument)
    }

    @Test func endpointOptionsAreAReceiveLimitOrTheSockets() throws {
        #expect(EndpointOptions().recvMaxSize == nil && EndpointOptions(recvMaxSize: 0).recvMaxSize == 0)
        for options in [EndpointOptions(), EndpointOptions(recvMaxSize: 64)] {
            let built = try options.build()
            var limit: UInt64 = 0
            let status = weida_nng_endpoint_options_recv_max_size(built, &limit)
            #expect(status == (options.recvMaxSize == nil ? 0 : 1) && (status == 0 || limit == 64))
            weida_nng_endpoint_options_drop(built)
        }
        #expect(EndpointOptions(recvMaxSize: 64).description == "EndpointOptions(recvMaxSize: 64)")
    }
}

@Suite struct ValueTests {
    @Test func tlsDefaultsToRequiredAuthenticationAndNothingElse() throws {
        let terms = TLS()
        #expect(terms.authMode == .required && terms.authMode.description == "required")
        #expect(terms.ca.isEmpty && terms.caPEM.isEmpty && terms.caFiles.isEmpty && terms.identity == nil && terms.serverName == nil)
        // Required needs an authority, even on a listener.
        let failure = try #require(nngError(sync: { try terms.validate(listening: true) }))
        #expect(failure.kind == .invalidValue && failure.message.contains("CA"))
    }

    @Test func aCAThatHoldsNoPEMCertificateIsRefusedWhereItIsBuilt() {
        let terms = TLS(caPEM: [Data("this is not a certificate")])
        #expect(nngError(sync: { try terms.validate(listening: false) })?.kind == .invalidValue)
        #expect(nngError(sync: { try SocketOptions(tls: terms).validate() })?.kind == .invalidValue)
    }

    @Test func aListenerNeedsACertificate() {
        #expect(nngError(sync: { try TLS(authMode: .none).validate(listening: true) })?.kind == .invalidValue)
        // A dialler that verifies nothing needs nothing.
        #expect((try? TLS(authMode: .none).validate(listening: false)) != nil)
    }

    @Test func aKeyThatIsNoKeyIsRefused() {
        let terms = TLS(identity: .pem(certificates: Data("no certificate"), privateKey: Data("no key")), authMode: .none)
        #expect(nngError(sync: { try terms.validate(listening: true) })?.kind == .invalidValue)
        #expect(nngError(sync: { try TLS(identity: .certificates([], privateKey: ephemeralKey())).validate(listening: true) })?.kind == .invalidArgument)
    }

    @Test func theServerNameIsAStringWithoutANUL() {
        let failure = nngError(sync: { try TLS(serverName: "local\0host", authMode: .none).validate(listening: false) })
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("server name") == true)
    }

    @Test func theKeyIsWriteOnly() {
        let terms = TLS(identity: .pem(certificates: Data("-----BEGIN CERTIFICATE-----"), privateKey: Data("-----BEGIN PRIVATE KEY-----")), serverName: "localhost")
        #expect(!terms.description.contains("BEGIN") && terms.description.contains("identity: true"))
    }

    @Test func theAuthModesAreTheLibrarysNumbers() {
        #expect(AuthMode.none.rawValue == WEIDA_NNG_TLS_AUTH_MODE_NONE)
        #expect(AuthMode.optional.rawValue == WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL)
        #expect(AuthMode.required.rawValue == WEIDA_NNG_TLS_AUTH_MODE_REQUIRED)
    }

    @Test func aMessageIsAHeaderAndABody() {
        let message = Message(Data("body"), header: Data([0, 0, 0, 1]))
        #expect(message == Message(Data("body"), header: Data([0, 0, 0, 1])) && message != Message(Data("body")))
        #expect(Message() == Message(Data(), header: Data()))
        #expect(message.description == "Message(header: 4 bytes, body: 4 bytes)")
    }

    @Test(arguments: [Message(Data("body"), header: Data([0, 0, 0, 7])), Message()])
    func aMessageRoundTripsThroughTheLibrary(message: Message) throws {
        #expect(Message(taking: try message.build()) == message)
    }

    @Test func aBroadcastCountsBothNumbers() {
        let broadcast = Broadcast(queued: 2, dropped: 1)
        #expect(broadcast == Broadcast(queued: 2, dropped: 1) && broadcast.description == "Broadcast(queued: 2, dropped: 1)")
    }

    @Test func theProtocolNamesAreTheElevenTheLibraryHas() {
        #expect(Set(SPProtocol.library) == Set(SPProtocol.allCases.map(\.rawValue)) && SPProtocol.library.count == 11)
        for wire in SPProtocol.library {
            let known = SPProtocol(rawValue: wire)
            #expect(known.flatMap { SPProtocol(name: $0.name) } == known, "\(wire)")
        }
        #expect(SPProtocol.allCases.map(\.name).sorted() == [
            "bus", "pair0", "pair1", "pub", "pull", "push", "rep", "req", "respondent", "sub", "surveyor",
        ])
        // NNG's pair is this package's pair0.
        #expect(SPProtocol(name: "pair") == nil && SPProtocol.pair0.description == "pair0")
    }

    @Test func theProtocolConstantsAreTheWireValues() {
        #expect(SPProtocol.req.rawValue == 0x30 && SPProtocol.rep.rawValue == 0x31)
        #expect(SPProtocol.pair1.rawValue == 0x11 && SPProtocol.bus.rawValue == 0x70)
        #expect(SPProtocol.pair0.rawValue == WEIDA_NNG_PROTOCOL_PAIR0 && SPProtocol.respondent.rawValue == WEIDA_NNG_PROTOCOL_RESPONDENT)
    }

    @Test func theRolesScopesAndEventKindsAreTheLibrarysConstants() {
        #expect(Role.dial.rawValue == WEIDA_NNG_ROLE_DIAL && Role.listen.rawValue == WEIDA_NNG_ROLE_LISTEN)
        #expect(Scope.socket.rawValue == WEIDA_NNG_SCOPE_SOCKET && Scope.transport.rawValue == WEIDA_NNG_SCOPE_TRANSPORT)
        #expect(PipeEventKind.addPre.rawValue == WEIDA_NNG_PIPE_EV_ADD_PRE && PipeEventKind.remPost.rawValue == WEIDA_NNG_PIPE_EV_REM_POST)
        #expect(PipeEventKind.allCases.map(\.description) == ["add_pre", "add_post", "rem_post"])
    }
}

@Suite struct SurfaceTests {
    @Test func everySocketTypeHasTheMethodsOfWhatItsProtocolDoes() {
        // NNG's direction table is the classes' methods: each line compiles
        // only where the method exists with this shape (a call the protocol
        // does not have, a PUB's recv, does not compile), and what waits is
        // async where what never waits is not.
        let _: (ReqSocket) -> (Data) async throws -> Void = ReqSocket.send
        let _: (ReqSocket) -> () async throws -> Data = ReqSocket.recv
        let _: (RepSocket) -> () async throws -> Data = RepSocket.recv
        let _: (PushSocket) -> (Data) throws -> Void = PushSocket.sendNowait
        let _: (PullSocket) -> () throws -> Data = PullSocket.recvNowait
        let _: (PubSocket) -> (Data) throws -> Broadcast = PubSocket.send
        let _: (SubSocket) -> (Data) throws -> Void = SubSocket.subscribe
        let _: (Pair0Socket) -> () throws -> Data = Pair0Socket.recvNowait
        let _: (Pair1Socket) -> (Data) throws -> Void = Pair1Socket.sendNowait
        let _: (SurveyorSocket) -> () throws -> SurveyContext = SurveyorSocket.context
        let _: (RespondentSocket) -> () throws -> ReplyContext = RespondentSocket.context
        let _: (BusSocket) -> (Data) throws -> Broadcast = BusSocket.send
        let _: (RawSocket) -> (Message) throws -> Broadcast = RawSocket.sendToAll
        let _: (RawSocket) -> () async throws -> (pipe: UInt32, message: Message) = RawSocket.recv
        let _: (Socket) -> (String, EndpointOptions?) async throws -> String = Socket.dial
        let _: (Socket) -> (String) throws -> String = Socket.dialNowait
        let _: (Context) -> () async throws -> Int = Context.shutdown
        let _: (RawSocket, RawSocket) async throws -> (forwarded: UInt64, dropped: UInt64) = device
    }

    @Test func theAmbientReactorIsAbsent() {
        let failure = nngError(sync: { try Context.current() })
        #expect(failure?.kind == .state && failure?.message.contains("reactor") == true)
    }

    @Test func sharingAReactorIsRefusedWithAReason() throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let failure = nngError(sync: { try Context.sharing(context) })
        #expect(failure?.kind == .notSup && failure?.message.contains("reactor") == true)
    }

    @Test func aContextReadsItsConfigurationBack() throws {
        let context = try Context(maxSockets: 7, workerThreads: 2, closeBudget: .milliseconds(250))
        defer { context.close() }
        #expect(context.maxSockets == 7 && context.workerThreads == 2 && context.closeBudget == .milliseconds(250))
        #expect(try context.socketCount == 0 && !context.isClosed && context.maxInprocNameBytes > 0)
        #expect(context.description == "Context(sockets: 0, maxSockets: 7)")
        let zero = try Context(closeBudget: .zero)
        defer { zero.close() }
        #expect(zero.closeBudget == .zero)
    }

    @Test func theDefaultsAreTheLibrarys() throws {
        let context = try Context()
        defer { context.close() }
        #expect(context.maxSockets == defaultMaxSockets && context.closeBudget == defaultCloseBudget && context.workerThreads >= 1)
    }

    @Test func ownedIsTheConstructorWithItsWorkerThreads() throws {
        let context = try Context.owned(workerThreads: 1)
        defer { context.close() }
        #expect(context.workerThreads == 1)
    }

    @Test func aClosedContextRefusesASocketWithClosed() throws {
        let context = try Context(workerThreads: 1)
        context.close()
        #expect(nngError(sync: { try PullSocket(context) })?.kind == .closed)
        #expect(nngError(sync: { try context.socketCount })?.kind == .closed)
        #expect(context.isClosed && context.description == "Context(closed, maxSockets: \(defaultMaxSockets))")
    }

    @Test func aClosedHandleRefusesUseWithClosed() async throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let socket = try PullSocket(context)
        socket.close()
        socket.close()
        #expect(socket.isClosed)
        #expect(nngError(sync: { try socket.recvNowait() })?.kind == .closed)
        #expect(await nngError { try await socket.recv() }?.kind == .closed)
        #expect(nngError(sync: { try socket.pipes() })?.kind == .closed)
        #expect(nngError(sync: { try socket.pipeCount })?.kind == .closed)
        #expect(nngError(sync: { try socket.protocol })?.kind == .closed)
        #expect(nngError(sync: { try socket.pipeEvents() })?.kind == .closed)
        #expect(socket.description == "PullSocket(closed)")
    }

    @Test func aSocketReportsItsProtocolAndName() throws {
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let sockets: [(Socket, SPProtocol)] = [
            (try ReqSocket(context), .req), (try RepSocket(context), .rep), (try PushSocket(context), .push),
            (try PullSocket(context), .pull), (try PubSocket(context), .pub), (try SubSocket(context), .sub),
            (try Pair0Socket(context), .pair0), (try Pair1Socket(context), .pair1),
            (try SurveyorSocket(context), .surveyor), (try RespondentSocket(context), .respondent),
            (try BusSocket(context), .bus), (try RawSocket(context, protocol: .bus), .bus),
        ]
        defer { sockets.forEach { $0.0.close() } }
        #expect(try context.socketCount == 12)
        for (socket, wire) in sockets {
            let name = String(describing: type(of: socket))
            #expect(try socket.protocol == wire && socket.description == "\(name)(\(wire.name), pipes: 0)")
        }
    }

    @Test func everyHandleTypeHasClose() throws {
        // Each line compiles only where the type has `close()`.
        let _: (Context) -> () -> Void = Context.close
        let _: (Socket) -> () -> Void = Socket.close
        let _: (SocketContext) -> () -> Void = SocketContext.close
        let _: (PipeEvents) -> () -> Void = PipeEvents.close
        let _: (PipeEvent) -> () -> Void = PipeEvent.close
        let context = try Context(workerThreads: 1)
        let socket = try ReqSocket(context)
        let transaction = try socket.context()
        let gate = try socket.pipeEvents()
        transaction.close()
        gate.close()
        socket.close()
        context.close()
        #expect(transaction.description == "ReqContext(closed)" && gate.description == "PipeEvents(closed)")
        #expect(socket.isClosed && context.isClosed)
    }
}

/// A throwaway P-256 private key, made in memory.
func ephemeralKey() throws -> SecKey {
    let attributes: [CFString: Any] = [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeySizeInBits: 256]
    var error: Unmanaged<CFError>?
    guard let key = SecKeyCreateRandomKey(attributes as CFDictionary, &error) else {
        throw PeerFailure(description: "SecKeyCreateRandomKey: \(String(describing: error))")
    }
    return key
}
