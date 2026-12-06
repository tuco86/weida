// The unit tier: the AMQP codec of the values the library carries as bytes
// (exact encodings, a round trip of every shape, the compact forms a peer
// sends; the Python package's tests/unit/test_amqp_value.py), and the
// values that cross the boundary built and read back through the library
// in this process: a message encoded and decoded, a terminus encoded and
// decoded, an outcome made and read (test_values.py and BEAM's additions).
// No socket: the library's builders are the ones a send uses, and a
// message's octets are what a delivery's payload is.

import Foundation
import Testing

@testable import WeidaAMQP

func octets(_ bytes: [UInt8]) -> Data {
    Data(bytes)
}

func be64(_ value: UInt64) -> [UInt8] {
    (0..<8).reversed().map { UInt8(truncatingIfNeeded: value >> ($0 * 8)) }
}

@Suite struct CodecTests {
    @Test func theScalarsEncodeAsTheSpecificationHasThem() throws {
        let uuid = UUID(uuid: (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1))
        let cases: [(AMQPValue, [UInt8])] = [
            (.null, [0x40]),
            (true, [0x41]),
            (false, [0x42]),
            (-2, [0x81] + be64(UInt64(bitPattern: -2))),
            (.ulong(1 << 63), [0x80] + be64(1 << 63)),
            (1.5, [0x82] + be64((1.5 as Double).bitPattern)),
            ("a", [0xA1, 1, 0x61]),
            (.symbol("a"), [0xA3, 1, 0x61]),
            (.binary(Data("ab")), [0xA0, 2, 0x61, 0x62]),
            (.uuid(uuid), [0x98] + [UInt8](repeating: 0, count: 15) + [1]),
            ([], [0x45]),
            (.byte(-1), [0x51, 0xFF]),
            (.short(-1), [0x61, 0xFF, 0xFF]),
            (.int(1), [0x71, 0, 0, 0, 1]),
            (.ubyte(7), [0x50, 7]),
            (.ushort(7), [0x60, 0, 7]),
            (.uint(7), [0x70, 0, 0, 0, 7]),
            (.float(1), [0x72, 0x3F, 0x80, 0, 0]),
            (.char("a"), [0x73, 0, 0, 0, 0x61]),
            (.timestamp(Date(timeIntervalSince1970: 1_700_000_000)), [0x83] + be64(1_700_000_000_000)),
            (.decimal32(octets([1, 2, 3, 4])), [0x74, 1, 2, 3, 4]),
        ]
        for (value, want) in cases {
            #expect(try value.encoded() == Data(want), "\(value)")
        }
    }

    @Test func aLongStringTakesTheFourOctetLength() throws {
        let text = String(repeating: "x", count: 300)
        let encoded = try AMQPValue.string(text).encoded()
        #expect(encoded.prefix(5) == octets([0xB1, 0, 0, 0x01, 0x2C]))
        #expect(try AMQPValue.decode(encoded) == .string(text))
    }

    @Test func aMapOfAnnotationsHasSymbolKeys() throws {
        // String keys are symbols in an annotation-like section, strings
        // elsewhere.
        let annotations = try (["x-opt": 1] as AMQPValue).encoded(symbolKeys: true)
        #expect(annotations.first == 0xD1)
        #expect(annotations.range(of: octets([0xA3, 0x05]) + Data("x-opt")) != nil)
        let plain = try (["x-opt": 1] as AMQPValue).encoded()
        #expect(plain.range(of: octets([0xA1, 0x05]) + Data("x-opt")) != nil)
        let nested = try (["outer": ["inner": true]] as AMQPValue).encoded(symbolKeys: true)
        #expect(nested.range(of: octets([0xA3, 0x05]) + Data("inner")) != nil, "the keys of a nested map")
    }

    @Test func aValueSurvivesARoundTrip() throws {
        let values: [AMQPValue] = [
            .null, true, false, 0, .long(.min), .ulong(.max), 3.25, .float(0.5),
            "text", "ünïcode", .symbol("sym"), .binary(octets([0, 0xFF])), .binary(Data()),
            .byte(-8), .short(-16), .int(-32), .ubyte(8), .ushort(16), .uint(32),
            .char("☺"), .timestamp(Date(timeIntervalSince1970: 1_700_000_000.123)),
            .uuid(UUID(uuid: (1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))),
            .decimal64(Data(count: 8)), .decimal128(Data(count: 16)),
            [1, "two", [3.0, .null]],
            .described(.ulong(7), "x"),
            .string(String(repeating: "y", count: 300)),
        ]
        for value in values {
            #expect(try AMQPValue.decode(value.encoded()) == value, "\(value)")
        }
        let maps: [(AMQPValue, AMQPValue)] = [
            (["a": 1, "b": [true]], [.symbol("a"): 1, .symbol("b"): [true]]),
            ([.symbol("k"): .described(.symbol("d"), [1, 2])], [.symbol("k"): .described(.symbol("d"), [1, 2])]),
            ([.binary(Data("key")): 1, [1]: "list key"], [.binary(Data("key")): 1, [1]: "list key"]),
            (["outer": ["inner": 1]], [.symbol("outer"): [.symbol("inner"): 1]]),
        ]
        for (value, symbolKeyed) in maps {
            #expect(try AMQPValue.decode(value.encoded(symbolKeys: true)) == symbolKeyed, "\(value)")
            #expect(try AMQPValue.decode(value.encoded()) == value, "\(value)")
        }
    }

    @Test func theCompactEncodingsAPeerSendsAreRead() throws {
        let cases: [([UInt8], AMQPValue)] = [
            ([0x43], .uint(0)),
            ([0x44], .ulong(0)),
            ([0x52, 0x05], .uint(5)),
            ([0x55, 0xFE], .long(-2)),
            ([0x54, 0xFE], .int(-2)),
            ([0x56, 0x01], true),
            ([0x53, 0x24], .ulong(0x24)),
            ([0xC0, 0x03, 0x01, 0x52, 0x07], [.uint(7)]),
            ([0xC1, 0x05, 0x02, 0x52, 0x01, 0x52, 0x02], .map([.uint(1): .uint(2)])),
            ([0x83] + be64(1_700_000_000_000), .timestamp(Date(timeIntervalSince1970: 1_700_000_000))),
            ([0x73, 0, 0, 0x26, 0x3A], .char("\u{263a}")),
        ]
        for (bytes, want) in cases {
            #expect(try AMQPValue.decode(octets(bytes)) == want, "\(bytes)")
        }
    }

    @Test func anArrayIsAList() throws {
        // array8 of three smalluints: size 5 (count, constructor, three
        // elements).
        #expect(try AMQPValue.decode(octets([0xE0, 0x05, 0x03, 0x52, 0x01, 0x02, 0x03])) == [.uint(1), .uint(2), .uint(3)])
        // An array of sym8, as capabilities arrive.
        let symbols = octets([0xE0, 0x07, 0x02, 0xA3, 0x01, 0x61, 0x02, 0x62, 0x63])
        #expect(try AMQPValue.decode(symbols) == [.symbol("a"), .symbol("bc")])
        // A described array of two list0, whose elements take no octets:
        // each element described.
        let described = octets([0xE0, 0x05, 0x02, 0x00, 0x53, 0x24, 0x45])
        #expect(try AMQPValue.decode(described) == [.described(.ulong(0x24), []), .described(.ulong(0x24), [])])
    }

    @Test func aSymbolKeyIsFoundByItsText() throws {
        let value = try AMQPValue.decode((["x": 1, .binary(Data("b")): 2] as AMQPValue).encoded(symbolKeys: true))
        guard case .map(let map) = value else {
            Issue.record("\(value) is no map")
            return
        }
        #expect(map.keys.first == AMQPValue.symbol("x"))
        #expect(map["x"] == 1 && map[.symbol("x")] == 1, "a string and a symbol of the same text are one key")
        #expect(map[.binary(Data("b"))] == 2)
        #expect(map["y"] == nil)
        #expect(value[map: "x"] == 1)
    }

    @Test func aMapIsEditedInPlace() {
        var map: AMQPMap = ["a": 1]
        map["a"] = 2
        map["b"] = 3
        map[.symbol("a")] = nil
        #expect(map == ["b": 3])
    }

    @Test func octetsThatAreNotOneValueAreRefused() {
        let bad: [[UInt8]] = [
            [],
            [0xA1, 0x05, 0x61, 0x62],
            [0x81, 0x00],
            [0xD0, 0, 0, 0, 0x10, 0, 0, 0, 0x01],
            [0x40, 0x40],
            [0x01],
            [0xC1, 0x02, 0x01, 0x40],
            [0xA1, 0x01, 0xFF],
            [0x73, 0, 0, 0xD8, 0],
        ]
        for bytes in bad {
            #expect(amqpError(sync: { try AMQPValue.decode(octets(bytes)) })?.kind == .decode, "\(bytes)")
        }
    }

    @Test func whatHasNoEncodingIsRefusedNamingWhy() {
        let symbol = amqpError(sync: { try AMQPValue.symbol("ü").encoded() })
        #expect(symbol?.kind == .invalidArgument && symbol?.message.contains("ASCII") == true)
        let decimal = amqpError(sync: { try AMQPValue.decimal32(Data(count: 3)).encoded() })
        #expect(decimal?.kind == .invalidArgument && decimal?.message.contains("4 octets") == true)
    }
}

/// `message` encoded by the library and decoded again.
func sections(_ message: Message) throws -> Sections {
    try Sections.decode(message.encoded())
}

@Suite struct MessageTests {
    @Test func bytesAreOneDataSection() throws {
        let read = try sections(Message(.bytes(Data("an order"))))
        #expect(read.body == .data([Data("an order")]) && read.body.joinedData == Data("an order"))
        #expect(read.header == nil && read.properties == nil && read.applicationProperties == nil && read.footer == nil)
    }

    @Test func aTextBodyIsAnAmqpValueString() throws {
        let read = try sections(Message(.text("an order")))
        #expect(read.body == .value("an order") && read.body.kind == .value)
    }

    @Test func aValueBodyIsAnyValue() throws {
        let value: AMQPValue = ["a": [1, 2.5, .null], "b": .binary(Data("x"))]
        #expect(try sections(Message(.value(value))).body == .value(value))
    }

    @Test func dataSectionsKeepTheirBoundaries() throws {
        let read = try sections(Message(.data([Data("a"), Data("bc"), Data()])))
        #expect(read.body == .data([Data("a"), Data("bc"), Data()]) && read.body.joinedData == Data("abc"))
    }

    @Test func sequenceSectionsAreListsEachKept() throws {
        let read = try sections(Message(.sequence([[1, "x"], [true], []])))
        #expect(read.body == .sequence([[1, "x"], [true], []]) && read.body.kind == .sequence)
    }

    @Test func aMessageNeedsOneBody() {
        for body in [Body.empty, .data([]), .sequence([])] {
            #expect(amqpError(sync: { try Message(body).encoded() })?.kind == .invalidArgument, "\(body)")
        }
        #expect(amqpError(sync: { try Message(.empty).encoded() })?.message.contains("needs a body") == true)
    }

    @Test func durableIsAHeaderAndTheDefaultsSendNone() throws {
        let header = try sections(Message(.bytes(Data("x")), durable: true)).header
        #expect(header?.durable == true && header?.priority == 4 && header?.ttl == nil, "priority 4 is the specification's default")
        #expect(try sections(Message(.bytes(Data("x")))).header == nil, "no header for the defaults")
    }

    @Test func everyHeaderField() throws {
        let read = try sections(Message(.bytes(Data("x")), priority: 7, ttl: .milliseconds(1500), firstAcquirer: true, deliveryCount: 2))
        #expect(read.header == Header(durable: false, priority: 7, ttl: .milliseconds(1500), firstAcquirer: true, deliveryCount: 2))
    }

    @Test func everyProperty() throws {
        let read = try sections(
            Message(
                .bytes(Data("x")), messageID: "m-1", userID: Data("guest"), to: "/queues/in", subject: "order",
                replyTo: "/queues/out", correlationID: 7, contentType: "text/plain", contentEncoding: "gzip",
                absoluteExpiryTime: Date(timeIntervalSince1970: 2), creationTime: Date(timeIntervalSince1970: 1),
                groupID: "g", groupSequence: 3, replyToGroupID: "rg"))
        var want = Properties()
        want.messageID = "m-1"
        want.correlationID = 7
        want.userID = Data("guest")
        want.to = "/queues/in"
        want.subject = "order"
        want.replyTo = "/queues/out"
        want.contentType = "text/plain"
        want.contentEncoding = "gzip"
        want.groupID = "g"
        want.replyToGroupID = "rg"
        want.groupSequence = 3
        want.absoluteExpiryTime = Date(timeIntervalSince1970: 2)
        want.creationTime = Date(timeIntervalSince1970: 1)
        #expect(read.properties == want)
    }

    @Test func anIdentifierIsOneOfFourTypes() throws {
        let uuid = UUID(uuid: (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x12, 0x34))
        for id in [MessageID.string("s"), .ulong(5), .binary(Data("b")), .uuid(uuid), .binary(Data())] {
            #expect(try sections(Message(.bytes(Data()), messageID: id)).properties?.messageID == id, "\(id)")
            #expect(try sections(Message(.bytes(Data()), correlationID: id)).properties?.correlationID == id, "\(id)")
        }
    }

    @Test func aTimeIsMillisecondsSinceTheEpoch() throws {
        let moment = Date(timeIntervalSince1970: 1_767_323_045.6789)
        let read = try sections(Message(.bytes(Data()), creationTime: moment)).properties?.creationTime
        #expect(read == Date(timeIntervalSince1970: 1_767_323_045.679), "rounded to the nearest millisecond")
    }

    @Test func applicationPropertiesKeepTheirOrderAndTypes() throws {
        let properties: AMQPMap = [
            "none": .null, "flag": true, "count": -3, "big": .ulong(.max), "ratio": 0.5, "text": "t",
            "sym": .symbol("s"), "bytes": .binary(Data("b")), "id": .uuid(UUID(uuid: (9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))),
            "small": .int(-1), "time": .timestamp(Date(timeIntervalSince1970: 0.005)), "c": .char("c"),
        ]
        #expect(try sections(Message(.bytes(Data()), applicationProperties: properties)).applicationProperties == properties)
    }

    @Test func aPropertyTheSectionCannotHoldIsRefused() {
        // Part 3 section 3.2.5: simple values only.
        let list = amqpError(sync: { try Message(.bytes(Data()), applicationProperties: ["k": [1]]).encoded() })
        #expect(list?.kind == .configuration, "a list")
        let key = amqpError(sync: { try Message(.bytes(Data()), applicationProperties: [1: 1]).encoded() })
        #expect(key?.kind == .invalidArgument, "a key that is no string")
    }

    @Test func annotationsAndTheFooterAreMapsWithSymbolKeys() throws {
        let read = try sections(
            Message(
                .bytes(Data()), applicationProperties: nil, messageAnnotations: ["x-opt-a": 1],
                deliveryAnnotations: ["x-opt-b": "two"], footer: ["x-opt-c": .binary(Data("sig"))]))
        #expect(read.messageAnnotations == [.symbol("x-opt-a"): 1])
        #expect(read.deliveryAnnotations?["x-opt-b"] == "two")
        #expect(read.footer?["x-opt-c"] == .binary(Data("sig")))
        #expect(read.footer?.keys == [.symbol("x-opt-c")])
    }

    @Test func aSectionThatCannotBeEncodedIsRefusedNamingIt() {
        let failure = amqpError(sync: { try Message(.bytes(Data()), footer: ["k": .symbol("ü")]).encoded() })
        #expect(failure?.kind == .invalidArgument && failure?.message.contains("footer") == true)
    }

    @Test func theBareMessageIsTheOctetsAfterTheDeliveryAnnotations() throws {
        let message = Message(
            .bytes(Data("x")), durable: true, subject: "s", applicationProperties: ["k": "v"],
            deliveryAnnotations: ["x-opt-hop": 1], footer: ["x-opt-sig": "f"])
        let encoded = try message.encoded()
        let read = try Sections.decode(encoded)
        let bare = try Message(.bytes(Data("x")), subject: "s", applicationProperties: ["k": "v"]).encoded()
        #expect(read.bareMessage == bare && read.length == encoded.count)
    }

    @Test func octetsThatAreNotAMessageAreADecodeFailure() {
        for bad in [octets([0x00, 0x53, 0x75, 0xA0, 0xFF]), Data("not amqp")] {
            #expect(amqpError(sync: { try Sections.decode(bad) })?.kind == .decode, "\(bad)")
        }
    }

    @Test func aDeliveryDecodesItsSectionsOnceAndKeepsThem() throws {
        let payload = try Message(.bytes(Data("once")), subject: "s").encoded()
        let delivery = Delivery(id: 0, tag: Data(), messageFormat: 0, settled: false, handle: 0, payload: payload)
        let first = try delivery.sections()
        #expect(first == (try delivery.sections()) && first.body.joinedData == Data("once"))
        let broken = Delivery(id: 0, tag: Data(), messageFormat: 0, settled: false, handle: 0, payload: octets([0x00, 0x53, 0x75, 0xA0, 0xFF]))
        for _ in 0..<2 {
            #expect(amqpError(sync: { try broken.sections() })?.kind == .decode, "nothing is kept, every call refuses")
        }
    }

    @Test func aMessageBuiltOnceIsTheSameEveryTime() throws {
        let message = Message(.text("again"), subject: "s")
        #expect(try message.encoded() == message.encoded())
    }
}

@Suite struct TerminusTests {
    @Test func aSourceWithEverythingSet() throws {
        let selector: AMQPValue = .described(.symbol("apache.org:selector-filter:string"), "color = 'red'")
        let source = Source(
            "/queues/in", durable: .unsettledState, expiryPolicy: .never, timeout: .seconds(60),
            dynamicNodeProperties: ["lifetime-policy": 1], distributionMode: .copy, filter: ["selector": selector],
            defaultOutcome: .described(.symbol("amqp:released:list"), []),
            outcomes: ["amqp:accepted:list", "amqp:released:list"], capabilities: ["queue"])
        var want = source
        want.filter = [.symbol("selector"): selector]
        want.dynamicNodeProperties = [.symbol("lifetime-policy"): 1]
        #expect(try Source.decode(source.encoded()) == want)
    }

    @Test func aDynamicTarget() throws {
        let back = try Target.decode(Target(dynamic: true, dynamicNodeProperties: ["lifetime-policy": 1], capabilities: ["temporary-queue"]).encoded())
        #expect(back.dynamic && back.address == nil && back.capabilities == ["temporary-queue"])
        #expect(back.dynamicNodeProperties?["lifetime-policy"] == 1)
    }

    @Test func whatIsNotSetReadsAsTheLibrarysDefault() throws {
        let back = try Source.decode(Source("q").encoded())
        #expect(back.durable == .notDurable && back.expiryPolicy == .sessionEnd && back.distributionMode == nil)
        #expect(back.filter == nil && back.timeout == .zero)
        let target = try Target.decode(Target().encoded())
        #expect(target.address == nil && target.durable == .notDurable, "the anonymous target")
    }

    @Test func aTerminusTimeoutIsWholeSeconds() throws {
        #expect(try Source.decode(Source("q", timeout: .milliseconds(1600)).encoded()).timeout == .seconds(2))
        #expect(amqpError(sync: { try Source(timeout: .seconds(-1)).encoded() })?.kind == .invalidArgument)
    }

    @Test func octetsThatAreNoTerminusAreRefused() {
        #expect(amqpError(sync: { try Source.decode(Data("no")) }) != nil)
    }
}

@Suite struct OutcomeTests {
    @Test func theFourOutcomesAnswerTheirTwoQuestions() throws {
        let cases: [(Disposition, OutcomeKind, Bool, Bool)] = [
            (.accepted, .accepted, false, false), (.rejected(), .rejected, false, true),
            (.released, .released, true, false), (.modified(), .modified, true, false),
        ]
        for (disposition, kind, redelivered, counted) in cases {
            let outcome = try disposition.read()
            #expect(outcome.kind == kind && outcome.mayBeRedelivered == redelivered, "\(kind)")
            #expect(outcome.incrementsDeliveryCount == counted && outcome.description == kind.rawValue, "\(kind)")
            #expect(try OutcomeKind.named(kind.rawValue) == kind)
        }
    }

    @Test func aRejectionCarriesItsReason() throws {
        let outcome = try Disposition.rejected(condition: "amqp:not-allowed", description: "no").read()
        #expect(outcome.error == Condition("amqp:not-allowed", description: "no"))
        #expect(outcome.error?.text == "amqp:not-allowed: no" && outcome.error?.kind == .notAllowed)
        #expect(try Disposition.rejected(condition: "amqp:not-allowed").read().error == Condition("amqp:not-allowed"))
        #expect(try Disposition.rejected().read().error == nil)
        #expect(amqpError(sync: { try Disposition.rejected(description: "why").read() })?.kind == .invalidArgument)
    }

    @Test func aModificationsFlagsAreTriState() throws {
        let unset = try Disposition.modified().read()
        #expect(unset.deliveryFailed == nil && unset.undeliverableHere == nil)
        let flagged = try Disposition.modified(deliveryFailed: true, undeliverableHere: false).read()
        #expect(flagged.deliveryFailed == true && flagged.undeliverableHere == false)
        #expect(flagged.incrementsDeliveryCount, "a failed delivery counts against a redelivery limit")
    }

    @Test func aModificationCarriesAnnotations() throws {
        let outcome = try Disposition.modified(messageAnnotations: ["x-opt": 1]).read()
        #expect(outcome.messageAnnotations?["x-opt"] == 1)
    }

    @Test func receivedIsNotAnOutcome() {
        let failure = amqpError(sync: { try OutcomeKind.named("received") })
        #expect(failure?.kind == .configuration && failure?.message.contains("non-terminal") == true)
    }

    @Test func aMisspelledNameIsRefusedNotDefaulted() {
        let failure = amqpError(sync: { try OutcomeKind.named("acccepted") })
        #expect(failure?.kind == .configuration && failure?.message.contains("accepted, rejected, released, modified") == true)
    }
}
