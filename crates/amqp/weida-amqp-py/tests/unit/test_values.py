"""The values that cross the boundary, built and read back through the C
library in this process: a message encoded and decoded, a terminus encoded and
decoded, an outcome made and read. No socket is involved: the library's
builders are the ones a send would use, and a message's octets are what a
delivery's payload is."""

import datetime
import uuid

import pytest

import weida_amqp
from weida_amqp import Described, Symbol
from weida_amqp._convert import byte_args, raw
from weida_amqp._errors import check
from weida_amqp._native import ffi, lib
from weida_amqp._values import Outcome, Source, Target, build_outcome, decode_sections


def encoded(message):
    """The octets the library encodes a built message as."""
    with message._native() as ptr:
        out = ffi.new("weida_amqp_bytes **")
        check(lib.weida_amqp_message_encode(ptr, out))
        try:
            return raw(lib.weida_amqp_bytes_data, out[0])
        finally:
            lib.weida_amqp_bytes_drop(out[0])


def sections(message):
    return decode_sections(encoded(message))


class TestMessage:
    def test_bytes_are_one_data_section(self):
        read = sections(weida_amqp.Message(b"an order"))
        assert read.body == b"an order"
        assert read.header is None
        assert read.properties is None
        assert read.application_properties is None

    def test_a_text_body_is_an_amqp_value_string(self):
        assert sections(weida_amqp.Message("an order", text=True)).body == "an order"

    def test_a_value_body_is_any_value(self):
        value = {"a": [1, 2.5, None], "b": b"x"}
        assert sections(weida_amqp.Message(value=value)).body == value

    def test_a_body_and_a_value_are_two_bodies(self):
        with pytest.raises(TypeError):
            weida_amqp.Message(b"x", value=1)
        with pytest.raises(TypeError, match="needs a body"):
            weida_amqp.Message()

    def test_durable_is_a_header(self):
        header = sections(weida_amqp.Message(b"x", durable=True)).header
        assert header["durable"] is True
        assert header["priority"] == 4, "the specification's default"
        assert header["ttl"] is None

    def test_no_header_is_sent_for_the_defaults(self):
        assert sections(weida_amqp.Message(b"x")).header is None

    def test_every_header_field(self):
        message = weida_amqp.Message(b"x", priority=7, ttl=1.5, first_acquirer=True, delivery_count=2)
        assert sections(message).header == {
            "durable": False,
            "priority": 7,
            "ttl": 1500,
            "first_acquirer": True,
            "delivery_count": 2,
        }

    def test_every_property(self):
        message = weida_amqp.Message(
            b"x",
            message_id="m-1",
            correlation_id=7,
            user_id=b"guest",
            to="/queues/in",
            subject="order",
            reply_to="/queues/out",
            content_type="text/plain",
            content_encoding="gzip",
            group_id="g",
            reply_to_group_id="rg",
            group_sequence=3,
            absolute_expiry_time=2_000,
            creation_time=1_000,
        )
        assert sections(message).properties == {
            "message_id": "m-1",
            "correlation_id": 7,
            "user_id": b"guest",
            "to": "/queues/in",
            "subject": "order",
            "reply_to": "/queues/out",
            "content_type": "text/plain",
            "content_encoding": "gzip",
            "group_id": "g",
            "reply_to_group_id": "rg",
            "group_sequence": 3,
            "absolute_expiry_time": 2_000,
            "creation_time": 1_000,
        }

    def test_an_identifier_is_one_of_four_types(self):
        identifier = uuid.UUID(int=0x1234)
        for given, read in (("s", "s"), (5, 5), (b"b", b"b"), (identifier, identifier.bytes)):
            assert sections(weida_amqp.Message(b"", message_id=given)).properties["message_id"] == read
        with pytest.raises(TypeError):
            weida_amqp.Message(b"", message_id=1.5)
        with pytest.raises(TypeError):
            weida_amqp.Message(b"", correlation_id=True)
        with pytest.raises(ValueError):
            weida_amqp.Message(b"", correlation_id=-1)

    def test_a_time_is_milliseconds_or_a_datetime_with_a_zone(self):
        moment = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        message = weida_amqp.Message(b"", creation_time=moment)
        assert sections(message).properties["creation_time"] == int(moment.timestamp() * 1000)
        with pytest.raises(ValueError, match="time zone"):
            weida_amqp.Message(b"", creation_time=datetime.datetime(2026, 1, 2))

    def test_application_properties_keep_their_order_and_types(self):
        properties = {
            "none": None,
            "flag": True,
            "count": -3,
            "big": 2**64 - 1,
            "ratio": 0.5,
            "text": "t",
            "sym": Symbol("s"),
            "bytes": b"b",
            "id": uuid.UUID(int=9),
        }
        read = sections(weida_amqp.Message(b"", application_properties=properties)).application_properties
        assert list(read) == list(properties)
        assert read == {**properties, "id": uuid.UUID(int=9).bytes}

    def test_a_property_the_section_cannot_hold_is_refused(self):
        # Part 3 section 3.2.5: simple values only.
        with pytest.raises(weida_amqp.AmqpError):
            sections(weida_amqp.Message(b"", application_properties={"k": [1]}))
        with pytest.raises(TypeError):
            weida_amqp.Message(b"", application_properties=[("k", 1)])
        with pytest.raises(TypeError):
            weida_amqp.Message(b"", application_properties={1: 1})

    def test_annotations_and_the_footer_are_maps_with_symbol_keys(self):
        message = weida_amqp.Message(
            b"",
            message_annotations={"x-opt-a": 1},
            delivery_annotations={"x-opt-b": "two"},
            footer={"x-opt-c": b"sig"},
        )
        read = sections(message)
        assert read.message_annotations == {"x-opt-a": 1}
        assert read.delivery_annotations == {"x-opt-b": "two"}
        assert read.footer == {"x-opt-c": b"sig"}
        assert all(isinstance(key, Symbol) for key in read.message_annotations)

    def test_a_section_that_is_not_a_map_is_refused(self):
        with pytest.raises(TypeError, match="footer"):
            weida_amqp.Message(b"", footer=[1])

    def test_a_message_is_immutable(self):
        message = weida_amqp.Message(b"x")
        with pytest.raises(AttributeError):
            message.subject = "late"

    def test_a_delivery_is_not_built(self):
        with pytest.raises(TypeError):
            weida_amqp.Delivery()


class TestTerminus:
    def round_trip(self, terminus, kind):
        with terminus._native() as ptr:
            out = ffi.new("weida_amqp_bytes **")
            check(getattr(lib, f"weida_amqp_{kind}_encode")(ptr, out))
            try:
                data = raw(lib.weida_amqp_bytes_data, out[0])
            finally:
                lib.weida_amqp_bytes_drop(out[0])
        data_ptr, length = byte_args(data)
        back = ffi.new(f"weida_amqp_{kind} **")
        check(getattr(lib, f"weida_amqp_{kind}_decode")(data_ptr, length, back))
        return (Source if kind == "source" else Target)._take(back[0])

    def test_a_source_with_everything_set(self):
        selector = Described(Symbol("apache.org:selector-filter:string"), "color = 'red'")
        source = Source(
            "/queues/in",
            durable="unsettled-state",
            expiry_policy="never",
            timeout=60,
            distribution_mode="copy",
            filter={"selector": selector},
            default_outcome=Described(Symbol("amqp:released:list"), []),
            outcomes=["amqp:accepted:list", "amqp:released:list"],
            capabilities=["queue"],
        )
        back = self.round_trip(source, "source")
        assert back.address == "/queues/in"
        assert back.durable == "unsettled-state"
        assert back.expiry_policy == "never"
        assert back.timeout == 60
        assert back.distribution_mode == "copy"
        assert back.filter == {"selector": selector}
        assert back.default_outcome == Described(Symbol("amqp:released:list"), [])
        assert back.outcomes == ("amqp:accepted:list", "amqp:released:list")
        assert back.capabilities == ("queue",)
        assert back.dynamic is False

    def test_a_dynamic_target(self):
        target = Target(dynamic=True, dynamic_node_properties={"lifetime-policy": 1}, capabilities=["temporary-queue"])
        back = self.round_trip(target, "target")
        assert back.dynamic is True
        assert back.address is None
        assert back.dynamic_node_properties == {"lifetime-policy": 1}
        assert back.capabilities == ("temporary-queue",)

    def test_what_is_not_set_reads_as_the_libraries_default(self):
        back = self.round_trip(Source("q"), "source")
        assert (back.durable, back.expiry_policy, back.distribution_mode) == ("none", "session-end", None)
        assert back.filter is None

    def test_a_name_outside_the_set_is_refused_with_the_names(self):
        for build in (
            lambda: Source("q", durable="forever"),
            lambda: Target("q", expiry_policy="whenever"),
            lambda: Source("q", distribution_mode="split"),
        ):
            with pytest.raises(weida_amqp.Configuration) as refused:
                build()
            assert "the names are" in str(refused.value)

    def test_a_terminus_is_a_value(self):
        assert Source("q", durable="none") == Source("q", durable="none")
        assert Source("q") != Source("r")
        assert Source("q") != Target("q")
        with pytest.raises(AttributeError):
            Source("q").address = "r"


class TestOutcome:
    def settle_as(self, name, **fields):
        ptr = build_outcome(name, **fields)
        return Outcome._take(ptr)

    def test_the_four_states(self):
        for name, redelivered, counts in (
            ("accepted", False, False),
            ("rejected", False, True),
            ("released", True, False),
            ("modified", True, False),
        ):
            outcome = self.settle_as(name)
            assert outcome == name
            assert outcome.may_be_redelivered is redelivered
            assert outcome.increments_delivery_count is counts

    def test_a_rejection_carries_its_reason(self):
        outcome = self.settle_as("rejected", condition="amqp:not-allowed", description="no")
        assert outcome.error == ("amqp:not-allowed", "no")
        assert self.settle_as("rejected", condition="amqp:not-allowed").error == ("amqp:not-allowed", None)
        assert self.settle_as("rejected").error is None

    def test_a_modification_flags_are_tri_state(self):
        unset = self.settle_as("modified")
        assert unset.delivery_failed is None
        assert unset.undeliverable_here is None
        flagged = self.settle_as("modified", delivery_failed=True, undeliverable_here=False)
        assert flagged.delivery_failed is True
        assert flagged.undeliverable_here is False
        assert flagged.increments_delivery_count is True, "a failed delivery counts against a redelivery limit"

    def test_a_modification_carries_annotations(self):
        outcome = self.settle_as("modified", message_annotations={"x-opt": 1})
        assert outcome.message_annotations == {"x-opt": 1}

    def test_received_is_not_an_outcome(self):
        with pytest.raises(weida_amqp.Configuration, match="non-terminal"):
            build_outcome("received")

    def test_a_misspelled_name_is_refused_not_defaulted(self):
        with pytest.raises(weida_amqp.Configuration, match="accepted, rejected, released, modified"):
            build_outcome("acccepted")

    def test_an_outcome_equals_its_name_and_nothing_else_named(self):
        outcome = self.settle_as("released")
        assert outcome == "released"
        assert outcome != "accepted"
        assert outcome != 3
        assert hash(outcome) == hash("released")


class TestTlsClient:
    def test_it_builds_the_library_s_terms(self):
        terms = weida_amqp.TlsClient(verify=False, server_name="example.org")
        with terms._native() as ptr:
            assert ptr != ffi.NULL
        assert repr(terms) == "TlsClient(server_name='example.org', verify=False)"

    def test_an_authority_is_bytes_a_path_or_a_list(self):
        for anchors in (b"pem", "ca.pem", ["ca.pem", b"pem"]):
            weida_amqp.TlsClient(anchors)
        with pytest.raises(TypeError):
            weida_amqp.TlsClient(5)
        with pytest.raises(TypeError):
            weida_amqp.TlsClient([b"pem", 5])

    def test_an_identity_is_a_chain_and_a_key(self):
        with pytest.raises(TypeError, match="identity"):
            weida_amqp.TlsClient(identity=b"just one thing")

    def test_what_is_not_pem_is_refused_where_the_connection_is_configured(self):
        with pytest.raises(weida_amqp.Configuration):
            weida_amqp.sync.connect("127.0.0.1", 1, tls=weida_amqp.TlsClient(b"not a certificate"))
