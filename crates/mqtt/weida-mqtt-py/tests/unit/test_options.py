"""What a CONNECT declares: every option is read back as written, and every
refusal happens at construction, where the line that wrote it is the one the
traceback names."""

import pytest

import weida_mqtt

# A throwaway self-signed certificate: a trust anchor needs no private key.
ANCHOR = b"""-----BEGIN CERTIFICATE-----
MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz
MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0
IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ
5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu
V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E
BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC
Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==
-----END CERTIFICATE-----
"""


class TestConnectOptions:
    def test_the_defaults_are_the_protocols(self):
        options = weida_mqtt.ConnectOptions()
        assert options.client_id == ""
        assert options.clean_start is True
        assert options.keep_alive == 60.0
        assert options.session_expiry is None
        assert options.request_response_information is False
        assert options.request_problem_information is True
        assert options.will is None
        assert options.tls is None
        assert options.user_properties == ()

    def test_every_option_is_read_back_as_written(self):
        will = weida_mqtt.Will("status/c", b"gone", qos=1)
        options = weida_mqtt.ConnectOptions(
            "c",
            clean_start=False,
            keep_alive=30.5,
            session_expiry=300.0,
            user_name="alice",
            password=b"secret",
            will=will,
            user_properties=[("a", "1"), ("a", "2")],
            receive_maximum=7,
            maximum_packet_size=1 << 20,
            topic_alias_maximum=4,
            max_subscription_ids=16,
            incoming_queue=128,
            connect_timeout=3.0,
            ping_timeout=2.0,
            request_response_information=True,
            request_problem_information=False,
            authentication_method="SCRAM",
            authentication_data=b"first",
        )
        assert (options.client_id, options.clean_start, options.keep_alive) == ("c", False, 30.5)
        assert options.session_expiry == 300.0
        assert (options.user_name, options.password) == ("alice", b"secret")
        assert options.will is will
        assert options.user_properties == (("a", "1"), ("a", "2")), "repeats and order survive"
        assert options.receive_maximum == 7
        assert options.maximum_packet_size == 1 << 20
        assert options.topic_alias_maximum == 4
        assert options.max_subscription_ids == 16
        assert options.incoming_queue == 128
        assert (options.connect_timeout, options.ping_timeout) == (3.0, 2.0)
        assert options.request_response_information is True
        assert options.request_problem_information is False
        assert (options.authentication_method, options.authentication_data) == ("SCRAM", b"first")

    def test_options_are_immutable(self):
        options = weida_mqtt.ConnectOptions("c")
        with pytest.raises(AttributeError):
            options.client_id = "other"

    def test_a_receive_maximum_of_zero_is_refused_by_the_library(self):
        # [MQTT-3.1.2-?]: the Receive Maximum is 1 to 65535. The library says
        # so, and the refusal is a ValueError at the line that wrote it.
        with pytest.raises(ValueError):
            weida_mqtt.ConnectOptions("c", receive_maximum=0)

    def test_a_value_the_c_type_cannot_hold_is_refused(self):
        for kwargs in ({"receive_maximum": 1 << 16}, {"maximum_packet_size": 1 << 32}, {"incoming_queue": -1}):
            with pytest.raises(ValueError):
                weida_mqtt.ConnectOptions("c", **kwargs)

    def test_a_wrong_kind_of_value_is_a_type_error(self):
        for kwargs in (
            {"will": "status/c"},
            {"tls": b"pem"},
            {"user_properties": ["not a pair"]},
            {"keep_alive": "60"},
            {"receive_maximum": 1.5},
            {"password": "text"},
        ):
            with pytest.raises(TypeError):
                weida_mqtt.ConnectOptions("c", **kwargs)

    def test_a_string_with_a_null_byte_is_refused_not_truncated(self):
        with pytest.raises(ValueError):
            weida_mqtt.ConnectOptions("a\0b")


class TestWill:
    def test_a_will_is_read_back_as_written(self):
        will = weida_mqtt.Will(
            "status/c",
            b"gone",
            qos=2,
            retain=True,
            delay=5.0,
            message_expiry=60.0,
            content_type="text/plain",
            response_topic="status/ack",
            correlation_data=b"w",
        )
        assert (will.topic, will.payload, will.qos, will.retain) == ("status/c", b"gone", 2, True)
        assert (will.delay, will.message_expiry) == (5.0, 60.0)
        assert (will.content_type, will.response_topic, will.correlation_data) == ("text/plain", "status/ack", b"w")

    def test_the_payload_defaults_to_empty(self):
        assert weida_mqtt.Will("status/c").payload == b""


class TestTls:
    def test_a_trust_anchor_is_enough_to_build_the_options(self):
        options = weida_mqtt.ConnectOptions("c", tls=weida_mqtt.Tls(ANCHOR, server_name="localhost"))
        assert options.tls.server_name == "localhost"
        assert options.tls.verify is True

    def test_anchors_are_a_list_or_one(self):
        assert weida_mqtt.Tls(ANCHOR).ca == (ANCHOR,)
        assert weida_mqtt.Tls([ANCHOR, ANCHOR]).ca == (ANCHOR, ANCHOR)
        assert weida_mqtt.Tls().ca == ()

    def test_verifying_with_no_anchor_is_refused_where_the_options_are_built(self):
        # It could only fail every handshake.
        with pytest.raises(ValueError):
            weida_mqtt.ConnectOptions("c", tls=weida_mqtt.Tls())

    def test_not_verifying_needs_no_anchor(self):
        weida_mqtt.ConnectOptions("c", tls=weida_mqtt.Tls(verify=False))

    def test_text_that_is_not_pem_is_refused(self):
        with pytest.raises(ValueError):
            weida_mqtt.ConnectOptions(
                "c", tls=weida_mqtt.Tls(b"-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")
            )

    def test_a_server_name_that_is_neither_a_dns_name_nor_an_address_is_refused(self):
        with pytest.raises(ValueError):
            weida_mqtt.ConnectOptions("c", tls=weida_mqtt.Tls(ANCHOR, server_name="not a name!"))

    def test_the_shape_of_the_arguments_is_checked(self):
        with pytest.raises(TypeError):
            weida_mqtt.Tls(42)
        with pytest.raises(TypeError):
            weida_mqtt.Tls(ANCHOR, identity=b"chain-and-key-in-one")
        with pytest.raises(TypeError):
            weida_mqtt.Tls(ANCHOR, identity=("chain", "key"))
