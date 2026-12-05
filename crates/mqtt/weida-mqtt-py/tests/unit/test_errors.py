"""MQTT's reason codes as exception classes: the family, the mapping from what
the library recorded, and the attributes every instance carries."""

import pickle

import pytest

import weida_mqtt
from weida_mqtt import _errors
from weida_mqtt._native import lib

CODED = {
    "AdministrativeAction": 0x98,
    "BadAuthenticationMethod": 0x8C,
    "BadUserNameOrPassword": 0x86,
    "Banned": 0x8A,
    "ClientIdentifierNotValid": 0x85,
    "ConnectionRateExceeded": 0x9F,
    "DisconnectWithWillMessage": 0x04,
    "ImplementationSpecificError": 0x83,
    "KeepAliveTimeout": 0x8D,
    "MalformedPacket": 0x81,
    "MaximumConnectTime": 0xA0,
    "MessageRateTooHigh": 0x96,
    "NormalDisconnection": 0x00,
    "NotAuthorized": 0x87,
    "PacketTooLarge": 0x95,
    "PayloadFormatInvalid": 0x99,
    "ProtocolError": 0x82,
    "QosNotSupported": 0x9B,
    "QuotaExceeded": 0x97,
    "ReceiveMaximumExceeded": 0x93,
    "RetainNotSupported": 0x9A,
    "ServerBusy": 0x89,
    "ServerMoved": 0x9D,
    "ServerShuttingDown": 0x8B,
    "ServerUnavailable": 0x88,
    "SessionTakenOver": 0x8E,
    "SharedSubscriptionsNotSupported": 0x9E,
    "SubscriptionIdentifiersNotSupported": 0xA1,
    "Success": 0x00,
    "TopicAliasInvalid": 0x94,
    "TopicFilterInvalid": 0x8F,
    "TopicNameInvalid": 0x90,
    "UnspecifiedError": 0x80,
    "UnsupportedProtocolVersion": 0x84,
    "UseAnotherServer": 0x9C,
    "WildcardSubscriptionsNotSupported": 0xA2,
}

UNCODED = [
    "ConnectionClosed",
    "NotConnected",
    "Timeout",
    "Configuration",
    "InvalidTopic",
    "UnexpectedPacket",
    "AuthenticationMethodMismatch",
    "AuthenticationFailed",
    "SessionPresentWithoutState",
    "QuotaExhausted",
    "AcknowledgementLengthMismatch",
    "EncodeError",
    "Io",
    "Runtime",
]

# What the C ABI adds to the family the previous binding had: its own codes.
ABI = ["InvalidArgument", "Closed", "Panic", "Interrupted"]


def family():
    """Every class below `MqttError`, transitively."""
    seen, todo = set(), [weida_mqtt.MqttError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_51_classes_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(CODED) | set(UNCODED) | set(ABI)
    assert len(CODED) + len(UNCODED) + 1 == 51, "the 50 subclasses and the base of the previous binding"


@pytest.mark.parametrize("name, code", sorted(CODED.items()))
def test_a_coded_class_carries_its_byte(name, code):
    cls = getattr(weida_mqtt, name)
    assert issubclass(cls, weida_mqtt.MqttError)
    assert cls.reason_code == code
    assert cls.errno == name
    assert cls("why").reason_code == code, "the byte is on the instance, for a log"


@pytest.mark.parametrize("name", UNCODED)
def test_a_failure_with_no_byte_has_none(name):
    cls = getattr(weida_mqtt, name)
    assert issubclass(cls, weida_mqtt.MqttError)
    assert cls("why").reason_code is None


def test_an_instance_carries_errno_cause_and_a_message():
    raised = weida_mqtt.NotAuthorized("the broker said no")
    assert raised.errno == "NotAuthorized"
    assert raised.cause == "the broker said no"
    assert str(raised) == "the broker said no"
    assert raised.condition is None


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_mqtt.QosNotSupported("no QoS 2")))
    assert type(revived) is weida_mqtt.QosNotSupported
    assert revived.cause == "no QoS 2"


def test_the_abi_codes_that_are_a_caller_s_mistake_are_a_value_error():
    assert issubclass(weida_mqtt.InvalidArgument, ValueError)
    assert issubclass(weida_mqtt.InvalidArgument, weida_mqtt.MqttError)


class TestMapping:
    """The class of a failure is chosen by the library's code and, where the
    code carries one, the MQTT reason byte."""

    def test_a_refused_connect_is_the_class_of_its_connack_code(self):
        assert _errors.class_of(lib.WEIDA_MQTT_ECONNECTION_REFUSED, 0x87) is weida_mqtt.NotAuthorized
        assert _errors.class_of(lib.WEIDA_MQTT_ECONNECTION_REFUSED, 0x86) is weida_mqtt.BadUserNameOrPassword

    def test_a_server_disconnect_is_the_class_of_its_disconnect_code(self):
        assert _errors.class_of(lib.WEIDA_MQTT_ESERVER_DISCONNECTED, 0x8E) is weida_mqtt.SessionTakenOver
        assert _errors.class_of(lib.WEIDA_MQTT_ESERVER_DISCONNECTED, 0x00) is weida_mqtt.NormalDisconnection

    def test_a_refused_feature_is_the_class_of_the_code_the_server_would_have_sent(self):
        for reason, cls in (
            (0x9A, weida_mqtt.RetainNotSupported),
            (0x9B, weida_mqtt.QosNotSupported),
            (0x9E, weida_mqtt.SharedSubscriptionsNotSupported),
            (0xA1, weida_mqtt.SubscriptionIdentifiersNotSupported),
            (0xA2, weida_mqtt.WildcardSubscriptionsNotSupported),
            (0x94, weida_mqtt.TopicAliasInvalid),
        ):
            assert _errors.class_of(lib.WEIDA_MQTT_EUNAVAILABLE, reason) is cls

    def test_a_protocol_failure_is_the_code_this_client_would_send(self):
        assert _errors.class_of(lib.WEIDA_MQTT_EPROTOCOL, 0x81) is weida_mqtt.MalformedPacket
        assert _errors.class_of(lib.WEIDA_MQTT_EPROTOCOL, 0x82) is weida_mqtt.ProtocolError
        assert _errors.class_of(lib.WEIDA_MQTT_EPROTOCOL, None) is weida_mqtt.ProtocolError
        assert _errors.class_of(lib.WEIDA_MQTT_EPROTOCOL, 0) is weida_mqtt.ProtocolError, "0 is none, not a normal disconnect"

    def test_a_reason_byte_no_class_names_is_not_silently_another_class(self):
        assert _errors.class_of(lib.WEIDA_MQTT_ECONNECTION_REFUSED, 0x42) is weida_mqtt.UnspecifiedError

    def test_the_failures_with_no_byte_map_one_to_one(self):
        for code, name in (
            (lib.WEIDA_MQTT_ECONNECTION_CLOSED, "ConnectionClosed"),
            (lib.WEIDA_MQTT_EUNEXPECTED_PACKET, "UnexpectedPacket"),
            (lib.WEIDA_MQTT_EAUTHENTICATION_FAILED, "AuthenticationFailed"),
            (lib.WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED, "ReceiveMaximumExceeded"),
            (lib.WEIDA_MQTT_EINVALID_TOPIC, "InvalidTopic"),
            (lib.WEIDA_MQTT_ENOT_CONNECTED, "NotConnected"),
            (lib.WEIDA_MQTT_ETIMEOUT, "Timeout"),
            (lib.WEIDA_MQTT_EIO, "Io"),
            (lib.WEIDA_MQTT_ERUNTIME, "Runtime"),
        ):
            assert _errors.class_of(code, None).__name__ == name

    def test_a_caller_s_own_wait_giving_up_is_a_timeout(self):
        # `EAGAIN` is not the library's `Timeout` (a connect that ran out) but
        # means the same to the caller of a blocking receive.
        assert _errors.class_of(lib.WEIDA_MQTT_EAGAIN, None) is weida_mqtt.Timeout

    def test_a_code_this_package_does_not_know_is_the_base_and_says_so(self):
        failed = _errors.build(4242, None, "from a newer library")
        assert type(failed) is weida_mqtt.MqttError
        assert failed.errno == "E4242"
        assert failed.cause == "from a newer library"

    def test_an_io_failure_carries_the_os_error(self):
        failed = _errors.build(lib.WEIDA_MQTT_EIO, None, "refused", None, 111)
        assert isinstance(failed, weida_mqtt.Io)
        assert failed.os_errno == 111


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_refused_topic_filter_carries_the_rule_it_broke(self):
        rc = lib.weida_mqtt_check_topic_filter(b"a/#/b")
        assert rc < 0
        with pytest.raises(weida_mqtt.InvalidTopic) as refused:
            _errors.check(rc)
        assert refused.value.reason_code is None, "the grammar has no code"
        assert "#" in refused.value.cause
        assert refused.value.condition, "the library names the rule"

    def test_a_success_is_returned(self):
        assert _errors.check(lib.weida_mqtt_matches(b"a/+", b"a/b")) == 1

    def test_the_abi_codes_record_nothing_and_are_not_confused_with_an_earlier_failure(self):
        # An earlier failure of this thread leaves a record; the ABI's own
        # codes must not read it.
        lib.weida_mqtt_check_topic_filter(b"a/#/b")
        failed = _errors.error(-lib.WEIDA_MQTT_EAGAIN)
        assert isinstance(failed, weida_mqtt.Timeout)
        assert "#" not in failed.cause
