"""Python values to the C ABI's argument shapes: refused where they are
written, with the argument's name."""

import pytest

import weida_mqtt
from weida_mqtt import _convert
from weida_mqtt._native import ffi


def test_payload_is_the_bytes_object_given():
    payload = b"hello"
    message = weida_mqtt.Message("t", payload)
    assert message.payload is payload
    assert message.payload is message.payload
    assert weida_mqtt.Message("t", bytearray(b"hi")).payload == b"hi"
    assert weida_mqtt.Message("t", memoryview(b"hi")).payload == b"hi"


def test_a_str_is_not_bytes_like():
    with pytest.raises(TypeError, match="payload"):
        weida_mqtt.Message("t", "text")
    with pytest.raises(TypeError, match="correlation_data"):
        weida_mqtt.Message("t", b"", correlation_data="text")


def test_bad_seconds_are_exceptions():
    for bad in (float("inf"), float("nan"), -1, 1e30):
        with pytest.raises(ValueError):
            weida_mqtt.Message("t", b"", message_expiry=bad)
    with pytest.raises(ValueError):
        weida_mqtt.ConnectOptions("c", keep_alive=-1)
    with pytest.raises(ValueError):
        weida_mqtt.ConnectOptions("c", session_expiry=float("inf"))
    with pytest.raises(TypeError):
        weida_mqtt.ConnectOptions("c", keep_alive=True)


def test_milliseconds_round_not_truncate():
    assert _convert.millis("x", 0.0004) == 0
    assert _convert.millis("x", 0.0006) == 1
    assert _convert.millis("x", 1.5) == 1500


def test_none_is_the_abis_none():
    assert _convert.optional_millis("x", None) == -1
    assert _convert.optional_millis("x", 0) == 0


def test_integers_are_held_to_their_c_type():
    assert _convert.integer("x", 65535, 65535) == 65535
    with pytest.raises(ValueError):
        _convert.integer("x", 65536, 65535)
    with pytest.raises(ValueError):
        _convert.integer("x", -1, 65535)
    with pytest.raises(TypeError):
        _convert.integer("x", True, 65535)


def test_a_null_byte_is_refused_not_truncated():
    with pytest.raises(ValueError, match="topic"):
        _convert.c_string("topic", "a\0b")


def test_empty_bytes_are_not_none():
    # R7: optional bytes are NULL with length 0 for none and a non-NULL
    # pointer with length 0 for an empty value.
    assert _convert.byte_args(None) == (ffi.NULL, 0)
    pointer, length = _convert.byte_args(b"")
    assert pointer != ffi.NULL and length == 0
    pointer, length = _convert.byte_args(b"abc")
    assert length == 3 and bytes(ffi.buffer(pointer, 3)) == b"abc"
