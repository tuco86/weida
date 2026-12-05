"""Python values to the C ABI's argument shapes: refused where they are
written, with the argument's name."""

import pytest

import weida_nats
from weida_nats import _convert
from weida_nats._native import ffi


def test_a_payload_is_the_bytes_object_given():
    payload = b"hello"
    assert _convert.binary("payload", payload) is payload
    assert _convert.binary("payload", bytearray(b"hi")) == b"hi"
    assert _convert.binary("payload", memoryview(b"hi")) == b"hi"


def test_a_str_is_not_a_payload():
    with pytest.raises(TypeError, match="payload"):
        _convert.binary("payload", "text")


def test_a_subject_is_a_str_or_octets():
    assert _convert.subject("subject", "orders.created") == b"orders.created"
    assert _convert.subject("subject", "caf\u00e9") == "caf\u00e9".encode()
    assert _convert.subject("subject", b"orders.created") == b"orders.created"
    assert _convert.subject("subject", bytearray(b"a.b")) == b"a.b"
    with pytest.raises(TypeError, match="subject"):
        _convert.subject("subject", 5)


def test_a_null_byte_is_refused_not_truncated():
    with pytest.raises(ValueError, match="subject"):
        _convert.subject("subject", "a\0b")
    with pytest.raises(ValueError, match="reply_to"):
        _convert.subject("reply_to", b"a\0b")


def test_a_bad_duration_is_a_configuration_error():
    for bad in (float("inf"), float("nan"), -1, -0.5, 1e30):
        with pytest.raises(weida_nats.Configuration):
            _convert.millis("timeout", bad)
    with pytest.raises(TypeError):
        _convert.millis("timeout", True)
    with pytest.raises(TypeError):
        _convert.millis("timeout", "1.0")


def test_milliseconds_round_not_truncate():
    assert _convert.millis("x", 0.0004) == 0
    assert _convert.millis("x", 0.0006) == 1
    assert _convert.millis("x", 1.5) == 1500
    assert _convert.millis("x", 3600) == 3_600_000


def test_integers_are_held_to_their_c_type():
    assert _convert.integer("x", 65535, 65535) == 65535
    with pytest.raises(weida_nats.Configuration):
        _convert.integer("x", 65536, 65535)
    with pytest.raises(weida_nats.Configuration):
        _convert.integer("x", -1, 65535)
    with pytest.raises(TypeError):
        _convert.integer("x", True, 65535)
    with pytest.raises(TypeError):
        _convert.integer("x", 1.5, 65535)


def test_the_queue_bound_is_the_largest_a_channel_can_take():
    assert _convert.integer("subscription_queue", _convert.MAX_QUEUE, _convert.MAX_QUEUE) == _convert.MAX_QUEUE
    with pytest.raises(weida_nats.Configuration):
        _convert.integer("subscription_queue", 2**62, _convert.MAX_QUEUE)


def test_empty_bytes_are_not_none():
    # R7: optional bytes are NULL with length 0 for none and a non-NULL
    # pointer with length 0 for an empty value.
    assert _convert.byte_args(None) == (ffi.NULL, 0)
    pointer, length = _convert.byte_args(b"")
    assert pointer != ffi.NULL and length == 0
    pointer, length = _convert.byte_args(b"abc")
    assert length == 3 and bytes(ffi.buffer(pointer, 3)) == b"abc"
