"""Python values to the C ABI's argument shapes: refused where they are
written, with the argument's name."""

import pytest

import weida_nng
from weida_nng import _convert
from weida_nng._native import ffi


def test_a_str_is_not_a_payload():
    with pytest.raises(TypeError, match="body"):
        _convert.binary("body", "text")
    assert _convert.binary("body", bytearray(b"hi")) == b"hi"
    assert _convert.binary("body", memoryview(b"hi")) == b"hi"
    payload = b"hello"
    assert _convert.binary("body", payload) is payload


def test_a_message_takes_bytes_and_not_text():
    with pytest.raises(TypeError, match="header"):
        weida_nng.Message(b"", header="text")
    with pytest.raises(TypeError, match="body"):
        weida_nng.Message("text")


def test_bad_seconds_are_einval():
    for bad in (float("inf"), float("nan"), -1, 1e30):
        with pytest.raises(weida_nng.EINVAL):
            _convert.millis("x", bad)


def test_seconds_that_are_not_numbers_are_type_errors():
    with pytest.raises(TypeError):
        _convert.millis("x", "1")
    with pytest.raises(TypeError):
        _convert.millis("x", True)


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
    with pytest.raises(ValueError, match="url"):
        _convert.c_string("url", "inproc://a\0b")


def test_empty_bytes_are_not_none():
    # R7: optional bytes are NULL with length 0 for none and a non-NULL
    # pointer with length 0 for an empty value.
    assert _convert.byte_args(None) == (ffi.NULL, 0)
    pointer, length = _convert.byte_args(b"")
    assert pointer != ffi.NULL and length == 0
    pointer, length = _convert.byte_args(b"abc")
    assert length == 3 and bytes(ffi.buffer(pointer, 3)) == b"abc"
