"""Python values to the ABI's argument shapes, and the message's round trip
through a C handle: each refusal is raised where the value is written, with
the argument's name."""

import math

import pytest

import weida_zmq
from weida_zmq import _convert, _values


def test_a_message_crosses_a_c_handle_whole():
    for frames in ([b"one"], [b"one", b"", b"three"], [b""], [b"\x00\xff" * 1000, b"x"]):
        handle = _values.to_c(weida_zmq.Multipart(frames))
        assert _values.from_c(_unguarded(handle)) == frames


def _unguarded(handle):
    """The raw pointer of a gc-guarded handle: `from_c` drops it itself."""
    from weida_zmq._native import ffi

    ffi.gc(handle, None)
    return handle


def test_a_message_is_a_multipart_one_frame_or_an_iterable_of_frames():
    assert _values.message_from(b"a") == [b"a"]
    assert _values.message_from(bytearray(b"a")) == [b"a"]
    assert _values.message_from(memoryview(b"a")) == [b"a"]
    assert _values.message_from([b"a", bytearray(b"b")]) == [b"a", b"b"]
    assert _values.message_from(iter([b"a", b"b"])) == [b"a", b"b"]
    assert _values.message_from(weida_zmq.Multipart(b"a", b"b")) == [b"a", b"b"]


def test_a_str_or_an_empty_message_is_refused_where_it_is_given():
    with pytest.raises(TypeError, match="encode it"):
        _values.message_from("text")
    with pytest.raises(TypeError):
        _values.message_from(["text"])
    with pytest.raises(TypeError):
        _values.message_from(42)
    with pytest.raises(weida_zmq.EINVAL):
        _values.message_from([])


def test_a_timeout_is_seconds_that_are_a_bound_or_none():
    assert _convert.timeout(None) is None
    assert _convert.timeout(0) == 0
    assert _convert.timeout(0.25) == 0.25
    for bad in (-1.0, math.inf, math.nan, 1e30):
        with pytest.raises(weida_zmq.EINVAL, match="timeout"):
            _convert.timeout(bad)
    for bad in ("1", True, b"1"):
        with pytest.raises(TypeError):
            _convert.timeout(bad)


def test_a_duration_in_seconds_is_the_abis_milliseconds():
    assert _convert.millis("d", 0.25) == 250
    assert _convert.millis("d", 3) == 3000
    with pytest.raises(weida_zmq.EINVAL, match="d must be"):
        _convert.millis("d", -0.001)


def test_a_string_with_a_null_byte_is_refused_not_truncated():
    with pytest.raises(weida_zmq.EINVAL):
        _convert.c_string("endpoint", "inproc://a\0b")
    with pytest.raises(TypeError):
        _convert.c_string("endpoint", b"inproc://a")


def test_empty_bytes_are_a_pointer_and_none_is_null():
    from weida_zmq._native import ffi

    pointer, length = _convert.byte_args(b"")
    assert pointer != ffi.NULL and length == 0
    assert _convert.byte_args(None) == (ffi.NULL, 0)
    pointer, length = _convert.byte_args(b"abc")
    assert length == 3 and bytes(ffi.buffer(pointer, 3)) == b"abc"
