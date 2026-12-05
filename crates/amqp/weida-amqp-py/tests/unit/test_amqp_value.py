"""The small AMQP codec the Python side needs for the sections the library
carries as bytes: exact encodings, a round trip of every shape, and what a
value this codec cannot spell does."""

import struct
import uuid

import pytest

from weida_amqp import Described, Symbol, decode, encode


def test_the_scalars_encode_as_the_specification_has_them():
    assert encode(None) == b"\x40"
    assert encode(True) == b"\x41"
    assert encode(False) == b"\x42"
    assert encode(-2) == b"\x81" + struct.pack(">q", -2)
    assert encode(2**63) == b"\x80" + struct.pack(">Q", 2**63)
    assert encode(1.5) == b"\x82" + struct.pack(">d", 1.5)
    assert encode("a") == b"\xa1\x01a"
    assert encode(Symbol("a")) == b"\xa3\x01a"
    assert encode(b"ab") == b"\xa0\x02ab"
    assert encode(uuid.UUID(int=1)) == b"\x98" + (b"\x00" * 15 + b"\x01")
    assert encode([]) == b"\x45"


def test_a_long_string_takes_the_four_octet_length():
    text = "x" * 300
    assert encode(text) == b"\xb1" + struct.pack(">I", 300) + text.encode()
    assert decode(encode(text)) == text


def test_a_map_of_annotations_has_symbol_keys():
    # `str` keys are symbols in an annotation-like section, strings elsewhere.
    assert encode({"x-opt": 1}, symbol_keys=True).startswith(b"\xd1")
    assert b"\xa3\x05x-opt" in encode({"x-opt": 1}, symbol_keys=True)
    assert b"\xa1\x05x-opt" in encode({"x-opt": 1})


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -(2**63),
        2**64 - 1,
        3.25,
        "text",
        "ünïcode",
        Symbol("sym"),
        b"\x00\xff",
        [1, "two", [3.0, None]],
        {"a": 1, "b": [True]},
        {Symbol("k"): Described(Symbol("d"), [1, 2])},
        Described(7, "x"),
    ],
)
def test_a_value_survives_a_round_trip(value):
    assert decode(encode(value, symbol_keys=True)) == value


def test_the_compact_encodings_a_peer_sends_are_read():
    assert decode(b"\x43") == 0
    assert decode(b"\x44") == 0
    assert decode(b"\x52\x05") == 5
    assert decode(b"\x55\xfe") == -2
    assert decode(b"\x56\x01") is True
    assert decode(b"\x53\x24") == 0x24
    assert decode(b"\xc0\x03\x01\x52\x07") == [7]
    assert decode(b"\xc1\x05\x02\x52\x01\x52\x02") == {1: 2}
    assert decode(b"\x83" + struct.pack(">q", 1700000000000)) == 1700000000000
    assert decode(b"\x73" + struct.pack(">I", 0x263A)) == "\u263a"


def test_an_array_is_a_list():
    # array8 of three smalluints: size 5 (count, constructor, three elements).
    assert decode(b"\xe0\x05\x03\x52\x01\x02\x03") == [1, 2, 3]


def test_a_symbol_is_a_str_that_compares_equal():
    assert decode(encode(Symbol("x"))) == "x"
    assert isinstance(decode(encode(Symbol("x"))), Symbol)
    assert {Symbol("x"): 1}["x"] == 1


@pytest.mark.parametrize("bad", [b"", b"\xa1\x05ab", b"\x81\x00", b"\xd0\x00\x00\x00\x10\x00\x00\x00\x01", b"\x40\x40", b"\x01"])
def test_octets_that_are_not_one_value_are_refused(bad):
    with pytest.raises(ValueError):
        decode(bad)


def test_what_has_no_encoding_is_refused_naming_the_type():
    with pytest.raises(TypeError, match="object"):
        encode(object())
    with pytest.raises(ValueError):
        encode(2**64)
