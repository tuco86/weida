"""AMQP values at the C ABI's boundary: Python objects to the canonical
encoding the library takes, and the encoding it returns back to Python objects.

The library carries every value that is not a scalar of the message builder
(annotations, the footer, terminus filters, a body that is not `data`) as
**encoded bytes** and interprets none of them (`docs/c/amqp.md`, "Decisions").
This module is the small codec the Python side needs for those bytes. It is
not the type system of `weida-amqp-codec`: it has the shapes a program writes
and reads, and a value it cannot spell comes back as `bytes`.

| Python | AMQP |
| --- | --- |
| `None` | `null` |
| `bool` | `boolean` |
| `int` | `long` (`ulong` above the `long` range) |
| `float` | `double` |
| `str` | `string` (a map key of an annotation-like section: `symbol`) |
| `Symbol` | `symbol` |
| `bytes`, `bytearray`, `memoryview` | `binary` |
| `uuid.UUID` | `uuid` |
| `list`, `tuple` | `list` |
| `dict` | `map` |
| `Described` | a described value |

Decoding returns the same shapes: `symbol` as `Symbol` (a `str`), `uuid` as the
16 bytes, `timestamp` as the integer milliseconds, `array` as a list, a
`decimal` as its octets and a `char` as a one-character `str`.
"""

import struct
import uuid
from typing import Any, List, Tuple


class Symbol(str):
    """An AMQP `symbol`: a `str` that encodes as one."""

    __slots__ = ()

    def __repr__(self) -> str:
        return f"Symbol({str.__repr__(self)})"


class Described:
    """A described value: a descriptor (a `Symbol` or an integer) and the
    value it describes, as filters and outcomes are."""

    __slots__ = ("descriptor", "value")

    def __init__(self, descriptor: Any, value: Any) -> None:
        self.descriptor = descriptor
        self.value = value

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Described)
            and self.descriptor == other.descriptor
            and self.value == other.value
        )

    def __hash__(self) -> int:
        return hash((self.descriptor, repr(self.value)))

    def __repr__(self) -> str:
        return f"Described({self.descriptor!r}, {self.value!r})"


_I64_MIN, _I64_MAX, _U64_MAX = -(2**63), 2**63 - 1, 2**64 - 1


def _variable(small: int, large: int, octets: bytes) -> bytes:
    if len(octets) < 256:
        return bytes([small, len(octets)]) + octets
    return bytes([large]) + struct.pack(">I", len(octets)) + octets


def encode(value: Any, symbol_keys: bool = False) -> bytes:
    """The encoding of `value`. `symbol_keys` makes the `str` keys of every
    map symbols, which is what annotations, footers and filters have."""
    if value is None:
        return b"\x40"
    if isinstance(value, bool):
        return b"\x41" if value else b"\x42"
    if isinstance(value, Symbol):
        return _variable(0xA3, 0xB3, value.encode("ascii"))
    if isinstance(value, int):
        if _I64_MIN <= value <= _I64_MAX:
            return b"\x81" + struct.pack(">q", value)
        if 0 <= value <= _U64_MAX:
            return b"\x80" + struct.pack(">Q", value)
        raise ValueError(f"{value} does not fit an AMQP long or ulong")
    if isinstance(value, float):
        return b"\x82" + struct.pack(">d", value)
    if isinstance(value, str):
        return _variable(0xA1, 0xB1, value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _variable(0xA0, 0xB0, bytes(value))
    if isinstance(value, uuid.UUID):
        return b"\x98" + value.bytes
    if isinstance(value, (list, tuple)):
        if not value:
            return b"\x45"
        items = b"".join(encode(item, symbol_keys) for item in value)
        return b"\xd0" + struct.pack(">II", len(items) + 4, len(value)) + items
    if isinstance(value, dict):
        parts: List[bytes] = []
        for key, item in value.items():
            if symbol_keys and isinstance(key, str) and not isinstance(key, Symbol):
                key = Symbol(key)
            parts.append(encode(key, symbol_keys))
            parts.append(encode(item, symbol_keys))
        body = b"".join(parts)
        return b"\xd1" + struct.pack(">II", len(body) + 4, len(parts)) + body
    if isinstance(value, Described):
        return b"\x00" + encode(value.descriptor, symbol_keys) + encode(value.value, symbol_keys)
    raise TypeError(f"{type(value).__name__} has no AMQP encoding")


def encode_map(name: str, value: Any) -> bytes:
    """The encoding of a map-valued argument (annotations, footer, filter):
    a `dict` whose `str` keys are symbols."""
    if not isinstance(value, dict):
        raise TypeError(f"{name} is a dict")
    return encode(value, symbol_keys=True)


_FIXED = {
    0x40: 0,
    0x41: 0,
    0x42: 0,
    0x43: 0,
    0x44: 0,
    0x45: 0,
    0x50: 1,
    0x51: 1,
    0x52: 1,
    0x53: 1,
    0x54: 1,
    0x55: 1,
    0x56: 1,
    0x60: 2,
    0x61: 2,
    0x70: 4,
    0x71: 4,
    0x72: 4,
    0x73: 4,
    0x74: 4,
    0x80: 8,
    0x81: 8,
    0x82: 8,
    0x83: 8,
    0x84: 8,
    0x94: 16,
    0x98: 16,
}


def _hashable(value: Any) -> Any:
    if isinstance(value, list):
        return tuple(_hashable(item) for item in value)
    if isinstance(value, dict):
        return tuple((_hashable(k), _hashable(v)) for k, v in value.items())
    if isinstance(value, Described):
        return (_hashable(value.descriptor), _hashable(value.value))
    return value


def _scalar(code: int, data: bytes, at: int) -> Tuple[Any, int]:
    """A value of a fixed-width or variable-width constructor `code`, whose
    octets start at `at`."""
    if code == 0x40:
        return None, at
    if code == 0x41:
        return True, at
    if code == 0x42:
        return False, at
    if code == 0x43 or code == 0x44:
        return 0, at
    if code == 0x45:
        return [], at
    if code in _FIXED:
        width = _FIXED[code]
        raw = data[at : at + width]
        if len(raw) != width:
            raise ValueError("a value is cut short")
        at += width
        if code == 0x56:
            return raw[0] != 0, at
        if code in (0x50, 0x52, 0x53):
            return raw[0], at
        if code in (0x51, 0x54, 0x55):
            return struct.unpack(">b", raw)[0], at
        if code == 0x60:
            return struct.unpack(">H", raw)[0], at
        if code == 0x61:
            return struct.unpack(">h", raw)[0], at
        if code == 0x70:
            return struct.unpack(">I", raw)[0], at
        if code == 0x71:
            return struct.unpack(">i", raw)[0], at
        if code == 0x72:
            return struct.unpack(">f", raw)[0], at
        if code == 0x73:
            return chr(struct.unpack(">I", raw)[0]), at
        if code == 0x80:
            return struct.unpack(">Q", raw)[0], at
        if code in (0x81, 0x83):
            return struct.unpack(">q", raw)[0], at
        if code == 0x82:
            return struct.unpack(">d", raw)[0], at
        return bytes(raw), at  # decimals and uuid
    if code in (0xA0, 0xA1, 0xA3, 0xB0, 0xB1, 0xB3):
        width = 1 if code < 0xB0 else 4
        raw = data[at : at + width]
        if len(raw) != width:
            raise ValueError("a value is cut short")
        length = raw[0] if width == 1 else struct.unpack(">I", raw)[0]
        at += width
        octets = data[at : at + length]
        if len(octets) != length:
            raise ValueError("a value is cut short")
        at += length
        if code in (0xA0, 0xB0):
            return bytes(octets), at
        text = octets.decode("utf-8")
        return (Symbol(text) if code in (0xA3, 0xB3) else text), at
    raise ValueError(f"constructor {code:#04x} is not an AMQP type")


def _decode(data: bytes, at: int) -> Tuple[Any, int]:
    if at >= len(data):
        raise ValueError("a value is cut short")
    code = data[at]
    at += 1
    if code == 0x00:
        descriptor, at = _decode(data, at)
        value, at = _decode(data, at)
        return Described(descriptor, value), at
    if code in (0xC0, 0xD0, 0xC1, 0xD1, 0xE0, 0xF0):
        width = 1 if code in (0xC0, 0xC1, 0xE0) else 4
        fmt = ">B" if width == 1 else ">I"
        (size,) = struct.unpack_from(fmt, data, at)
        (count,) = struct.unpack_from(fmt, data, at + width)
        start = at + width
        end = start + size
        if end > len(data):
            raise ValueError("a value is cut short")
        at = start + width
        if code in (0xE0, 0xF0):
            element = data[at]
            at += 1
            if element == 0x00:
                # A described array: the descriptor, then the constructor.
                descriptor, at = _decode(data, at)
                element = data[at]
                at += 1
                items: List[Any] = []
                for _ in range(count):
                    item, at = _scalar(element, data, at)
                    items.append(Described(descriptor, item))
                return items, end
            items = []
            for _ in range(count):
                item, at = _scalar(element, data, at)
                items.append(item)
            return items, end
        items = []
        for _ in range(count):
            item, at = _decode(data, at)
            items.append(item)
        if code in (0xC0, 0xD0):
            return items, end
        if count % 2:
            raise ValueError("a map holds an odd number of values")
        return {_hashable(items[i]): items[i + 1] for i in range(0, count, 2)}, end
    return _scalar(code, data, at)


def decode(data: bytes) -> Any:
    """The one value `data` encodes."""
    try:
        value, at = _decode(bytes(data), 0)
    except (struct.error, IndexError):
        raise ValueError("a value is cut short") from None
    if at != len(data):
        raise ValueError("octets follow the value")
    return value
