"""Python values to the C ABI's argument shapes, and its results back.

Every converter raises where the value is written, with the argument's name: a
`TypeError` for a value of the wrong kind, a `ValueError` for an integer the C
type cannot hold and `EINVAL` for a duration no configuration can hold (the
class the library itself uses for a value it refuses, so a caller writes one
`except` for both).
"""

import math
from typing import Callable, Optional, Tuple

from weida_nng._errors import invalid
from weida_nng._native import ffi

_I64_MAX = 2**63 - 1


def c_string(name: str, value) -> bytes:
    """A `str` argument as the C string the ABI takes."""
    if not isinstance(value, str):
        raise TypeError(f"{name} is a str")
    if "\0" in value:
        raise ValueError(f"{name} holds a null byte")
    return value.encode()


def optional_c_string(name: str, value):
    """`c_string` as a C `char[]`, or `NULL` for `None` (R7)."""
    return ffi.NULL if value is None else ffi.new("char[]", c_string(name, value))


def binary(name: str, value) -> bytes:
    """A bytes-like argument as `bytes`. A `bytes` object is returned as it
    is; anything else bytes-like is copied once. A `str` is refused: a payload
    is opaque bytes, and neither side guesses an encoding for somebody else's
    wire format."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    raise TypeError(f"{name} is bytes-like, not {type(value).__name__}")


def byte_args(data: Optional[bytes]) -> Tuple[object, int]:
    """`(pointer, length)` of optional bytes (R7): `NULL` and 0 for `None`, a
    non-NULL pointer and 0 for an empty value. The pointer is a cffi array
    that keeps the bytes alive: hold it across the C call."""
    if data is None:
        return ffi.NULL, 0
    if not data:
        return ffi.new("uint8_t[1]"), 0
    return ffi.from_buffer("uint8_t[]", data), len(data)


def millis(name: str, value) -> int:
    """A duration in seconds, as the C ABI's milliseconds. `EINVAL` for a
    value no duration can be: negative, not finite or past what the C type
    holds."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} is a number of seconds")
    if not math.isfinite(value) or value < 0:
        raise invalid(f"{name} must be a finite, non-negative number of seconds, not {value!r}")
    ms = round(value * 1000)
    if ms > _I64_MAX:
        raise invalid(f"{name} is too large: {value!r} seconds")
    return ms


def optional_millis(name: str, value) -> int:
    """`millis`, with `None` as the C ABI's none (-1, R7)."""
    return -1 if value is None else millis(name, value)


def seconds(name: str, value) -> Optional[float]:
    """A duration in seconds, checked as `millis` checks it and kept as the
    caller wrote it."""
    if value is not None:
        millis(name, value)
    return value


def integer(name: str, value, maximum: int, minimum: int = 0) -> int:
    """An integer argument within a C type's range."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} is an int")
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} is {minimum} to {maximum}, not {value}")
    return value


def text(getter: Callable, handle, *args) -> Optional[str]:
    """A string getter's result (R7): the exact length, `NULL` as `None`."""
    length = ffi.new("size_t *")
    ptr = getter(*args, length) if handle is None else getter(handle, *args, length)
    if ptr == ffi.NULL:
        return None
    return ffi.unpack(ptr, length[0]).decode("utf-8")


def raw(getter: Callable, handle, *args) -> Optional[bytes]:
    """A bytes getter's result (R8): copied out, `NULL` as `None`."""
    length = ffi.new("size_t *")
    ptr = getter(handle, *args, length)
    if ptr == ffi.NULL:
        return None
    return ffi.buffer(ptr, length[0])[:]
