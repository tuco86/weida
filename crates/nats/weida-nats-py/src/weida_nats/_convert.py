"""Python values to the C ABI's argument shapes, and its results back.

Every converter raises where the value is written, with the argument's name:
a `TypeError` for a value of the wrong kind, a `ValueError` for one the C
types cannot hold, and `weida_nats.Configuration` for a number the library
would not accept as a duration or a bound (a window, an option): the class an
unusable configuration has always raised in this package.
"""

import math
from typing import Callable, Optional, Tuple

from weida_nats._errors import Configuration
from weida_nats._native import ffi

_I64_MAX = 2**63 - 1

# The largest queue length handed to the library: `subscription_queue`,
# `outgoing_queue` and `request_many`'s `max_replies`. The library allocates
# bounded channels of that capacity and a channel panics above `usize::MAX >>
# 3`, so a larger count is refused as a configuration error here, where it was
# given, rather than reaching a channel that cannot be built.
MAX_QUEUE = 2**61 - 1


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


def subject(name: str, value) -> bytes:
    """A subject, reply subject or queue group: a `str` (encoded as UTF-8) or
    bytes-like, as the NUL-terminated string the ABI takes. The ABI takes UTF-8
    only; octets that are not are refused by the library as `InvalidArgument`."""
    if isinstance(value, str):
        return c_string(name, value)
    data = binary(name, value)
    if b"\0" in data:
        raise ValueError(f"{name} holds a null byte")
    return data


def binary(name: str, value) -> bytes:
    """A bytes-like argument as `bytes`. A `bytes` object is returned as it
    is; anything else bytes-like is copied once. A `str` is refused: a NATS
    payload is opaque octets, and the protocol assigns it no encoding."""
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
    """A duration in seconds, as the C ABI's milliseconds: finite and not
    negative, or `Configuration`."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} is a number of seconds")
    if not math.isfinite(value) or value < 0:
        raise Configuration(f"{name} must be a finite, non-negative number of seconds, not {value!r}")
    ms = round(value * 1000)
    if ms > _I64_MAX:
        raise Configuration(f"{name} is too large: {value!r} seconds")
    return ms


def integer(name: str, value, maximum: int, minimum: int = 0) -> int:
    """An integer argument within a C type's range, or `Configuration`."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} is an int")
    if not minimum <= value <= maximum:
        raise Configuration(f"{name} is {minimum} to {maximum}, not {value}")
    return value


def text(getter: Callable, handle, *args) -> Optional[str]:
    """A string getter's result (R7): the exact length, `NULL` as `None`."""
    length = ffi.new("size_t *")
    ptr = getter(handle, *args, length)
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
