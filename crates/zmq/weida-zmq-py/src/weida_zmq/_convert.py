"""Python values to the C ABI's argument shapes, and its results back.

Every converter raises where the value is written, with the argument's
name: a `TypeError` for a value of the wrong kind, `EINVAL` for one the
library or the C types cannot hold (the class the previous binding raised, so an
`except EINVAL` written against it keeps working).
"""

import math
from typing import Callable, Optional, Tuple

from weida_zmq._errors import EINVAL
from weida_zmq._native import ffi

_I64_MAX = 2**63 - 1


def c_string(name: str, value) -> bytes:
    """A `str` argument as the C string the ABI takes."""
    if not isinstance(value, str):
        raise TypeError(f"{name} is a str")
    if "\0" in value:
        raise EINVAL(f"{name} holds a null byte")
    return value.encode()


def binary(name: str, value) -> bytes:
    """A bytes-like argument as `bytes`. A `bytes` object is returned as it
    is; anything else bytes-like is copied once. A `str` is refused: a
    payload is `bytes`, and guessing an encoding for somebody else's wire
    format is not this library's to guess, so the caller encodes it."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        raise TypeError(f"{name} is bytes-like, not str: encode it first")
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


def seconds(name: str, value) -> float:
    """A duration in seconds the C ABI can carry as milliseconds, checked
    where it is given rather than rounded into something usable."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} is a number of seconds")
    if not math.isfinite(value) or value < 0:
        raise EINVAL(f"{name} must be a finite, non-negative number of seconds, not {value}")
    if value * 1000 > _I64_MAX:
        raise EINVAL(f"{name} is too large: {value} seconds")
    return value


def millis(name: str, value) -> int:
    """A duration in seconds, as the C ABI's milliseconds."""
    return round(seconds(name, value) * 1000)


def timeout(value) -> Optional[float]:
    """The `timeout=` argument of a call: `None` for what `ZMQ_SNDTIMEO` and
    `ZMQ_RCVTIMEO` allow, else seconds."""
    if value is None:
        return None
    try:
        return seconds("a timeout", value)
    except EINVAL as refused:
        raise EINVAL(
            f"{refused.cause}; omit it to wait as long as ZMQ_SNDTIMEO/ZMQ_RCVTIMEO allow"
        ) from None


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
