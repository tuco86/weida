"""The failures of weida-http, as exception classes.

The Rust library has one `Error` of 14 variants; here each is a class under
`HttpError`, so `except HttpError` catches all of them and a caller branches
on the class it cares about:

    Exception
     └── HttpError
          ├── Io                 the transport failed (`os_errno`)
          ├── Timeout            a step ran out (`condition` names it)
          ├── Reset              the peer reset the stream (`reason_code`)
          ├── TooLarge           a body passed the caller's cap (`max`)
          ├── InvalidUrl         a URL the client cannot request (a ValueError too)
          └── ...

Every instance carries `errno` (the class name), `cause` (the library's text),
`condition` (the step or feature the library names, or `None`), `os_errno` (the
OS error of an `Io`), `reason_code` (the reset code of a `Reset`, HTTP/2's
RST_STREAM or HTTP/3's stream reset, saturated to a C int) and `max` (the cap
of a `TooLarge`). The attributes that do not apply to a class are `None`.

The classes whose cause is a value the caller wrote (`EncodeError`,
`InvalidUrl`, `Configuration`, `InvalidArgument`) are also `ValueError`, so
the refusal of a value built in Python and the refusal of the same value by
the library are one class either way.

The library reports a failure as a negative code (`WEIDA_HTTP_E*`) plus a
record on the calling thread. The table below is checked against the header's
constants at import, so a code the library adds that has no class here fails
the import instead of arriving as the base class.
"""

from typing import Dict, Optional, Type

from weida_http._native import ffi, lib

AGAIN = -lib.WEIDA_HTTP_EAGAIN
INTERRUPTED = -lib.WEIDA_HTTP_EINTR

# The codes of the library's own failures are 1..14; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_HTTP_EAGAIN


class HttpError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text."""

    errno: str = "HttpError"
    condition: Optional[str] = None
    os_errno: Optional[int] = None
    reason_code: Optional[int] = None
    max: Optional[int] = None

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


class Io(HttpError):
    """The transport failed; `os_errno` is the OS error when there was one."""


class Runtime(HttpError):
    """The reactor, the resolver or a task failed, or the context could not
    be created."""


class DecodeError(HttpError):
    """The peer sent octets the codec refused."""


class EncodeError(HttpError, ValueError):
    """A value this side was asked to send cannot be encoded: a method or
    field name that is not a token, a field value the wire cannot carry."""


class Tls(HttpError):
    """The TLS handshake or configuration failed, including TLS material the
    library refuses."""


class Timeout(HttpError):
    """A wait ran out: a step of a request (`condition` names it: the name
    lookup, the TCP connect, the TLS handshake, the response head), or the
    `timeout` of a blocking call."""


class ProtocolError(HttpError):
    """The peer broke HTTP, or this side was asked to send what the protocol
    forbids (a body past a declared `content-length`, a status outside 100
    to 999)."""


class Reset(HttpError):
    """The peer reset the stream; `reason_code` is the error code."""


class GoingAway(HttpError):
    """The request was not processed (GOAWAY or a refused stream): it is safe
    to send again."""


class ConnectionClosed(HttpError):
    """The connection or the server is closed, or a body writer or open
    request was already finished."""


class TooLarge(HttpError):
    """A body is longer than the caller's cap; `max` is the cap."""


class Unsupported(HttpError):
    """A feature this library does not offer (`CONNECT`, HTTP/2 without TLS,
    trailers on a length-delimited body); `condition` names it."""


class Configuration(HttpError, ValueError):
    """A value is unusable: an option the library refuses, a
    connection-specific field, `https` without TLS terms."""


class InvalidUrl(HttpError, ValueError):
    """A URL this client cannot request."""


class InvalidArgument(HttpError, ValueError):
    """`WEIDA_HTTP_EINVAL`: a value the ABI refuses before the library sees it."""


class Closed(HttpError):
    """`WEIDA_HTTP_ECLOSED`: the object was dropped, spent or consumed."""


class Panic(HttpError):
    """`WEIDA_HTTP_EPANIC`: the library caught a panic."""


class Interrupted(HttpError):
    """`WEIDA_HTTP_EINTR`: a signal reached the waiting thread."""


# Constant name (without `WEIDA_HTTP_`) to class. `EAGAIN` is the caller's own
# wait giving up, which is what `Timeout` means to a caller of a blocking call.
_BY_NAME: Dict[str, Type[HttpError]] = {
    "EIO": Io,
    "ERUNTIME": Runtime,
    "EDECODE": DecodeError,
    "EENCODE": EncodeError,
    "ETLS": Tls,
    "ETIMEOUT": Timeout,
    "EPROTOCOL": ProtocolError,
    "ERESET": Reset,
    "EGOING_AWAY": GoingAway,
    "ECONNECTION_CLOSED": ConnectionClosed,
    "ETOO_LARGE": TooLarge,
    "EUNSUPPORTED": Unsupported,
    "ECONFIGURATION": Configuration,
    "EINVALID_URL": InvalidUrl,
    "EAGAIN": Timeout,
    "EINTR": Interrupted,
    "EINVAL": InvalidArgument,
    "ECLOSED": Closed,
    "EPANIC": Panic,
}


def _table() -> Dict[int, Type[HttpError]]:
    """The class of each `WEIDA_HTTP_E*` constant of the header; an import
    error for a constant with no class."""
    table: Dict[int, Type[HttpError]] = {}
    marker = "WEIDA_HTTP_E"
    for name in dir(lib):
        if not name.startswith(marker):
            continue
        cls = _BY_NAME.get(name[len("WEIDA_HTTP_"):])
        if cls is None:
            raise ImportError(f"{name} = {getattr(lib, name)} has no exception class")
        table[getattr(lib, name)] = cls
    missing = set(_BY_NAME) - {name[len("WEIDA_HTTP_"):] for name in dir(lib) if name.startswith(marker)}
    if missing:
        raise ImportError(f"the header has no constant for {sorted(missing)}")
    return table


_BY_CODE = _table()


def class_of(code: int) -> Type[HttpError]:
    """The class for the positive library code `code`."""
    return _BY_CODE.get(code, HttpError)


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(
    code: int,
    cause: str,
    condition: Optional[str] = None,
    os_code: int = 0,
    reason: Optional[int] = None,
    maximum: Optional[int] = None,
) -> HttpError:
    """The exception for a failure recorded as these values."""
    cls = class_of(code)
    error = cls(cause)
    if cls is HttpError:
        error.errno = f"E{code}"
    error.condition = condition
    if cls is Io and os_code:
        error.os_errno = os_code
    if cls is Reset:
        error.reason_code = reason
    if cls is TooLarge:
        error.max = maximum
    return error


def error(rc: int) -> HttpError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    code = -rc
    if code >= _FIRST_ABI_CODE:
        # The ABI's codes record nothing: reading the record would show an
        # earlier failure of this thread.
        return build(code, _string(lib.weida_http_strerror(rc)) or "")
    return build(
        code,
        _string(lib.weida_http_last_error_message()) or _string(lib.weida_http_strerror(rc)) or "",
        _string(lib.weida_http_last_error_condition()),
        lib.weida_http_last_error_os_code(),
        lib.weida_http_last_error_reason(),
        lib.weida_http_last_error_max(),
    )


def check(rc: int) -> int:
    """Raises for a negative status, reading the record of the failing call
    on this thread right after it; returns a non-negative one."""
    if rc < 0:
        raise error(rc)
    return rc


def closed() -> Closed:
    """The refusal of a call on an object that was dropped, raised without
    calling C (`_wait.Owner`)."""
    return Closed("the object was dropped")
