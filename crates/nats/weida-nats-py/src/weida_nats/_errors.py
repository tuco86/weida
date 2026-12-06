"""The library's failure vocabulary, as exception classes.

    Exception
     └── NatsError                  `except NatsError` catches all
          ├── NoResponders          one class per variant of the library's error enum
          ├── RequestTimeout
          ├── PayloadTooLarge
          └── ...

Every instance carries `errno` (the class name), `cause` (why, the library's
own text), `condition` (the rule or the step that failed, where the library
names one: a subject's broken rule, the server's `-ERR` sentence, the
handshake step that was waiting), `max` (the bound that was exceeded, where
there is one) and `os_errno` (the OS error of an `Io`).

A caller writes the branch request-reply is made of: `except NoResponders`
for "nobody was listening, now", `except RequestTimeout` for "somebody may
well have been", instead of matching on the text of one exception. The
library keeps the two apart on purpose and so does this module.

The library reports a failure as a negative code (`WEIDA_NATS_E*`) plus a
record on the calling thread. The classes are derived from those constants at
import (the class of a constant is the CamelCase of its name), so a variant
the library adds that has no class here fails the import instead of arriving
as the base class. The five codes of the ABI itself (>= 100) have four
classes of their own (`InvalidArgument`, `Closed`, `Panic`, `Interrupted`)
and `EAGAIN`, the caller's own wait giving up, is a `RequestTimeout`: what a
blocking receive that ran out of time means to its caller.
"""

from typing import Dict, Optional, Type

from weida_nats._native import ffi, lib

AGAIN = -lib.WEIDA_NATS_EAGAIN
INTERRUPTED = -lib.WEIDA_NATS_EINTR

# The codes of the library's own failures are 1..25; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_NATS_EAGAIN


class NatsError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text,
    `condition` the rule or step that failed, `max` the bound that was
    exceeded and `os_errno` the OS error of an `Io`, each where there is one."""

    errno: str = "NatsError"
    condition: Optional[str] = None
    max: Optional[int] = None
    os_errno: Optional[int] = None

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


class Io(NatsError):
    """The transport failed; `os_errno` is the OS error when there was one."""


class Runtime(NatsError):
    """The reactor could not be created or used."""


class Decode(NatsError):
    """The server sent bytes that are not the protocol."""


class Encode(NatsError):
    """An operation could not be encoded: a header the block cannot carry."""


class Protocol(NatsError):
    """The server sent something the protocol does not allow here."""


class Server(NatsError):
    """The server answered `-ERR`; `condition` is its sentence, unchanged."""


class AuthenticationRequired(NatsError):
    """The server wants credentials this connection did not carry."""


class NonceMissing(NatsError):
    """A signing credential was given and the server sent no nonce."""


class Signature(NatsError):
    """The nonce could not be signed: the signer refused, raised, answered
    in the wrong shape, or took longer than its bound."""


class TlsRequired(NatsError):
    """The server's `INFO` demands TLS and none was configured."""


class TlsUnsupported(NatsError):
    """TLS was asked for and this build has none. Never raised: the library is
    built with TLS."""


class Tls(NatsError):
    """The TLS handshake failed."""


class PayloadTooLarge(NatsError):
    """A payload above the server's `max_payload`, refused before anything is
    written; `max` is the bound."""


class ControlLineTooLong(NatsError):
    """An operation's control line exceeds the bound; `max` is the bound."""


class HeadersUnsupported(NatsError):
    """A block of headers was published to a server that did not offer them."""


class NoResponders(NatsError):
    """A request got the `503` that says nobody was subscribed, now."""


class RequestTimeout(NatsError):
    """A request's window closed, or the `timeout` of a blocking receive ran
    out: somebody may well have been listening."""


class StaleConnection(NatsError):
    """The server stopped answering `PING`."""


class HandshakeTimeout(NatsError):
    """The connect did not finish inside `handshake_timeout`; `condition` is
    the step that was waiting."""


class WriteTimeout(NatsError):
    """The socket took no bytes inside `write_timeout`."""


class ConnectionGone(NatsError):
    """The connection ended under the call."""


class TooManySubscriptions(NatsError):
    """`max_subscriptions` is spent; `max` is the bound."""


class TooManyPendingRequests(NatsError):
    """`max_pending_requests` is spent; `max` is the bound."""


class InvalidSubject(NatsError):
    """A subject, reply subject or queue group breaks the grammar;
    `condition` names the rule."""


class Configuration(NatsError):
    """The library or this package refuses a value: an option, a window, a
    bound, the TLS material."""


class InvalidArgument(NatsError, ValueError):
    """`WEIDA_NATS_EINVAL`: a value the ABI refuses before the library sees it."""


class Closed(NatsError):
    """`WEIDA_NATS_ECLOSED`: the object was dropped, spent or consumed."""


class Panic(NatsError):
    """`WEIDA_NATS_EPANIC`: the library caught a panic."""


class Interrupted(NatsError):
    """`WEIDA_NATS_EINTR`: a signal reached the waiting thread."""


def _library_codes() -> Dict[int, Type[NatsError]]:
    """The class of every `WEIDA_NATS_E*` constant below the ABI's own codes:
    the CamelCase of the constant's name. A constant with no class fails the
    import."""
    table: Dict[int, Type[NatsError]] = {}
    marker = "WEIDA_NATS_E"
    for name in dir(lib):
        if not name.startswith(marker):
            continue
        value = getattr(lib, name)
        if value >= _FIRST_ABI_CODE:
            continue
        class_name = "".join(word.capitalize() for word in name[len(marker):].split("_"))
        cls = globals().get(class_name)
        if not (isinstance(cls, type) and issubclass(cls, NatsError)):
            raise ImportError(f"{name} = {value} has no exception class {class_name}")
        table[value] = cls
    return table


_BY_CODE: Dict[int, Type[NatsError]] = _library_codes()
_BY_CODE.update(
    {
        # The ABI's own codes: `EAGAIN` is the caller's wait giving up.
        lib.WEIDA_NATS_EAGAIN: RequestTimeout,
        lib.WEIDA_NATS_EINTR: Interrupted,
        lib.WEIDA_NATS_EINVAL: InvalidArgument,
        lib.WEIDA_NATS_ECLOSED: Closed,
        lib.WEIDA_NATS_EPANIC: Panic,
    }
)


def class_of(code: int) -> Type[NatsError]:
    """The class for the positive code `code`; the base for one this package
    does not know."""
    return _BY_CODE.get(code, NatsError)


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(
    code: int,
    cause: str,
    condition: Optional[str] = None,
    maximum: Optional[int] = None,
    os_code: int = 0,
) -> NatsError:
    """The exception for a failure recorded as these values."""
    cls = class_of(code)
    error = cls(cause)
    if cls is NatsError:
        error.errno = f"E{code}"
    error.condition = condition
    error.max = maximum
    if cls is Io and os_code:
        error.os_errno = os_code
    return error


def error(rc: int) -> NatsError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    code = -rc
    if code >= _FIRST_ABI_CODE:
        # The ABI's codes record nothing: reading the record would show an
        # earlier failure of this thread.
        return build(code, _string(lib.weida_nats_strerror(rc)) or "")
    maximum = lib.weida_nats_last_error_max()
    return build(
        code,
        _string(lib.weida_nats_last_error_message()) or _string(lib.weida_nats_strerror(rc)) or "",
        _string(lib.weida_nats_last_error_condition()),
        None if maximum < 0 else maximum,
        lib.weida_nats_last_error_os_code(),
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


def refusal(rc: int) -> ValueError:
    """A value the library refuses, as the `ValueError` a caller expects at
    the line that wrote it: the library's text names the rule."""
    return ValueError(error(rc).cause)
