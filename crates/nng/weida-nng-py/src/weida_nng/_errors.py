"""NNG's errno vocabulary, as exception classes.

`weida_nng.ESTATE`, `weida_nng.ETIMEDOUT`, `weida_nng.ECLOSED` and twenty more,
each its own class under `weida_nng.NngError`, each instance carrying `errno`
(the class name), `cause` (the library's text) and `condition` (NNG's name for
it, `"NNG_ESTATE"`, when the library names one). A caller writes `except
ETIMEDOUT` for a survey that ended and `except ESTATE` for a reply nobody asked
for, instead of matching on the text of a `RuntimeError`.

The library reports a failure as a negative code plus a record on the calling
thread. Its 23 codes are the variants of `weida_nng::Error`, and four of them
are named like codes of the ABI itself while meaning something else (the table
of `docs/c/nng.md`, "Errors"); the classes here are named for NNG, so:

    WEIDA_NNG_EOBJECT_CLOSED  ->  ECLOSED
    WEIDA_NNG_EINVALID_VALUE  ->  EINVAL
    WEIDA_NNG_EWOULD_BLOCK    ->  EAGAIN
    WEIDA_NNG_EINTERRUPTED    ->  EINTR

The ABI's own codes (100 and up) describe the caller's wait and handle, and
record nothing: a wait that gave up is `ETIMEDOUT`, which is what it means to a
caller of a blocking receive, a signal is `EINTR`, and the three that are only
the ABI's, a value it refuses before the library sees it, a handle that was
dropped and a panic caught at the boundary, are `InvalidArgument`, `Closed` and
`Panic`. Every constant of the header is mapped at import: one with no class
fails the import instead of arriving as the base class.
"""

from typing import Dict, Optional, Type

from weida_nng._native import ffi, lib

AGAIN = -lib.WEIDA_NNG_EAGAIN
INTERRUPTED = -lib.WEIDA_NNG_EINTR

# The codes of the library's own failures are 1..23; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_NNG_EAGAIN


class NngError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text
    and `condition` NNG's name for the failure (`"NNG_ESTATE"`), if the library
    names one."""

    errno: str = "NngError"
    condition: Optional[str] = None

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


class ESTATE(NngError):
    """The object is in the wrong state for the call: a reply nobody asked for,
    a second request on a context that has one outstanding, a survey that
    already ended."""


class ETIMEDOUT(NngError):
    """A bound ran out: `send_timeout`, `recv_timeout`, a survey's deadline, the
    handshake, or the caller's own wait."""


class ECLOSED(NngError):
    """The socket, pipe, context or dialler was closed by its `close` or by a
    shutdown; the object is still there."""


class EMSGSIZE(NngError):
    """A message is larger than `recv_max_size` allows."""


class ECONNREFUSED(NngError):
    """Nothing listens at the address."""


class ECONNABORTED(NngError):
    """The connection was aborted."""


class ECONNRESET(NngError):
    """The peer reset the connection."""


class EUNREACHABLE(NngError):
    """The address cannot be reached."""


class EADDRINUSE(NngError):
    """The address is already bound."""


class EADDRINVAL(NngError):
    """The address is not one this library accepts."""


class ENOTSUP(NngError):
    """Not supported: a transport, an option or a call this library refuses, with
    the reason in `cause`."""


class EINVAL(NngError):
    """A value the library refuses, raised where it is configured."""


class EAGAIN(NngError):
    """The operation would have blocked and the caller asked it not to."""


class EPROTO(NngError):
    """A protocol error: a peer that may not pair, or a malformed header."""


class EPEERAUTH(NngError):
    """The peer failed authentication: its TLS certificate did not verify, or a
    pipe-event handler rejected it."""


class EPERM(NngError):
    """The operation is not permitted."""


class ENOENT(NngError):
    """There is no such entry: an unsubscribe of a prefix that is not held."""


class EREADONLY(NngError):
    """The option can be read and not written."""


class EWRITEONLY(NngError):
    """The option can be written and not read: a TLS key."""


class ECANCELED(NngError):
    """The operation was cancelled."""


class EINTR(NngError):
    """The operation was interrupted by a signal."""


class ENOFILES(NngError):
    """A resource ceiling was reached: the context's sockets, or the OS refused
    the descriptors or threads."""


class ESYSERR(NngError):
    """The operating system failed in a way no other name describes."""


class InvalidArgument(NngError, ValueError):
    """`WEIDA_NNG_EINVAL`: a value the ABI refuses before the library sees it."""


class Closed(NngError):
    """`WEIDA_NNG_ECLOSED`: the object was dropped, spent or consumed."""


class Panic(NngError):
    """`WEIDA_NNG_EPANIC`: the library caught a panic."""


# The classes of the library's own codes, by the constant that carries each.
_VARIANTS: Dict[str, Type[NngError]] = {
    "WEIDA_NNG_ESTATE": ESTATE,
    "WEIDA_NNG_ETIMEDOUT": ETIMEDOUT,
    "WEIDA_NNG_EOBJECT_CLOSED": ECLOSED,
    "WEIDA_NNG_EMSGSIZE": EMSGSIZE,
    "WEIDA_NNG_ECONNREFUSED": ECONNREFUSED,
    "WEIDA_NNG_ECONNABORTED": ECONNABORTED,
    "WEIDA_NNG_ECONNRESET": ECONNRESET,
    "WEIDA_NNG_EUNREACHABLE": EUNREACHABLE,
    "WEIDA_NNG_EADDRINUSE": EADDRINUSE,
    "WEIDA_NNG_EADDRINVAL": EADDRINVAL,
    "WEIDA_NNG_ENOTSUP": ENOTSUP,
    "WEIDA_NNG_EINVALID_VALUE": EINVAL,
    "WEIDA_NNG_EWOULD_BLOCK": EAGAIN,
    "WEIDA_NNG_EPROTO": EPROTO,
    "WEIDA_NNG_EPEERAUTH": EPEERAUTH,
    "WEIDA_NNG_EPERM": EPERM,
    "WEIDA_NNG_ENOENT": ENOENT,
    "WEIDA_NNG_EREADONLY": EREADONLY,
    "WEIDA_NNG_EWRITEONLY": EWRITEONLY,
    "WEIDA_NNG_ECANCELED": ECANCELED,
    "WEIDA_NNG_EINTERRUPTED": EINTR,
    "WEIDA_NNG_ENOFILES": ENOFILES,
    "WEIDA_NNG_ESYSERR": ESYSERR,
}

# The ABI's own codes. `EAGAIN` is the caller's wait giving up, which is what
# `ETIMEDOUT` means to the caller of a blocking call.
_ABI: Dict[str, Type[NngError]] = {
    "WEIDA_NNG_EAGAIN": ETIMEDOUT,
    "WEIDA_NNG_EINTR": EINTR,
    "WEIDA_NNG_EINVAL": InvalidArgument,
    "WEIDA_NNG_ECLOSED": Closed,
    "WEIDA_NNG_EPANIC": Panic,
}


def _by_code() -> Dict[int, Type[NngError]]:
    """The class of every `WEIDA_NNG_E*` constant of the header, by value. A
    constant this package has no class for fails the import."""
    table: Dict[int, Type[NngError]] = {}
    known = {**_VARIANTS, **_ABI}
    for name in dir(lib):
        if not name.startswith("WEIDA_NNG_E"):
            continue
        if name not in known:
            raise ImportError(f"{name} = {getattr(lib, name)} has no exception class in weida_nng")
        table[getattr(lib, name)] = known[name]
    missing = set(known) - {name for name in dir(lib) if name.startswith("WEIDA_NNG_E")}
    if missing:
        raise ImportError(f"the header has no {sorted(missing)[0]}: weida_nng is newer than libweida_nng")
    return table


_CLASS_OF = _by_code()


def class_of(code: int) -> Type[NngError]:
    """The class for the positive library or ABI code `code`."""
    return _CLASS_OF.get(code, NngError)


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(code: int, message: str, condition: Optional[str] = None) -> NngError:
    """The exception for a failure recorded as these values. The library's
    message is its `Display` text, which starts with the condition
    (`NNG_ESTATE: ...`); `cause` is what follows it."""
    cls = class_of(code)
    cause = message
    if condition is not None and message.startswith(condition + ": "):
        cause = message[len(condition) + 2 :]
    failure = cls(cause)
    if cls is NngError:
        failure.errno = f"E{code}"
    failure.condition = condition
    return failure


def error(rc: int) -> NngError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    code = -rc
    if code >= _FIRST_ABI_CODE:
        # The ABI's codes record nothing: reading the record would show an
        # earlier failure of this thread.
        return build(code, _string(lib.weida_nng_strerror(rc)) or "")
    return build(
        code,
        _string(lib.weida_nng_last_error_message()) or _string(lib.weida_nng_strerror(rc)) or "",
        _string(lib.weida_nng_last_error_condition()),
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


def would_block() -> EAGAIN:
    """`EAGAIN` as NNG says it, for a receive made with `recv_nowait` that has
    nothing to take (the ABI's own `EAGAIN`, 100, is the caller's wait giving
    up and is `ETIMEDOUT`)."""
    return build(lib.WEIDA_NNG_EWOULD_BLOCK, "the operation would block", "NNG_EAGAIN")  # type: ignore[return-value]


def invalid(message: str) -> EINVAL:
    """`EINVAL`: a value no configuration can hold, refused where it is
    written."""
    return build(lib.WEIDA_NNG_EINVALID_VALUE, message, "NNG_EINVAL")  # type: ignore[return-value]
