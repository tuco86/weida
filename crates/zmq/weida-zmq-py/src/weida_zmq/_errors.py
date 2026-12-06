"""libzmq's errno vocabulary, as exception classes.

    Exception
     └── ZmqError                   `except ZmqError` catches all
          ├── EAGAIN                one class per errno name of the library
          ├── EFSM
          ├── ETERM
          └── ...

`except EAGAIN` for a timeout and `except EFSM` for a REQ socket out of step
are the branches the zguide's recipes are made of, instead of matching the
text of a `RuntimeError`. Every instance carries `errno` (the class name) and
`cause` (why, the library's own text).

The library reports a failure as a negative code (`WEIDA_ZMQ_E*`) plus a
record on the calling thread. The classes are derived from the header's
constants at import, so a code the library adds that has no class here fails
the import instead of arriving as the base class. Four classes are the C
ABI's own and have no libzmq errno: `InvalidArgument` (a value the ABI
refuses before the library sees it), `Closed` (an object that was dropped or
consumed), `Panic` and `Interrupted` (a signal reached a waiting thread).

Two kinds of `EAGAIN` share the class and are told apart by `expired`: the
library's own (a `ZMQ_SNDTIMEO` or `ZMQ_RCVTIMEO` that ran out, a
`ZMQ_DONTWAIT` call that found nothing), and the caller's own wait giving
up (`timeout=`), which is the only one a waiter may retry.
"""

import itertools
from typing import Callable, Dict, Optional, Type

from weida_zmq._native import ffi, lib

AGAIN = -lib.WEIDA_ZMQ_EAGAIN
INTERRUPTED = -lib.WEIDA_ZMQ_EINTR

# The codes of the library's own failures are 1..18; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_ZMQ_EAGAIN


class ZmqError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text."""

    errno: str = "ZmqError"
    # Set on an `EAGAIN` that is the caller's own wait giving up (R4), as
    # opposed to the library's `EAGAIN`.
    expired: bool = False

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


class EAGAIN(ZmqError):
    """The operation would have blocked, or the call's wait ran out."""


class EFSM(ZmqError):
    """The socket is out of step with its pattern (a REQ that must receive)."""


class ETERM(ZmqError):
    """The context was shut down."""


class EHOSTUNREACH(ZmqError):
    """A ROUTER with `ZMQ_ROUTER_MANDATORY` had no peer for the routing id."""


class EMFILE(ZmqError):
    """The context's socket ceiling (`ZMQ_MAX_SOCKETS`) is reached."""


class EINVAL(ZmqError):
    """An endpoint, an option or a value the library refuses."""


class EPROTONOSUPPORT(ZmqError):
    """A transport this library does not implement."""


class ENOCOMPATPROTO(ZmqError):
    """The transport does not fit the socket type."""


class EACCES(ZmqError):
    """The operating system refused access."""


class EADDRINUSE(ZmqError):
    """The endpoint is bound already."""


class EADDRNOTAVAIL(ZmqError):
    """The address is not one of this host."""


class ENOTSOCK(ZmqError):
    """The socket is closed, split, or gone."""


class EINTR(ZmqError):
    """A call of the library that the operating system interrupted."""


class EMTHREAD(ZmqError):
    """No reactor thread could be made, or none is ambient."""


class EMSGSIZE(ZmqError):
    """A message exceeds `ZMQ_MAXMSGSIZE`."""


class ENOTSUP(ZmqError):
    """The operation is not supported by this socket type."""


class ETIMEDOUT(ZmqError):
    """A connect or a handshake ran out its bound."""


class ENOENT(ZmqError):
    """There is no such endpoint to unbind."""


class EIO(ZmqError):
    """The transport failed."""


class InvalidArgument(ZmqError, ValueError):
    """`WEIDA_ZMQ_EINVAL`: a value the ABI refuses before the library sees it."""


class Closed(ZmqError):
    """`WEIDA_ZMQ_ECLOSED`: the object was dropped, spent or consumed."""


class Panic(ZmqError):
    """`WEIDA_ZMQ_EPANIC`: the library caught a panic."""


class Interrupted(ZmqError):
    """`WEIDA_ZMQ_EINTR`: a signal reached the waiting thread."""


# The constants whose class is not the constant's own name.
_RENAMED = {"EINVALID_VALUE": "EINVAL", "EINTERRUPTED": "EINTR"}

_ABI: Dict[int, Type[ZmqError]] = {
    lib.WEIDA_ZMQ_EAGAIN: EAGAIN,
    lib.WEIDA_ZMQ_EINTR: Interrupted,
    lib.WEIDA_ZMQ_EINVAL: InvalidArgument,
    lib.WEIDA_ZMQ_ECLOSED: Closed,
    lib.WEIDA_ZMQ_EPANIC: Panic,
}


def _library_classes() -> Dict[int, Type[ZmqError]]:
    """The class of every library code, from the header's constants."""
    table: Dict[int, Type[ZmqError]] = {}
    for name in dir(lib):
        if not name.startswith("WEIDA_ZMQ_E") or name.startswith("WEIDA_ZMQ_EVENT"):
            continue
        value = getattr(lib, name)
        if value >= _FIRST_ABI_CODE:
            if value not in _ABI:
                raise ImportError(f"{name} = {value} is an ABI code this package has no class for")
            continue
        class_name = _RENAMED.get(name[len("WEIDA_ZMQ_"):], name[len("WEIDA_ZMQ_"):])
        cls = globals().get(class_name)
        if not (isinstance(cls, type) and issubclass(cls, ZmqError)):
            raise ImportError(f"{name} = {value} has no exception class {class_name}")
        table[value] = cls
    return table


_LIBRARY = _library_classes()
# Every errno class, by name: the 18 of the library's own codes and `EAGAIN`,
# which is the ABI's code for "would block" and the library's.
NAMES = tuple(sorted({cls.__name__ for cls in _LIBRARY.values()} | {EAGAIN.__name__}))


def class_of(code: int) -> Type[ZmqError]:
    """The class for the positive code `code`."""
    return _LIBRARY.get(code) or _ABI.get(code) or ZmqError


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(code: int, cause: str, expired: bool = False) -> ZmqError:
    """The exception for a failure recorded as these values."""
    cls = class_of(code)
    failure = cls(cause)
    if cls is ZmqError:
        failure.errno = f"E{code}"
    failure.expired = expired
    return failure


# A negative code that stands for an exception already built: the library's
# own `EAGAIN` must reach a waiter that treats `-WEIDA_ZMQ_EAGAIN` as "not
# ready" (`_wait.py` retries it), so an attempt that sees one swaps it for a
# code from here, and `check` hands the exception back.
_DEFERRED_BASE = -(1 << 40)
_deferred: Dict[int, ZmqError] = {}
_counter = itertools.count()


def defer(failure: ZmqError) -> int:
    """A code `check` turns back into `failure`."""
    code = _DEFERRED_BASE - next(_counter)
    _deferred[code] = failure
    return code


def _cause(code: int, rc: int) -> str:
    """The words of the failure the call just recorded. The library's text
    starts with its errno (`EFSM: a REQ socket must ...`), which `errno`
    carries already."""
    message = _string(lib.weida_zmq_last_error_message())
    if not message:
        return _string(lib.weida_zmq_strerror(rc)) or ""
    errno = _string(lib.weida_zmq_last_error_errno())
    if errno and message.startswith(errno + ": "):
        return message[len(errno) + 2:]
    return message


def error(rc: int) -> ZmqError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    if rc <= _DEFERRED_BASE:
        return _deferred.pop(rc)
    code = -rc
    if code >= _FIRST_ABI_CODE:
        library_says = code == lib.WEIDA_ZMQ_EAGAIN and lib.weida_zmq_last_error_errno() != ffi.NULL
        return build(code, _cause(code, rc), expired=code == lib.WEIDA_ZMQ_EAGAIN and not library_says)
    return build(code, _cause(code, rc))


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


def is_busy(rc: int) -> bool:
    """Whether `rc` is "another call holds this socket" (`-WEIDA_ZMQ_EAGAIN`
    with no libzmq errno): call again once it is released."""
    return rc == AGAIN and lib.weida_zmq_last_error_errno() == ffi.NULL


def telling_the_library_apart(attempt: Callable[[int], int]) -> Callable[[int], int]:
    """Wraps an attempt (`_wait.py`) so that the library's own `EAGAIN` (a
    `ZMQ_RCVTIMEO` that ran out) is not mistaken for "not ready yet"."""

    def run(timeout_ms: int) -> int:
        rc = attempt(timeout_ms)
        if rc == AGAIN and lib.weida_zmq_last_error_errno() != ffi.NULL:
            return defer(error(rc))
        return rc

    return run
