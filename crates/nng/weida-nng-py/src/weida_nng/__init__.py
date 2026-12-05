"""nanomsg/NNG's Scalability Protocols for Python over the C ABI of `weida-nng`.

`import weida_nng` gets a context, eleven socket types, `nng_ctx` as Python
objects and NNG's errno vocabulary as exception classes. Underneath is
`libweida_nng`, the C ABI of the `weida-nng` library (an SP implementation with
no C library of its own, no `weida` and no `weida-protocol` in it), loaded
through cffi: the wheel carries the library, so installing needs no Rust
toolchain and no compiler.

```python
import asyncio
import weida_nng

async def main():
    context = weida_nng.Context()
    server = weida_nng.RepSocket(context)
    client = weida_nng.ReqSocket(context)
    url = await server.listen("tcp://127.0.0.1:0")   # the chosen port
    await client.dial(url)

    await client.send(b"Hello")
    assert await server.recv() == b"Hello"
    await server.send(b"World")
    assert await client.recv() == b"World"

    await context.shutdown()

asyncio.run(main())
```

# Asyncio first, and a blocking surface beside it

The classes at this level (`Context`, the sockets and their contexts) are the
asyncio surface, also reachable as `weida_nng.asyncio`: every call that can
wait is a coroutine, driven on the reactor the context owns. `weida_nng.sync` is
the same sockets for a program with no event loop. The value classes
(`SocketOptions`, `EndpointOptions`, `Tls`, `Message`, `Broadcast`) and the
exception family are the same objects in both.

# TLS, raw sockets and pipes

`SocketOptions(tls=Tls(...))` configures `tls+tcp://` (`AuthMode` says how a
peer is authenticated). `RawSocket` and `device` hand the protocol header to the
application and forward between two raw sockets. `socket.pipes()` and
`socket.pipe_events()` say what is connected: a `PipeInfo` carries the peer
credentials of an `ipc://` pipe and what TLS verified, and the pipe-event stream
lets an application accept or reject a connection before it becomes a pipe.
`dial` and `listen` take `EndpointOptions`, the per-endpoint receive limit.

# Errors

Every failure is a class of this module, named for NNG's errno and derived from
`weida_nng.NngError`, carrying `errno`, `cause` and `condition`:

```python
try:
    await responder.send(b"unasked")
except weida_nng.ESTATE as wrong_order:
    assert wrong_order.errno == "ESTATE"
```

# What differs from NNG

Row by row in `docs/libraries/nng-py.md`, the parity document of this package.
"""

from weida_nng import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_nng._errors import (
    EADDRINUSE,
    EADDRINVAL,
    EAGAIN,
    ECANCELED,
    ECLOSED,
    ECONNABORTED,
    ECONNREFUSED,
    ECONNRESET,
    EINTR,
    EINVAL,
    EMSGSIZE,
    ENOENT,
    ENOFILES,
    ENOTSUP,
    EPEERAUTH,
    EPERM,
    EPROTO,
    EREADONLY,
    ESTATE,
    ESYSERR,
    ETIMEDOUT,
    EUNREACHABLE,
    EWRITEONLY,
    Closed,
    InvalidArgument,
    NngError,
    Panic,
)
from weida_nng._native import LIBRARY_PATH, ffi, lib
from weida_nng._pipes import PipeEvent, PipeInfo
from weida_nng._values import (
    OPTIONS,
    PROTOCOLS,
    AuthMode,
    Broadcast,
    EndpointOptions,
    Message,
    NngOption,
    SocketOptions,
    Tls,
    option,
)
from weida_nng._version import __version__
from weida_nng.asyncio import (
    BusSocket,
    Context,
    Pair0Socket,
    Pair1Socket,
    PipeEvents,
    PubSocket,
    PullSocket,
    PushSocket,
    RawSocket,
    RepSocket,
    ReplyContext,
    ReqContext,
    ReqSocket,
    RespondentSocket,
    SubSocket,
    SurveyContext,
    SurveyorSocket,
    device,
)

# The numbers a caller compares a configuration against, from the library
# rather than retyped here (durations in seconds, as everywhere in this package).
DEFAULT_MAX_SOCKETS = lib.WEIDA_NNG_DEFAULT_MAX_SOCKETS
DEFAULT_MAX_PIPES = lib.WEIDA_NNG_DEFAULT_MAX_PIPES
DEFAULT_RECV_MAX_SIZE = lib.WEIDA_NNG_DEFAULT_RECV_MAX_SIZE
MAX_QUEUE_DEPTH = lib.WEIDA_NNG_MAX_QUEUE_DEPTH
NNG_MAX_TTL = lib.WEIDA_NNG_NNG_MAX_TTL
SPEC_MAX_TTL = lib.WEIDA_NNG_SPEC_MAX_TTL
NNG_MAXADDRLEN = lib.WEIDA_NNG_MAXADDRLEN
DEFAULT_CLOSE_BUDGET = lib.WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS / 1000
DEFAULT_SURVEY_TIME = lib.WEIDA_NNG_DEFAULT_SURVEY_TIME_MS / 1000
DEFAULT_RESEND_TIME = lib.WEIDA_NNG_DEFAULT_RESEND_TIME_MS / 1000


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_nng_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_nng`, or `libweida_full` when `weida-native-full` is installed at
    this version (and then the same file `weida` loaded)."""
    return LIBRARY_PATH


__all__ = [
    "AuthMode",
    "Broadcast",
    "BusSocket",
    "Closed",
    "Context",
    "DEFAULT_CLOSE_BUDGET",
    "DEFAULT_MAX_PIPES",
    "DEFAULT_MAX_SOCKETS",
    "DEFAULT_RECV_MAX_SIZE",
    "DEFAULT_RESEND_TIME",
    "DEFAULT_SURVEY_TIME",
    "EADDRINUSE",
    "EADDRINVAL",
    "EAGAIN",
    "ECANCELED",
    "ECLOSED",
    "ECONNABORTED",
    "ECONNREFUSED",
    "ECONNRESET",
    "EINTR",
    "EINVAL",
    "EMSGSIZE",
    "ENOENT",
    "ENOFILES",
    "ENOTSUP",
    "EPEERAUTH",
    "EPERM",
    "EPROTO",
    "EREADONLY",
    "ESTATE",
    "ESYSERR",
    "ETIMEDOUT",
    "EUNREACHABLE",
    "EWRITEONLY",
    "EndpointOptions",
    "InvalidArgument",
    "MAX_QUEUE_DEPTH",
    "Message",
    "NNG_MAXADDRLEN",
    "NNG_MAX_TTL",
    "NngError",
    "NngOption",
    "OPTIONS",
    "PROTOCOLS",
    "Pair0Socket",
    "Pair1Socket",
    "Panic",
    "PipeEvent",
    "PipeEvents",
    "PipeInfo",
    "PubSocket",
    "PullSocket",
    "PushSocket",
    "RawSocket",
    "RepSocket",
    "ReplyContext",
    "ReqContext",
    "ReqSocket",
    "RespondentSocket",
    "SPEC_MAX_TTL",
    "SocketOptions",
    "SubSocket",
    "SurveyContext",
    "SurveyorSocket",
    "Tls",
    "__version__",
    "device",
    "library_path",
    "option",
    "version",
]
