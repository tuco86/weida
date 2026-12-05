"""ZeroMQ for Python, over the C ABI of `weida-zmq`.

`import weida_zmq` gets a context, eleven socket types and libzmq's errno
vocabulary as exception classes. Underneath is `libweida_zmq`, the C ABI of
`weida-zmq`, a ZeroMQ (ZMTP 3.1) implementation with no libzmq, no `weida`
and no `weida-protocol` in it, loaded through cffi: the wheel carries the
library, so installing needs no Rust toolchain and no compiler.

```python
import asyncio
import weida_zmq

async def main():
    context = weida_zmq.Context()
    server = weida_zmq.RepSocket(context)
    client = weida_zmq.ReqSocket(context)
    endpoint = await server.bind("tcp://127.0.0.1:0")   # the chosen port
    await client.connect(endpoint)

    await client.send(b"Hello")
    assert await server.recv() == [b"Hello"]
    await server.send(b"World")
    assert await client.recv() == [b"World"]

    await context.shutdown()

asyncio.run(main())
```

# Asyncio first

Every call is a coroutine, driven on the reactor the context owns; nothing
blocks the event loop and nothing holds the GIL while waiting. A cancelled
task cancels the operation underneath rather than leaving it running. The
synchronous surface, the same eleven types for a process with no loop at all,
is `weida_zmq.sync`, which implements nothing of its own.

# Errors

Every failure is a class of this module, named for libzmq's errno and derived
from `weida_zmq.ZmqError`, carrying `errno` and `cause`:

```python
try:
    await socket.recv()
except weida_zmq.EFSM as wrong_order:
    assert wrong_order.errno == "EFSM"
```

# What differs from `pyzmq`

Row by row in `docs/libraries/zmq-py.md`, this package's parity document.
"""

from weida_zmq import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_zmq._devices import CONTROL_PAUSE, CONTROL_RESUME, CONTROL_STATISTICS, CONTROL_TERMINATE
from weida_zmq._errors import (
    EACCES,
    EADDRINUSE,
    EADDRNOTAVAIL,
    EAGAIN,
    EFSM,
    EHOSTUNREACH,
    EINTR,
    EINVAL,
    EIO,
    EMFILE,
    EMSGSIZE,
    EMTHREAD,
    ENOCOMPATPROTO,
    ENOENT,
    ENOTSOCK,
    ENOTSUP,
    EPROTONOSUPPORT,
    ETERM,
    ETIMEDOUT,
    Closed,
    InvalidArgument,
    Interrupted,
    Panic,
    ZmqError,
)
from weida_zmq._identity import CurveKey, Peer, RoutingId, ZapUserId, curve_keypair
from weida_zmq._native import LIBRARY_PATH, ffi, lib
from weida_zmq._options import OPTIONS, ContextOptions, SocketOptions, ZmqOption, option
from weida_zmq._values import Discarded, MonitorEvent, Multipart, ProxyStatistics, Published, Sent
from weida_zmq._version import __version__
from weida_zmq.asyncio import (
    Context,
    DealerRecv,
    DealerSend,
    DealerSocket,
    Monitor,
    PairRecv,
    PairSend,
    PairSocket,
    PubSocket,
    PullSocket,
    PushSocket,
    RepSocket,
    ReqSocket,
    RouterRecv,
    RouterSend,
    RouterSocket,
    SubSocket,
    XPubPublish,
    XPubRecv,
    XPubSocket,
    XSubRecv,
    XSubSend,
    XSubSocket,
    proxy,
    proxy_steerable,
)

#: `ZMQ_LINGER` as a finite budget, in seconds: where libzmq's is infinite.
DEFAULT_CLOSE_BUDGET = lib.WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS / 1000
#: `ZMQ_MAXMSGSIZE`'s default, in bytes: where libzmq's is "no limit".
DEFAULT_MAX_MESSAGE_SIZE = lib.WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE
#: `ZMQ_MAX_SOCKETS`'s default.
DEFAULT_MAX_SOCKETS = lib.WEIDA_ZMQ_DEFAULT_MAX_SOCKETS
#: Where a ZAP handler binds its REP socket (27/ZAP).
ZAP_ENDPOINT = ffi.string(lib.weida_zmq_zap_endpoint()).decode()


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_zmq_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_zmq`, or `libweida_full` when `weida-native-full` is installed
    at this version (and then the same file `weida` loaded)."""
    return LIBRARY_PATH


__all__ = [
    "CONTROL_PAUSE",
    "CONTROL_RESUME",
    "CONTROL_STATISTICS",
    "CONTROL_TERMINATE",
    "EACCES",
    "EADDRINUSE",
    "EADDRNOTAVAIL",
    "EAGAIN",
    "EFSM",
    "EHOSTUNREACH",
    "EINTR",
    "EINVAL",
    "EIO",
    "EMFILE",
    "EMSGSIZE",
    "EMTHREAD",
    "ENOCOMPATPROTO",
    "ENOENT",
    "ENOTSOCK",
    "ENOTSUP",
    "EPROTONOSUPPORT",
    "ETERM",
    "ETIMEDOUT",
    "Closed",
    "Context",
    "ContextOptions",
    "CurveKey",
    "DEFAULT_CLOSE_BUDGET",
    "DEFAULT_MAX_MESSAGE_SIZE",
    "DEFAULT_MAX_SOCKETS",
    "DealerRecv",
    "DealerSend",
    "DealerSocket",
    "Discarded",
    "InvalidArgument",
    "Interrupted",
    "Monitor",
    "MonitorEvent",
    "Multipart",
    "OPTIONS",
    "PairRecv",
    "PairSend",
    "PairSocket",
    "Panic",
    "Peer",
    "ProxyStatistics",
    "PubSocket",
    "Published",
    "PullSocket",
    "PushSocket",
    "RepSocket",
    "ReqSocket",
    "RouterRecv",
    "RouterSend",
    "RouterSocket",
    "RoutingId",
    "Sent",
    "SocketOptions",
    "SubSocket",
    "XPubPublish",
    "XPubRecv",
    "XPubSocket",
    "XSubRecv",
    "XSubSend",
    "XSubSocket",
    "ZAP_ENDPOINT",
    "ZapUserId",
    "ZmqError",
    "ZmqOption",
    "__version__",
    "curve_keypair",
    "library_path",
    "option",
    "proxy",
    "proxy_steerable",
    "sync",
    "version",
]
