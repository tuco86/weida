"""AMQP 1.0 for Python over the C ABI of `weida-amqp`.

`import weida_amqp` gets a connection, sessions, links and the
specification's own error conditions as exception classes. Underneath is
`libweida_amqp`, the C ABI of the `weida-amqp` client (an AMQP 1.0 client with
no C library of its own, no `weida` and no `weida-protocol` in it), loaded
through cffi: the wheel carries the library, so installing needs no Rust
toolchain and no compiler.

```python
import asyncio
import weida_amqp

async def main():
    connection = await weida_amqp.connect("127.0.0.1", 5672, container_id="app")
    session = await connection.begin()

    sender = await session.attach("orders", "sender", "/queues/orders")
    outcome = await sender.send(b"an order")
    assert outcome.name == "accepted"          # what the receiver committed to
    assert not outcome.may_be_redelivered

    receiver = await session.attach("invoices", "receiver", "/queues/invoices")
    await receiver.grant_credit(10)            # nothing arrives before this
    async for delivery in receiver:
        print(delivery.body(), delivery.application_properties())
        await receiver.accept(delivery.delivery_id)
        break

    await connection.close()

asyncio.run(main())
```

# Three things this surface insists on

* **`await send` returns the delivery's terminal state**, not a boolean. On an
  unsettled link the coroutine completes when the peer's `disposition` has
  settled the delivery, so the `await` means "the receiver told me what
  happened". On a `settled`-mode link it returns `None`, because nothing is
  coming and nothing can be concluded: the mode's whole cost, reported rather
  than hidden.
* **Credit is granted explicitly.** `grant_credit(n)` and nothing before it.
  AMQP's link credit is the receiver's instrument, and a package that granted
  some behind the caller's back would be choosing its prefetch.
* **The answering `attach` is data.** `negotiated()` reports the settle modes
  actually in force and the termini the peer actually created, because a broker
  may narrow what was asked for.

# Two surfaces of one shape

The classes at this level (`connect`, `Connection`, `Session`, `Link`) are the
asyncio surface, also reachable as `weida_amqp.asyncio`. `weida_amqp.sync` is
the same client for a program with no event loop; the value classes
(`Message`, `Source`, `Target`, `TlsClient`, `Delivery`, `Outcome`, `Credit`,
`Windows`, `Negotiated`) and the exception family are the same objects in
both.

# Errors

Two vocabularies in one family, both under `weida_amqp.AmqpError`: one class
per client-side failure (`HandshakeTimeout`, `ConnectionGone`, `Configuration`,
...) and one per error condition the specification names (`LinkStolen`,
`SessionWindowViolation`, `ResourceLimitExceeded`, ...). A condition wins where
the failure carries one, because the condition is the part a program can
branch on.

```python
try:
    await session.attach("orders", "sender", "/queues/nope")
except weida_amqp.NotFound as missing:
    assert missing.errno == "NotFound"
    assert missing.condition == "amqp:not-found"
```

`weida_amqp.CONDITIONS` maps each class name to the `amqp:...` symbol it
stands for, because a Python name cannot contain a colon and a broker's
documentation is written in symbols.
"""

from weida_amqp import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_amqp._amqp_value import Described, Symbol, decode, encode
from weida_amqp._errors import (
    CONDITIONS,
    AmqpError,
    BadProtocolHeader,
    Closed,
    Configuration,
    ConnectionForced,
    ConnectionFramingError,
    ConnectionGone,
    ConnectionRedirect,
    Decode,
    DecodeError,
    Encode,
    FrameSizeTooSmall,
    HandleClosed,
    HandshakeTimeout,
    IdleTimeout,
    IllegalState,
    InternalError,
    Interrupted,
    InvalidArgument,
    InvalidField,
    Io,
    LinkDetachForced,
    LinkMessageSizeExceeded,
    LinkRedirect,
    LinkStolen,
    LinkTransferLimitExceeded,
    Local,
    NoSharedSaslMechanism,
    NotAllowed,
    NotFound,
    NotImplemented,
    Panic,
    PreconditionFailed,
    ResourceDeleted,
    ResourceLimitExceeded,
    ResourceLocked,
    Runtime,
    Sasl,
    SecurityLayerRequired,
    SessionErrantLink,
    SessionHandleInUse,
    SessionUnattachedHandle,
    SessionWindowViolation,
    Timeout,
    Tls,
    TransactionRollback,
    TransactionTimeout,
    TransactionUnknownId,
    UnauthorizedAccess,
    VersionMismatch,
    WriteTimeout,
)
from weida_amqp._native import LIBRARY_PATH, ffi, lib
from weida_amqp._values import (
    Credit,
    Delivery,
    Message,
    Negotiated,
    Outcome,
    Source,
    Target,
    TlsClient,
    Windows,
)
from weida_amqp._version import __version__
from weida_amqp.asyncio import Connection, Link, Session, connect

PORT = lib.WEIDA_AMQP_PORT
SECURE_PORT = lib.WEIDA_AMQP_SECURE_PORT
DEFAULT_MAX_FRAME_SIZE = lib.WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE
DEFAULT_IDLE_TIME_OUT = lib.WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS / 1000.0
DEFAULT_CHANNEL_MAX = lib.WEIDA_AMQP_DEFAULT_CHANNEL_MAX
DEFAULT_HANDSHAKE_TIMEOUT = lib.WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS / 1000.0
DEFAULT_WINDOW = lib.WEIDA_AMQP_DEFAULT_WINDOW
DEFAULT_HANDLE_MAX = lib.WEIDA_AMQP_DEFAULT_HANDLE_MAX


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_amqp_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_amqp`, or `libweida_full` when `weida-native-full` is installed
    at this version (and then the same file `weida` loaded)."""
    return LIBRARY_PATH


__all__ = [
    "AmqpError",
    "BadProtocolHeader",
    "CONDITIONS",
    "Closed",
    "Configuration",
    "Connection",
    "ConnectionForced",
    "ConnectionFramingError",
    "ConnectionGone",
    "ConnectionRedirect",
    "Credit",
    "DEFAULT_CHANNEL_MAX",
    "DEFAULT_HANDLE_MAX",
    "DEFAULT_HANDSHAKE_TIMEOUT",
    "DEFAULT_IDLE_TIME_OUT",
    "DEFAULT_MAX_FRAME_SIZE",
    "DEFAULT_WINDOW",
    "Decode",
    "DecodeError",
    "Delivery",
    "Described",
    "Encode",
    "FrameSizeTooSmall",
    "HandleClosed",
    "HandshakeTimeout",
    "IdleTimeout",
    "IllegalState",
    "InternalError",
    "Interrupted",
    "InvalidArgument",
    "InvalidField",
    "Io",
    "Link",
    "LinkDetachForced",
    "LinkMessageSizeExceeded",
    "LinkRedirect",
    "LinkStolen",
    "LinkTransferLimitExceeded",
    "Local",
    "Message",
    "Negotiated",
    "NoSharedSaslMechanism",
    "NotAllowed",
    "NotFound",
    "NotImplemented",
    "Outcome",
    "PORT",
    "Panic",
    "PreconditionFailed",
    "ResourceDeleted",
    "ResourceLimitExceeded",
    "ResourceLocked",
    "Runtime",
    "SECURE_PORT",
    "Sasl",
    "SecurityLayerRequired",
    "Session",
    "SessionErrantLink",
    "SessionHandleInUse",
    "SessionUnattachedHandle",
    "SessionWindowViolation",
    "Source",
    "Symbol",
    "Target",
    "Timeout",
    "Tls",
    "TlsClient",
    "TransactionRollback",
    "TransactionTimeout",
    "TransactionUnknownId",
    "UnauthorizedAccess",
    "VersionMismatch",
    "Windows",
    "WriteTimeout",
    "__version__",
    "connect",
    "decode",
    "encode",
    "library_path",
    "version",
]
