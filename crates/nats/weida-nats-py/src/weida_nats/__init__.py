"""Core NATS for Python over the C ABI of `weida-nats`.

`import weida_nats` gets a connection, subscriptions with queue groups,
request-reply with a mandatory window, and the library's failure vocabulary as
exception classes. Underneath is `libweida_nats`, the C ABI of the
`weida-nats` client (a NATS client with no `weida` and no `weida-protocol` in
it), loaded through cffi: the wheel carries the library, so installing needs
no Rust toolchain and no compiler.

```python
import asyncio
import weida_nats

async def main():
    nats = await weida_nats.connect("127.0.0.1", 4222)

    orders = await nats.subscribe("orders.>")
    await nats.publish("orders.created", b"{}")
    message = await orders.next()
    assert message.subject_str == "orders.created"

    # The window is mandatory: a request API that can hang is a bug.
    reply = await nats.request("service.echo", b"ping", 2.0)
    assert reply.payload == b"ping"

    await nats.close()

asyncio.run(main())
```

# Two surfaces, one client

The classes at this level (`Connection`, `Subscription`, `Refusals`) and
`connect` are the asyncio surface, also reachable as `weida_nats.asyncio`.
`weida_nats.sync` is the same client for a process with no loop at all. The
value classes (`Message`, `RemoteInfo`, `State`, `Refusal`, `TlsConfig`) and the
exception family are the same objects in both, and neither surface implements
any protocol behaviour: subject validation, `INFO.max_payload`, the inbox, the
mandatory request window, the 503-versus-timeout distinction, queue groups and
every bound are the library's, called and never re-derived.

# Errors

Every failure is a class of this module, named for the library's own error
variant and derived from `weida_nats.NatsError`, carrying `errno` and `cause`:

```python
try:
    await nats.request("nobody.listening", b"?", 1.0)
except weida_nats.NoResponders:
    ...   # 503: nobody was subscribed, now
except weida_nats.RequestTimeout:
    ...   # the window closed: somebody may well have been
```

Those two are distinct classes because the library keeps them distinct on
purpose, and a caller that retries needs to tell them apart.

# TLS

`connect(..., tls=weida_nats.TlsConfig(ca))` completes TLS before any ordinary
traffic; which authorities are trusted is the caller's decision, so there is
no default store. A server whose `INFO` demands TLS and a connect that gave
none is `weida_nats.TlsRequired`.
"""

from weida_nats import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_nats._errors import (
    AuthenticationRequired,
    Closed,
    Configuration,
    ConnectionGone,
    ControlLineTooLong,
    Decode,
    Encode,
    HandshakeTimeout,
    HeadersUnsupported,
    Interrupted,
    InvalidArgument,
    InvalidSubject,
    Io,
    NatsError,
    NoResponders,
    NonceMissing,
    Panic,
    PayloadTooLarge,
    Protocol,
    RequestTimeout,
    Runtime,
    Server,
    Signature,
    StaleConnection,
    Tls,
    TlsRequired,
    TlsUnsupported,
    TooManyPendingRequests,
    TooManySubscriptions,
    WriteTimeout,
)
from weida_nats._native import LIBRARY_PATH, ffi, lib
from weida_nats._values import (
    Message,
    RemoteInfo,
    Refusal,
    RefusalKind,
    State,
    TlsConfig,
    check_publish_subject,
    check_queue_group,
    check_subscribe_subject,
    matches,
)
from weida_nats._version import __version__
from weida_nats.asyncio import Connection, Refusals, Subscription, connect

# The status of the fast no-responder answer, which `Message.status` carries.
NO_RESPONDERS = lib.WEIDA_NATS_NO_RESPONDERS_STATUS
# The default port of a NATS server.
DEFAULT_PORT = lib.WEIDA_NATS_PORT
# What an inbox subject starts with unless the `inbox_prefix` option says
# otherwise. A Python literal: cbindgen cannot emit a string constant.
INBOX_PREFIX = "_INBOX."


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_nats_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_nats`, or `libweida_full` when `weida-native-full` is installed
    at this version (and then the same file `weida` loaded)."""
    return LIBRARY_PATH


__all__ = [
    "AuthenticationRequired",
    "Closed",
    "Configuration",
    "Connection",
    "ConnectionGone",
    "ControlLineTooLong",
    "DEFAULT_PORT",
    "Decode",
    "Encode",
    "HandshakeTimeout",
    "HeadersUnsupported",
    "INBOX_PREFIX",
    "Interrupted",
    "InvalidArgument",
    "InvalidSubject",
    "Io",
    "Message",
    "NO_RESPONDERS",
    "NatsError",
    "NoResponders",
    "NonceMissing",
    "Panic",
    "PayloadTooLarge",
    "Protocol",
    "Refusal",
    "RefusalKind",
    "Refusals",
    "RemoteInfo",
    "RequestTimeout",
    "Runtime",
    "Server",
    "Signature",
    "StaleConnection",
    "State",
    "Subscription",
    "Tls",
    "TlsConfig",
    "TlsRequired",
    "TlsUnsupported",
    "TooManyPendingRequests",
    "TooManySubscriptions",
    "WriteTimeout",
    "__version__",
    "check_publish_subject",
    "check_queue_group",
    "check_subscribe_subject",
    "connect",
    "library_path",
    "matches",
    "sync",
    "version",
]
