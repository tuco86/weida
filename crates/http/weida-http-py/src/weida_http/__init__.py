"""HTTP/1.1, HTTP/2 and HTTP/3 for Python over the C ABI of `weida-http`: a
client and a server, pull-style, synchronous and asyncio.

```python
import asyncio
import weida_http

async def main():
    server = weida_http.Server()
    address = await server.bind_tcp("127.0.0.1:0")

    async def serve():
        async for exchange in server:
            await exchange.respond(200, {"content-type": "text/plain"}, b"hello")

    task = asyncio.ensure_future(serve())

    client = weida_http.Client()
    response = await client.request("GET", f"http://127.0.0.1:{address.port}/")
    print(response.status, await response.read(1 << 20))

    await server.close()
    await task

asyncio.run(main())
```

The classes at the top level are the asyncio surface; `weida_http.sync` is the
same library for a program with no event loop. The value classes (`Fields`,
`Method`, `Status`, `Version`, `Url`, the options, the TLS terms) and the
exceptions (`HttpError` and its family) are the same objects in both. A
`Client` or a `Server` takes a `Context` (the reactor) or makes its own.
Responses and exchanges stream their bodies: `async for chunk in response`,
`await response.read(max)` under a cap you choose.
"""

from weida_http import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_http._connection import Context
from weida_http._errors import (
    Closed,
    Configuration,
    ConnectionClosed,
    DecodeError,
    EncodeError,
    GoingAway,
    HttpError,
    InvalidArgument,
    InvalidUrl,
    Interrupted,
    Io,
    Panic,
    ProtocolError,
    Reset,
    Runtime,
    Timeout,
    Tls,
    TooLarge,
    Unsupported,
)
from weida_http._native import LIBRARY_PATH, ffi, lib
from weida_http._values import (
    Address,
    ClientAuth,
    ClientOptions,
    ClientTls,
    Fields,
    Limits,
    Method,
    Protocol,
    ServerOptions,
    ServerTls,
    Status,
    Url,
    Version,
)
from weida_http._version import __version__
from weida_http.asyncio import Body, BodyWriter, Client, Exchange, OpenRequest, Response, Server

# What this side accepts from its peer, by default (`Limits`).
DEFAULT_MAX_HEAD_BYTES = lib.WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES
DEFAULT_MAX_FIELDS = lib.WEIDA_HTTP_DEFAULT_MAX_FIELDS
DEFAULT_MAX_CHUNK_LINE = lib.WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE
DEFAULT_MAX_FRAME_SIZE = lib.WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_http_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_http`, or `libweida_full` when `weida-native-full` is installed
    at this version (and then the file `weida` opened too)."""
    return LIBRARY_PATH


__all__ = [
    "Address",
    "Body",
    "BodyWriter",
    "Client",
    "ClientAuth",
    "ClientOptions",
    "ClientTls",
    "Closed",
    "Configuration",
    "ConnectionClosed",
    "Context",
    "DEFAULT_MAX_CHUNK_LINE",
    "DEFAULT_MAX_FIELDS",
    "DEFAULT_MAX_FRAME_SIZE",
    "DEFAULT_MAX_HEAD_BYTES",
    "DecodeError",
    "EncodeError",
    "Exchange",
    "Fields",
    "GoingAway",
    "HttpError",
    "InvalidArgument",
    "InvalidUrl",
    "Interrupted",
    "Io",
    "Limits",
    "Method",
    "OpenRequest",
    "Panic",
    "Protocol",
    "ProtocolError",
    "Reset",
    "Response",
    "Runtime",
    "Server",
    "ServerOptions",
    "ServerTls",
    "Status",
    "Timeout",
    "Tls",
    "TooLarge",
    "Unsupported",
    "Url",
    "Version",
    "__version__",
    "asyncio",
    "library_path",
    "sync",
    "version",
]
