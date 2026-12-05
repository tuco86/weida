"""The asyncio surface: every call that waits is a coroutine, driven on the
reactor the client or server's context owns; nothing blocks the event loop
and nothing holds the GIL while waiting.

```python
import asyncio
import weida_http

async def main():
    client = weida_http.Client()
    response = await client.request("GET", "http://127.0.0.1:8080/hello")
    print(response.status, response.headers.get("content-type"))
    body = await response.read(1 << 20)   # a cap is required: None is "no cap"
    print(body)

asyncio.run(main())
```

A cancelled task cancels the operation underneath. A request that is
cancelled is abandoned (its connection may be closed); a body that is being
read or written when its task is cancelled is unusable afterwards, except for
a receive of the next chunk or exchange, which loses nothing. `weida_http.Client`,
`Server`, `Response`, `Exchange`, `Body`, `OpenRequest` and `BodyWriter` are the
classes of this module, so `weida_http.asyncio` is also where to import them
by their full name.
"""

from typing import AsyncIterator, Optional

from weida_http import _ops
from weida_http._connection import (
    BodyBase,
    BodyWriterBase,
    ClientBase,
    ExchangeBase,
    OpenRequestBase,
    ResponseBase,
    ServerBase,
)
from weida_http._errors import ConnectionClosed, TooLarge
from weida_http._values import Address, ServerTls

__all__ = ["Body", "BodyWriter", "Client", "Exchange", "OpenRequest", "Response", "Server"]


class _AsyncHandle:
    """`async with` for an object that owns a handle: leaving drops it."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc) -> None:
        self.drop()  # type: ignore[attr-defined]


class Body(_AsyncHandle, BodyBase):
    """A body that arrives, as an async iterator of `bytes` chunks:
    `async for chunk in response.body`. The iteration ends when the body
    does, and a failure of the transport or the peer raises the class of the
    failure. Cancelling a receive loses nothing: the next one gets the chunk.
    """

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        chunk = await self._next_async()
        if chunk is None:
            raise StopAsyncIteration
        return chunk

    async def read(self, max: Optional[int]) -> bytes:
        """The rest of the body, collected under the cap `max` bytes; `None`
        is no cap. A body that is, or turns out to be, longer raises
        `TooLarge` (with `.max`), from a declared length before anything is
        read."""
        op, prefix, cap = self._prepare_read(max)
        try:
            results = await op.result_async()
        except TooLarge as failed:
            raise self._capped(failed, cap) from None
        return self._finished_read(results, prefix)

    def __repr__(self) -> str:
        return "Body()"


class _Receives:
    """`read` and iteration over the body of a response or an exchange."""

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self.body.__aiter__()  # type: ignore[attr-defined]

    async def read(self, max: Optional[int]) -> bytes:
        """The whole body, collected under the cap `max` bytes (`None`: no
        cap); see `Body.read`."""
        return await self.body.read(max)  # type: ignore[attr-defined]


class Response(_AsyncHandle, _Receives, ResponseBase):
    """What a request yields: `status`, `version`, `headers`, and the body,
    which is `async for chunk in response` or `await response.read(max)`.
    `response.body` is the `Body` itself, and `content_length` and `trailers`
    are its."""

    _body_class = Body


class OpenRequest(_AsyncHandle, OpenRequestBase):
    """A request whose body the caller writes, in parts, then finishes."""

    async def write(self, data) -> None:
        """Sends `data` as the next part of the body, resolving once it
        reached the connection (which waits while the connection has no room:
        the backpressure)."""
        await self._write_op(data).result_async()

    async def finish(self, trailers=None) -> "Response":
        """Ends the body, with trailer fields where given, and resolves with
        the response. The request is spent."""
        (ptr,) = await self._finish_op(trailers).result_async()
        return Response(ptr, self)


class Client(_AsyncHandle, ClientBase):
    """An HTTP client. `Client()` makes a context of its own; `Client(options,
    context=context)` takes the options and shares a reactor."""

    async def request(self, method, url, headers=None, body=None) -> "Response":
        """Sends a request with a complete body (`None`: none) and resolves
        with the response, once its head arrived. `method` is a token
        (`"GET"`, `weida_http.Method.POST`, any other), `url` an absolute
        `http` or `https` URL (a `str` or a `Url`), `headers` `Fields`, a
        mapping or a list of pairs, `body` bytes-like.

        A 3xx or a 4xx is a response, not an error. A method that is not a
        token is `EncodeError`, a URL the client cannot request `InvalidUrl`,
        `https` with no TLS terms in the options `Configuration`, and a
        connection that cannot be made `Io` or `Timeout`."""
        (ptr,) = await self._request_op(method, url, headers, body).result_async()
        return Response(ptr, self)

    async def open(self, method, url, headers=None) -> "OpenRequest":
        """Starts a request whose body the caller writes: resolves with an
        `OpenRequest`."""
        (ptr,) = await self._open_op(method, url, headers).result_async()
        return OpenRequest(ptr, self)


class BodyWriter(_AsyncHandle, BodyWriterBase):
    """The body of a response being sent, in parts, then finished."""

    async def write(self, data) -> None:
        """Sends `data` as the next part of the body, resolving once it
        reached the connection (waiting while there is no room or, on HTTP/2
        and HTTP/3, no flow-control credit)."""
        await self._write_op(data).result_async()

    async def finish(self, trailers=None) -> None:
        """Ends the body, with trailer fields where given. The writer is
        spent."""
        await self._finish_op(trailers).result_async()


class Exchange(_AsyncHandle, _Receives, ExchangeBase):
    """One request a server accepted, and the means to answer it once."""

    _body_class = Body

    async def respond(self, status, headers=None, body=None) -> None:
        """Answers with a whole response: `content-length` is set from `body`
        (bytes-like; `None` is empty), and this resolves once the response
        reached the connection. A status the library refuses
        (`ProtocolError`) fails the call and spends the exchange, as does a
        body on a 204 or 304."""
        await self._respond_bytes_op(status, headers, body).result_async()

    async def respond_stream(self, status, headers=None) -> "BodyWriter":
        """Sends the response head and resolves with a `BodyWriter` for the
        body. With a `content-length` field the body must be exactly that
        long; without one it is chunked, and may end with trailers."""
        (ptr,) = await self._respond_op(status, headers).result_async()
        return BodyWriter(ptr, self)


class Server(_AsyncHandle, ServerBase):
    """An HTTP server. `Server()` makes a context of its own; bind it, then
    `async for exchange in server:` takes what arrives, ending when `close`
    has been called."""

    _exchange_class = Exchange

    async def bind_tcp(self, address) -> Address:
        """Serves plain HTTP/1.1 on `address` (`"ip:port"` or `(host,
        port)`, port 0 picks one) and resolves with the `Address` bound."""
        return self._bound(await self._bind_op(_ops.BIND_TCP, address, None).result_async())

    async def bind_tls(self, address, tls: ServerTls) -> Address:
        """Serves HTTPS on `address`: HTTP/1.1 and HTTP/2 by ALPN."""
        return self._bound(await self._bind_op(_ops.BIND_TLS, address, tls).result_async())

    async def bind_quic(self, address, tls: ServerTls) -> Address:
        """Serves HTTP/3 on UDP `address` (TLS 1.3 only)."""
        return self._bound(await self._bind_op(_ops.BIND_QUIC, address, tls).result_async())

    async def accept(self) -> "Exchange":
        """The next exchange. Raises `ConnectionClosed` once `close` began.
        Cancelling it loses nothing: the next one gets the exchange."""
        return await self._next_async()

    async def close(self) -> None:
        """Stops accepting, lets the exchanges in flight finish within the
        options' `close_timeout`, then drops the rest."""
        await self._close_op().result_async()

    def __aiter__(self) -> AsyncIterator["Exchange"]:
        return self

    async def __anext__(self) -> "Exchange":
        try:
            return await self._next_async()
        except ConnectionClosed:
            raise StopAsyncIteration from None
