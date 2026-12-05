"""`weida_http.sync`: HTTP for a Python program with no event loop.

```python
import weida_http
from weida_http import sync

client = sync.Client()
response = client.request("GET", "http://127.0.0.1:8080/hello", timeout=5.0)
print(response.status, response.headers.get("content-type"))
print(response.read(1 << 20))
```

It implements nothing: every operation is the one `weida_http.asyncio`
starts, waited for by blocking the calling thread instead of awaiting, so
framing, flow control, pooling, TLS and every refusal are decided once, in
the library, and the two surfaces cannot disagree. The classes a caller
*passes* (`Fields`, `ClientOptions`, `ServerTls`, ...) and the values it gets
back (`Status`, `Version`, `Address`) are the same objects in both surfaces;
only the handles differ, because only they can: `Client`, `Server`,
`Response`, `Exchange`, `Body`, `OpenRequest` and `BodyWriter` block where
their asyncio counterparts return a coroutine.

Where the asyncio surface has cancellation, a blocking call has a deadline:
every call that waits for the peer takes a keyword `timeout` (seconds). When
it runs out the call raises `Timeout` and abandons the operation it started,
as cancelling a task does: a request that timed out is gone, and a body or a
writer that timed out in the middle of a read or a write is unusable; only
the receive of the next chunk (`Body.recv`) or exchange (`Server.accept`)
loses nothing. The GIL is released while blocked, so one thread accepting and
the others answering is several threads. Ctrl-C ends a wait.
"""

import time
from typing import Iterator, Optional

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
from weida_http._convert import millis
from weida_http._errors import ConnectionClosed, TooLarge
from weida_http._values import Address, ServerTls

__all__ = ["Body", "BodyWriter", "Client", "Exchange", "OpenRequest", "Response", "Server"]


def _deadline(timeout: Optional[float]) -> Optional[float]:
    """Checks `timeout` and returns the instant it runs out."""
    if timeout is None:
        return None
    millis("timeout", timeout)
    return time.monotonic() + timeout


class Body(BodyBase):
    """A body that arrives, blocking. It is a plain Python iterator of `bytes`
    chunks, so `for chunk in response.body:` works and ends when the body
    does; a failure of the transport or the peer raises the class of the
    failure."""

    def recv(self, *, timeout: Optional[float] = None) -> Optional[bytes]:
        """The next chunk, blocking until one arrives; `None` once the body
        ended. `timeout` (seconds) raises `Timeout` and leaves the body alone:
        nothing was consumed, and the next call waits again."""
        _deadline(timeout)
        return self._next(timeout)

    def read(self, max: Optional[int], *, timeout: Optional[float] = None) -> bytes:
        """The rest of the body, collected under the cap `max` bytes (`None`
        is no cap). A body that is, or turns out to be, longer raises
        `TooLarge` (with `.max`), from a declared length before anything is
        read. A `timeout` that runs out abandons the read: the body is
        unusable afterwards."""
        _deadline(timeout)
        op, prefix, cap = self._prepare_read(max)
        try:
            results = op.result(timeout)
        except TooLarge as failed:
            raise self._capped(failed, cap) from None
        return self._finished_read(results, prefix)

    def __iter__(self) -> Iterator[bytes]:
        return self

    def __next__(self) -> bytes:
        chunk = self.recv()
        if chunk is None:
            raise StopIteration
        return chunk

    def __repr__(self) -> str:
        return "sync.Body()"


class _Receives:
    """`read` and iteration over the body of a response or an exchange."""

    def __iter__(self) -> Iterator[bytes]:
        return iter(self.body)  # type: ignore[attr-defined]

    def read(self, max: Optional[int], *, timeout: Optional[float] = None) -> bytes:
        """The whole body, collected under the cap `max` bytes (`None`: no
        cap); see `Body.read`."""
        return self.body.read(max, timeout=timeout)  # type: ignore[attr-defined]


class Response(_Receives, ResponseBase):
    """What a request yields: `status`, `version`, `headers`, and the body,
    which is `for chunk in response` or `response.read(max)`. `response.body`
    is the `Body` itself, and `content_length` and `trailers` are its."""

    _body_class = Body

    def __repr__(self) -> str:
        return "sync." + super().__repr__()


class OpenRequest(OpenRequestBase):
    """A request whose body the caller writes, in parts, then finishes."""

    def write(self, data, *, timeout: Optional[float] = None) -> None:
        """Sends `data` as the next part of the body, returning once it
        reached the connection (which waits while the connection has no room:
        the backpressure)."""
        _deadline(timeout)
        self._write_op(data).result(timeout)

    def finish(self, trailers=None, *, timeout: Optional[float] = None) -> "Response":
        """Ends the body, with trailer fields where given, and returns the
        response. The request is spent."""
        _deadline(timeout)
        (ptr,) = self._finish_op(trailers).result(timeout)
        return Response(ptr, self)


class Client(ClientBase):
    """An HTTP client. `Client()` makes a context of its own; `Client(options,
    context=context)` takes the options and shares a reactor."""

    def request(self, method, url, headers=None, body=None, *, timeout: Optional[float] = None) -> "Response":
        """Sends a request with a complete body (`None`: none) and returns
        the response, once its head arrived. `method` is a token (`"GET"`,
        `weida_http.Method.POST`, any other), `url` an absolute `http` or
        `https` URL (a `str` or a `Url`), `headers` `Fields`, a mapping or a
        list of pairs, `body` bytes-like. `timeout` (seconds) is the whole
        wait for the head; `Timeout` abandons the request.

        A 3xx or a 4xx is a response, not an error. A method that is not a
        token is `EncodeError`, a URL the client cannot request `InvalidUrl`,
        `https` with no TLS terms in the options `Configuration`, and a
        connection that cannot be made `Io` or `Timeout`."""
        _deadline(timeout)
        (ptr,) = self._request_op(method, url, headers, body).result(timeout)
        return Response(ptr, self)

    def open(self, method, url, headers=None, *, timeout: Optional[float] = None) -> "OpenRequest":
        """Starts a request whose body the caller writes: returns an
        `OpenRequest`."""
        _deadline(timeout)
        (ptr,) = self._open_op(method, url, headers).result(timeout)
        return OpenRequest(ptr, self)

    def __repr__(self) -> str:
        return "sync.Client()"


class BodyWriter(BodyWriterBase):
    """The body of a response being sent, in parts, then finished."""

    def write(self, data, *, timeout: Optional[float] = None) -> None:
        """Sends `data` as the next part of the body, returning once it
        reached the connection (waiting while there is no room or, on HTTP/2
        and HTTP/3, no flow-control credit)."""
        _deadline(timeout)
        self._write_op(data).result(timeout)

    def finish(self, trailers=None, *, timeout: Optional[float] = None) -> None:
        """Ends the body, with trailer fields where given. The writer is
        spent."""
        _deadline(timeout)
        self._finish_op(trailers).result(timeout)

    def __repr__(self) -> str:
        return "sync.BodyWriter()"


class Exchange(_Receives, ExchangeBase):
    """One request a server accepted, and the means to answer it once."""

    _body_class = Body

    def respond(self, status, headers=None, body=None, *, timeout: Optional[float] = None) -> None:
        """Answers with a whole response: `content-length` is set from `body`
        (bytes-like; `None` is empty), and this returns once the response
        reached the connection. A status the library refuses
        (`ProtocolError`) fails the call and spends the exchange, as does a
        body on a 204 or 304."""
        _deadline(timeout)
        self._respond_bytes_op(status, headers, body).result(timeout)

    def respond_stream(self, status, headers=None, *, timeout: Optional[float] = None) -> "BodyWriter":
        """Sends the response head and returns a `BodyWriter` for the body.
        With a `content-length` field the body must be exactly that long;
        without one it is chunked, and may end with trailers."""
        _deadline(timeout)
        (ptr,) = self._respond_op(status, headers).result(timeout)
        return BodyWriter(ptr, self)

    def __repr__(self) -> str:
        return "sync." + super().__repr__()


class Server(ServerBase):
    """An HTTP server. `Server()` makes a context of its own; bind it, then
    `for exchange in server:` takes what arrives, ending when `close` has
    been called."""

    _exchange_class = Exchange

    def bind_tcp(self, address, *, timeout: Optional[float] = None) -> Address:
        """Serves plain HTTP/1.1 on `address` (`"ip:port"` or `(host,
        port)`, port 0 picks one) and returns the `Address` bound."""
        _deadline(timeout)
        return self._bound(self._bind_op(_ops.BIND_TCP, address, None).result(timeout))

    def bind_tls(self, address, tls: ServerTls, *, timeout: Optional[float] = None) -> Address:
        """Serves HTTPS on `address`: HTTP/1.1 and HTTP/2 by ALPN."""
        _deadline(timeout)
        return self._bound(self._bind_op(_ops.BIND_TLS, address, tls).result(timeout))

    def bind_quic(self, address, tls: ServerTls, *, timeout: Optional[float] = None) -> Address:
        """Serves HTTP/3 on UDP `address` (TLS 1.3 only)."""
        _deadline(timeout)
        return self._bound(self._bind_op(_ops.BIND_QUIC, address, tls).result(timeout))

    def accept(self, *, timeout: Optional[float] = None) -> "Exchange":
        """The next exchange, blocking until one arrives. Raises
        `ConnectionClosed` once `close` began. `timeout` (seconds) raises
        `Timeout` and leaves the server alone: nothing was consumed."""
        _deadline(timeout)
        return self._next(timeout)

    def close(self, *, timeout: Optional[float] = None) -> None:
        """Stops accepting, lets the exchanges in flight finish within the
        options' `close_timeout`, then drops the rest."""
        _deadline(timeout)
        self._close_op().result(timeout)

    def __iter__(self) -> Iterator["Exchange"]:
        return self

    def __next__(self) -> "Exchange":
        try:
            return self.accept()
        except ConnectionClosed:
            raise StopIteration from None

    def __repr__(self) -> str:
        return "sync.Server()"
