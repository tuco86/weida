"""The objects of a client and of a server, for both surfaces.

# Objects and what they own

`Context` owns the reactor; a `Client` or a `Server` takes one (or makes its
own). A request yields a `Response` (a head, and a body taken once), a server
yields `Exchange`s (a request head, a body taken once, and the means to answer
once). A body that arrives is a `Body`, a try handle of chunks; a body that is
sent is a `BodyWriter` (a response) or an `OpenRequest` (a request).

The two surfaces differ only in how they wait. Everything that starts an
operation, decodes its result or reads a getter is here, once; `sync` and
`asyncio` add the methods that wait (`op.result()` against `await
op.result_async()`), so the surfaces cannot disagree about what an operation
does.
"""

import os
from typing import Any, Optional, Tuple

from weida_http import _ops
from weida_http._convert import binary, byte_args, c_string, integer, text
from weida_http._errors import Runtime, TooLarge, build, check
from weida_http._handle import Handle
from weida_http._native import ffi, lib
from weida_http._ops import Op
from weida_http._tries import Tries
from weida_http._values import (
    Address,
    ClientOptions,
    Fields,
    Method,
    ServerOptions,
    ServerTls,
    Status,
    Url,
    address_of,
    coerce_fields,
    native_fields,
    read_fields,
    scheme_of,
    version_of,
)
from weida_http._wait import held

_U64 = 2**64 - 1


class Context:
    """A context owning a reactor of `worker_threads` threads (one per core by
    default). The reactor is the library's and the caller never sees it: no
    asyncio loop drives it, and none is needed. It shuts down in the
    background once the context and every client, server and op made from it
    are gone, so dropping the context first is fine.

    A `Client` or `Server` made without one owns a context of its own; pass
    one to several to share a reactor."""

    def __init__(self, *, worker_threads: Optional[int] = None) -> None:
        if worker_threads is None:
            threads = os.cpu_count() or 1
        else:
            threads = integer("worker_threads", worker_threads, 2**64 - 1, 1)
        out = ffi.new("weida_http_context **")
        check(lib.weida_http_context_owned(threads, out))
        self._core = Handle(out[0], lib.weida_http_context_drop)

    @classmethod
    def owned(cls, worker_threads: Optional[int] = None) -> "Context":
        """The same as the constructor, named."""
        return cls(worker_threads=worker_threads)

    @classmethod
    def current(cls) -> "Context":
        """Always raises `Runtime`: `libweida_http` owns its reactor and has
        no constructor that joins an ambient one, and a plain Python process
        has none to join. Kept so a caller that tried it learns why."""
        raise Runtime("there is no ambient reactor: a Context owns its own")

    @classmethod
    def sharing(cls, other: "Context") -> "Context":
        """A second context on `other`'s reactor."""
        context = object.__new__(cls)
        context._core = other._core
        return context

    def __repr__(self) -> str:
        return "Context()"


def _context(context: Optional[Context]) -> Context:
    if context is None:
        return Context()
    if not isinstance(context, Context):
        raise TypeError("context is a weida_http.Context")
    return context


# --- bodies that arrive ---------------------------------------------------------


def _chunk(ptr) -> bytes:
    """Copies a chunk out and drops it."""
    try:
        length = ffi.new("size_t *")
        data = lib.weida_http_chunk_data(ptr, length)
        return ffi.buffer(data, length[0])[:] if length[0] else b""
    finally:
        lib.weida_http_chunk_drop(ptr)


class BodyBase(Tries):
    """A body that arrives (`BodyReader`): a try handle of chunks and an op
    that collects the whole body under a cap. Taken once from a response or
    an exchange. A chunk is a `bytes` copy of what arrived.

    A read that fails or is cancelled leaves the body unusable: abandon it.
    """

    _fd_of = lib.weida_http_body_reader_fd
    _take_fn = lib.weida_http_body_reader_chunk
    _out_type = "weida_http_chunk *"

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_http_body_reader_drop, parent)

    def _decode(self, ptr) -> bytes:
        return _chunk(ptr)

    @property
    def content_length(self) -> Optional[int]:
        """The length the sender declared, or `None` where it declared none."""
        out = ffi.new("uint64_t *")
        return out[0] if check(held(lib.weida_http_body_reader_content_length, self, out)) else None

    @property
    def trailers(self) -> Optional[Fields]:
        """The trailer fields, once the body ended; `None` before that. A body
        that ended with none (a chunked one with an empty trailer section)
        has an empty `Fields`."""
        out = ffi.new("weida_http_field_list **")
        if check(held(lib.weida_http_body_reader_trailers, self, out)):
            return read_fields(out[0])
        return None

    def _prepare_read(self, max: Optional[int]) -> Tuple[Op, bytes, int]:
        """The collect op for `max` bytes (`None`: no cap), the chunks a
        cancelled receive handed back (which the op does not know of), and
        the cap."""
        cap = _U64 if max is None else integer("max", max, _U64)
        prefix = b"".join(self._kept)
        if len(prefix) > cap:
            raise build(lib.WEIDA_HTTP_ETOO_LARGE, f"the body is longer than {cap} bytes", maximum=cap)
        return held(Op.start, _ops.COLLECT, self, cap - len(prefix)), prefix, cap

    def _finished_read(self, results: tuple, prefix: bytes) -> bytes:
        self._kept.clear()
        data = _chunk(results[0])
        return prefix + data if prefix else data

    @staticmethod
    def _capped(error: TooLarge, cap: int) -> TooLarge:
        error.max = cap
        return error


class _HasBody:
    """What a response and an exchange share: a body taken once, on first
    use."""

    _body: Optional[BodyBase]
    _body_class: type

    def _take_body(self, take) -> BodyBase:
        if self._body is None:
            out = ffi.new("weida_http_body_reader **")
            check(held(take, self, out))  # type: ignore[attr-defined]
            self._body = self._body_class(out[0], self)
        return self._body

    @property
    def content_length(self) -> Optional[int]:
        """The length the sender declared, or `None` where it declared none."""
        return self.body.content_length  # type: ignore[attr-defined]

    @property
    def trailers(self) -> Optional[Fields]:
        """The trailer fields, once the body ended with some."""
        return self.body.trailers  # type: ignore[attr-defined]


# --- the client -------------------------------------------------------------------


class ResponseBase(_HasBody, Handle):
    """What a request yields: the status, the version the exchange used and
    the fields, copied out when it arrives, and the body, which is taken once
    and streams. Releasing a response whose body was not taken drops the
    body, which tells the connection the caller is not reading it."""

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_http_response_drop, parent)
        self._body = None
        self.status = Status(lib.weida_http_response_status(ptr))
        self.version = version_of(lib.weida_http_response_version(ptr))
        out = ffi.new("weida_http_field_list **")
        check(lib.weida_http_response_fields(ptr, out))
        self.headers = read_fields(out[0])

    @property
    def body(self) -> BodyBase:
        """The body, a stream of chunks; taken on first use."""
        return self._take_body(lib.weida_http_response_take_body)

    def __repr__(self) -> str:
        return f"Response(status={int(self.status)}, version={self.version.value!r})"


class OpenRequestBase(Handle):
    """A request whose body is still being written (`OpenRequest`). Writes
    run in order. Releasing it unfinished abandons the request; a write or a
    finish that fails or is cancelled leaves the request unusable."""

    _response_class: type

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_http_open_request_drop, parent)

    def _write_op(self, data: Any) -> Op:
        pointer, length = byte_args(binary("data", data))
        return held(Op.start, _ops.OPEN_WRITE, self, pointer, length)

    def _finish_op(self, trailers: Any) -> Op:
        fields = coerce_fields("trailers", trailers)
        if fields is None:
            return held(Op.start, _ops.OPEN_FINISH, self)
        with native_fields(fields) as ptr:
            return held(Op.start, _ops.OPEN_FINISH_TRAILERS, self, ptr)

    def __repr__(self) -> str:
        return "OpenRequest()"


def _url_text(url: Any) -> bytes:
    """A URL argument as the C string the ABI takes: a `str`, or a `Url`."""
    if isinstance(url, Url):
        return str(url).encode()
    if not isinstance(url, str):
        raise TypeError("url is a str or a weida_http.Url")
    return c_string("url", url)


class ClientBase(Handle):
    """An HTTP client: requests to any origin over pooled connections. It
    follows no redirects and stores no cookies: a 3xx is returned to the
    caller. Every call on it is thread-safe."""

    _response_class: type
    _open_class: type

    def __init__(self, options: Optional[ClientOptions] = None, *, context: Optional[Context] = None) -> None:
        if options is not None and not isinstance(options, ClientOptions):
            raise TypeError("options is a weida_http.ClientOptions")
        context = _context(context)
        out = ffi.new("weida_http_client **")
        if options is None:
            check(held(lib.weida_http_client_new, context._core, ffi.NULL, out))
        else:
            with options._native() as native:
                check(held(lib.weida_http_client_new, context._core, native, out))
        super().__init__(out[0], lib.weida_http_client_drop, context)

    def _request_op(self, method: Any, url: Any, headers: Any, body: Any) -> Op:
        fields = coerce_fields("headers", headers)
        data = None if body is None else binary("body", body)
        pointer, length = byte_args(data)
        with native_fields(fields) as native:
            return held(
                Op.start, _ops.REQUEST, self, c_string("method", method), _url_text(url), native, pointer, length
            )

    def _open_op(self, method: Any, url: Any, headers: Any) -> Op:
        fields = coerce_fields("headers", headers)
        with native_fields(fields) as native:
            return held(Op.start, _ops.OPEN, self, c_string("method", method), _url_text(url), native)

    def __repr__(self) -> str:
        return "Client()"


# --- the server ------------------------------------------------------------------------


class BodyWriterBase(Handle):
    """A body that is sent (`BodyWriter`): a response's body, made by
    `Exchange.respond_stream`. Its operations run in order. Writing more than
    a declared `content-length`, finishing short of it, or dropping the
    writer unfinished aborts the message: on HTTP/1.1 the connection is
    closed, on HTTP/2 and HTTP/3 the stream is reset, so the peer sees an
    incomplete message rather than a complete wrong one."""

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_http_body_writer_drop, parent)

    def _write_op(self, data: Any) -> Op:
        pointer, length = byte_args(binary("data", data))
        return held(Op.start, _ops.WRITE, self, pointer, length)

    def _finish_op(self, trailers: Any) -> Op:
        fields = coerce_fields("trailers", trailers)
        if fields is None:
            return held(Op.start, _ops.FINISH, self)
        with native_fields(fields) as ptr:
            return held(Op.start, _ops.FINISH_TRAILERS, self, ptr)

    def __repr__(self) -> str:
        return "BodyWriter()"


class ExchangeBase(_HasBody, Handle):
    """One request taken from a server, its head copied out when it arrives:
    `method`, `scheme` (`"http"` or `"https"`), `authority`, `path` (the path
    and query, starting with `/`), `version`, `peer` (the client's address as
    `ip:port` text) and `headers` (no pseudo-fields, no `host`). Its body is
    taken once and streams; it is answered once.

    Releasing an exchange that was not answered answers `500 Internal Server
    Error` and, on HTTP/1.1, closes the connection.
    """

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_http_exchange_drop, parent)
        self._body = None
        self.method = Method(text(lib.weida_http_exchange_method, ptr))
        self.scheme = scheme_of(lib.weida_http_exchange_scheme(ptr))
        self.authority = text(lib.weida_http_exchange_authority, ptr)
        self.path = text(lib.weida_http_exchange_path, ptr)
        self.version = version_of(lib.weida_http_exchange_version(ptr))
        self.peer = text(lib.weida_http_exchange_peer, ptr)
        out = ffi.new("weida_http_field_list **")
        check(lib.weida_http_exchange_fields(ptr, out))
        self.headers = read_fields(out[0])

    @property
    def body(self) -> BodyBase:
        """The request body, a stream of chunks; taken on first use."""
        return self._take_body(lib.weida_http_exchange_take_body)

    def _responder(self):
        """The responder, taken once (`Closed` the second time), released
        when the caller lets go of it."""
        out = ffi.new("weida_http_responder **")
        check(held(lib.weida_http_exchange_take_responder, self, out))
        return ffi.gc(out[0], lib.weida_http_responder_drop)

    def _respond_bytes_op(self, status: Any, headers: Any, body: Any) -> Op:
        fields = coerce_fields("headers", headers)
        data = None if body is None else binary("body", body)
        pointer, length = byte_args(data)
        code = integer("status", status, 0xFFFF)
        responder = self._responder()
        with native_fields(fields) as native:
            op = Op.start(_ops.RESPOND_BYTES, responder, code, native, pointer, length)
        op.hold(responder)
        return op

    def _respond_op(self, status: Any, headers: Any) -> Op:
        fields = coerce_fields("headers", headers)
        code = integer("status", status, 0xFFFF)
        responder = self._responder()
        with native_fields(fields) as native:
            op = Op.start(_ops.RESPOND, responder, code, native)
        op.hold(responder)
        return op

    def __repr__(self) -> str:
        return f"Exchange({self.method} {self.path!r}, {self.version.value})"


class ServerBase(Tries):
    """An HTTP server: bound to listeners, it hands out one exchange per
    request. `accept` is a try handle: a take that gives up stays in flight,
    so no exchange is lost. Every call on it is thread-safe.

    Releasing the handle drops this reference: listeners and connections end
    with the last one, so `close` first to let exchanges in flight finish."""

    _fd_of = lib.weida_http_server_fd
    _take_fn = lib.weida_http_server_accept
    _out_type = "weida_http_exchange *"
    _exchange_class: type

    def __init__(self, options: Optional[ServerOptions] = None, *, context: Optional[Context] = None) -> None:
        if options is not None and not isinstance(options, ServerOptions):
            raise TypeError("options is a weida_http.ServerOptions")
        context = _context(context)
        out = ffi.new("weida_http_server **")
        if options is None:
            check(held(lib.weida_http_server_new, context._core, ffi.NULL, out))
        else:
            with options._native() as native:
                check(held(lib.weida_http_server_new, context._core, native, out))
        super().__init__(out[0], lib.weida_http_server_drop, context)

    def _decode(self, ptr) -> Any:
        return self._exchange_class(ptr, self)

    def _bind_op(self, spec, address: Any, tls: Optional[ServerTls]) -> Op:
        addr = c_string("address", address if isinstance(address, str) else _join(address))
        if spec is _ops.BIND_TCP:
            return held(Op.start, spec, self, addr)
        if not isinstance(tls, ServerTls):
            raise TypeError("tls is a weida_http.ServerTls")
        with tls._native() as native:
            return held(Op.start, spec, self, addr, native)

    @staticmethod
    def _bound(results: tuple) -> Address:
        port, ptr = results
        try:
            return address_of(port, text(lib.weida_http_text_data, ptr) if ptr != ffi.NULL else None)
        finally:
            if ptr != ffi.NULL:
                lib.weida_http_text_drop(ptr)

    def _close_op(self) -> Op:
        return held(Op.start, _ops.CLOSE, self)

    def __repr__(self) -> str:
        return "Server()"


def _join(address: Any) -> str:
    """`(host, port)` as the `ip:port` text a bind call takes."""
    try:
        host, port = address
    except (TypeError, ValueError):
        raise TypeError("address is 'ip:port' text or a (host, port) pair") from None
    if not isinstance(host, str) or isinstance(port, bool) or not isinstance(port, int):
        raise TypeError("address is 'ip:port' text or a (host, port) pair")
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


__all__ = ["Context"]
