"""What crosses the boundary: fields, methods, statuses, URLs, and everything
a client or a server is configured with.

The classes a caller builds (`Fields`, `Method`, `Status`, `Url`, `Limits`,
`ClientTls`, `ServerTls`, `ClientOptions`, `ServerOptions`) check their
arguments where they are written and become a C builder only for the call
that needs it; the values a caller reads (a response's status, version and
fields, an exchange's head) are copied out of the library's handle when they
arrive, so holding one pins nothing of the connection.

Refusals happen at the line that wrote the value: a `TypeError` for a value
of the wrong kind, and for a value the protocol or the library refuses the
class the library would answer with (`EncodeError`, `InvalidUrl`,
`Configuration`, `Tls`), which for the first three is also a `ValueError`.
"""

import contextlib
import enum
import os
from typing import Any, Iterable, Iterator, List, Mapping, NamedTuple, Optional, Sequence, Tuple, Union

from weida_http._convert import binary, byte_args, c_string, integer, millis, seconds
from weida_http._errors import EncodeError, ProtocolError, check
from weida_http._native import ffi, lib

_U32 = 0xFFFFFFFF
_U64 = 0xFFFFFFFFFFFFFFFF


class _Value:
    """An immutable value: set once by `_fill`, never again."""

    __slots__ = ()

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def _fill(self, **fields: Any) -> None:
        for name, value in fields.items():
            object.__setattr__(self, name, value)


class _Builder(_Value):
    """A value that becomes a C builder handle for the call that needs it:
    `_build` makes it, `_drop` releases it, and `_native()` is the pair as a
    context manager."""

    __slots__ = ()

    def _build(self):
        raise NotImplementedError

    @staticmethod
    def _drop(ptr) -> None:
        raise NotImplementedError

    @contextlib.contextmanager
    def _native(self) -> Iterator[Any]:
        ptr = self._build()
        try:
            yield ptr
        finally:
            self._drop(ptr)


def _made(new, out_type: str, *args):
    """A handle from a `_new` function (R6), for a builder to configure."""
    out = ffi.new(out_type + " *")
    check(new(*args, out))
    return out[0]


def _configured(ptr, drop, settings) -> Any:
    """`ptr` after running `settings`, a function of it; dropped when one
    setter fails."""
    try:
        settings(ptr)
    except BaseException:
        drop(ptr)
        raise
    return ptr


# --- versions and protocols -------------------------------------------------


class Version(str, enum.Enum):
    """The HTTP version an exchange used, spelled as `httpx.Response.http_version`
    spells it."""

    HTTP11 = "HTTP/1.1"
    HTTP2 = "HTTP/2"
    HTTP3 = "HTTP/3"


_VERSIONS = {
    lib.WEIDA_HTTP_VERSION_HTTP11: Version.HTTP11,
    lib.WEIDA_HTTP_VERSION_HTTP2: Version.HTTP2,
    lib.WEIDA_HTTP_VERSION_HTTP3: Version.HTTP3,
}


def version_of(code: int) -> Version:
    return _VERSIONS[code]


class Protocol(enum.IntEnum):
    """Which HTTP version a client speaks: `AUTO` negotiates by ALPN (HTTP/2
    over TLS where the server offers it, HTTP/1.1 otherwise)."""

    AUTO = lib.WEIDA_HTTP_PROTOCOL_AUTO
    HTTP1 = lib.WEIDA_HTTP_PROTOCOL_HTTP1
    HTTP2 = lib.WEIDA_HTTP_PROTOCOL_HTTP2
    HTTP3 = lib.WEIDA_HTTP_PROTOCOL_HTTP3


class ClientAuth(enum.IntEnum):
    """What a server asks of a client's certificate."""

    NONE = lib.WEIDA_HTTP_CLIENT_AUTH_NONE
    OPTIONAL = lib.WEIDA_HTTP_CLIENT_AUTH_OPTIONAL
    REQUIRED = lib.WEIDA_HTTP_CLIENT_AUTH_REQUIRED


_SCHEMES = {lib.WEIDA_HTTP_SCHEME_HTTP: "http", lib.WEIDA_HTTP_SCHEME_HTTPS: "https"}


def scheme_of(code: int) -> str:
    """`"http"` or `"https"`, as `urllib.parse` spells a scheme."""
    return _SCHEMES[code]


# --- methods and statuses -----------------------------------------------------

_TCHARS = frozenset("!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")


def _is_token(value: str) -> bool:
    return bool(value) and all(char in _TCHARS for char in value)


class Method(str):
    """A request method: a token (RFC 9110 section 9.1), case-sensitive, a
    `str` wherever a `str` is taken. The nine of RFC 9110 are class
    constants; any other token is a method too. `CONNECT` is a method and a
    client refuses to send it (`Unsupported`)."""

    __slots__ = ()

    GET: "Method"
    HEAD: "Method"
    POST: "Method"
    PUT: "Method"
    DELETE: "Method"
    OPTIONS: "Method"
    PATCH: "Method"
    TRACE: "Method"
    CONNECT: "Method"

    def __new__(cls, token: str) -> "Method":
        if not isinstance(token, str):
            raise TypeError("a method is a str")
        if not _is_token(token):
            raise EncodeError("method is not a token")
        return super().__new__(cls, token)

    def __repr__(self) -> str:
        return f"Method({str(self)!r})"


for _name in ("GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE", "CONNECT"):
    setattr(Method, _name, Method(_name))
del _name


class Status(int):
    """A response status: three digits, 100 to 999, an `int` wherever an
    `int` is taken. Six are class constants; any other code is a status
    too."""

    __slots__ = ()

    OK: "Status"
    NO_CONTENT: "Status"
    BAD_REQUEST: "Status"
    NOT_FOUND: "Status"
    INTERNAL_SERVER_ERROR: "Status"
    NOT_IMPLEMENTED: "Status"

    def __new__(cls, code: int) -> "Status":
        if isinstance(code, bool) or not isinstance(code, int):
            raise TypeError("a status is an int")
        if not 100 <= code <= 999:
            raise ProtocolError(f"status {code} is not three digits")
        return super().__new__(cls, code)

    @property
    def is_informational(self) -> bool:
        """1xx."""
        return bool(lib.weida_http_status_is_informational(self))

    @property
    def is_success(self) -> bool:
        """2xx."""
        return bool(lib.weida_http_status_is_success(self))

    @property
    def is_redirection(self) -> bool:
        """3xx."""
        return bool(lib.weida_http_status_is_redirection(self))

    def __repr__(self) -> str:
        return f"Status({int(self)})"


Status.OK = Status(lib.WEIDA_HTTP_STATUS_OK)
Status.NO_CONTENT = Status(lib.WEIDA_HTTP_STATUS_NO_CONTENT)
Status.BAD_REQUEST = Status(lib.WEIDA_HTTP_STATUS_BAD_REQUEST)
Status.NOT_FOUND = Status(lib.WEIDA_HTTP_STATUS_NOT_FOUND)
Status.INTERNAL_SERVER_ERROR = Status(lib.WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR)
Status.NOT_IMPLEMENTED = Status(lib.WEIDA_HTTP_STATUS_NOT_IMPLEMENTED)


# --- fields -------------------------------------------------------------------

# A field is `(name, value, sensitive)`: the name lowercased as the library
# keeps it, the value as octets, and whether it is never indexed by HTTP/2 or
# HTTP/3 compression and never printed.
_Entry = Tuple[str, bytes, bool]


def _value_bytes(value: Any) -> bytes:
    """A field value as octets: `bytes`-like as it is, a `str` as ISO-8859-1
    (what RFC 9110 section 5.5 says a value's characters are, and what
    `http.client` and `httpx` decode with)."""
    if isinstance(value, str):
        try:
            return value.encode("latin-1")
        except UnicodeEncodeError:
            raise ValueError("a field value holds characters outside ISO-8859-1; pass bytes") from None
    return binary("value", value)


def _validated(name: Any, value: Any) -> bytes:
    """The octets of `value`, after the library judged `name` and `value`
    (`EncodeError` for a name that is not a token or a value the wire cannot
    carry). The judging is the library's, on a scratch list."""
    data = _value_bytes(value)
    key = c_string("name", name)
    with _scratch() as ptr:
        pointer, length = byte_args(data)
        check(lib.weida_http_fields_append(ptr, key, pointer, length))
    return data


@contextlib.contextmanager
def _scratch() -> Iterator[Any]:
    ptr = _made(lib.weida_http_fields_new, "weida_http_fields *")
    try:
        yield ptr
    finally:
        lib.weida_http_fields_drop(ptr)


class Fields:
    """The fields of an HTTP message, in order, names case-insensitive: the
    `weida-http` `Fields`, with the lookups of `http.client.HTTPMessage` and
    `httpx.Headers`.

    `Fields()` is empty; `Fields({"accept": "*/*"})` and
    `Fields([("set-cookie", "a=1"), ("set-cookie", "b=2")])` are filled from a
    mapping or from pairs (a list of pairs, because a name may repeat).
    Names are kept lowercased. A value is a `str` (ISO-8859-1) or `bytes`;
    reading gives `str`, and `raw()` gives the octets. `add` and `set`
    refuse, at the line that wrote them, what the wire cannot carry
    (`EncodeError`). `add(..., sensitive=True)` marks a credential: it is
    never indexed by HTTP/2 or HTTP/3 header compression and prints as
    `<redacted>`.

    A `Fields` is not safe to change from two threads at once.
    """

    __slots__ = ("_entries",)

    def __init__(self, items: Union["Fields", Mapping[str, Any], Iterable[Tuple[str, Any]], None] = None) -> None:
        self._entries: List[_Entry] = []
        if items is None:
            return
        if isinstance(items, Fields):
            self._entries = list(items._entries)
            return
        pairs = items.items() if hasattr(items, "items") else items
        for pair in pairs:
            try:
                name, value = pair
            except (TypeError, ValueError):
                raise TypeError("fields are a mapping or a list of (name, value) pairs") from None
            self.add(name, value)

    @classmethod
    def _received(cls, entries: List[_Entry]) -> "Fields":
        """The fields of a received message: already judged by the peer's
        decoder and the library's."""
        fields = object.__new__(cls)
        fields._entries = entries
        return fields

    def add(self, name: str, value: Any, *, sensitive: bool = False) -> None:
        """Adds a field after the others."""
        data = _validated(name, value)
        self._entries.append((name.lower(), data, bool(sensitive)))

    def set(self, name: str, value: Any) -> None:
        """Replaces every field named `name` with one holding `value`."""
        data = _validated(name, value)
        key = name.lower()
        self._entries = [entry for entry in self._entries if entry[0] != key]
        self._entries.append((key, data, False))

    def remove(self, name: str) -> bool:
        """Removes every field named `name`; whether there was one."""
        key = c_string("name", name).decode().lower()
        kept = [entry for entry in self._entries if entry[0] != key]
        removed = len(kept) != len(self._entries)
        self._entries = kept
        return removed

    def get(self, name: str, default: Optional[str] = None) -> Optional[str]:
        """The first value of `name`, or `default`."""
        key = c_string("name", name).decode().lower()
        for entry in self._entries:
            if entry[0] == key:
                return entry[1].decode("latin-1")
        return default

    def get_all(self, name: str) -> List[str]:
        """Every value of `name`, in order."""
        key = c_string("name", name).decode().lower()
        return [entry[1].decode("latin-1") for entry in self._entries if entry[0] == key]

    def raw(self) -> List[Tuple[str, bytes]]:
        """Every field as `(name, octets)`, in order."""
        return [(name, value) for name, value, _ in self._entries]

    def copy(self) -> "Fields":
        return Fields(self)

    def __getitem__(self, name: str) -> str:
        value = self.get(name)
        if value is None:
            raise KeyError(name)
        return value

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and self.get(name) is not None

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self) -> Iterator[Tuple[str, str]]:
        for name, value, _ in self._entries:
            yield name, value.decode("latin-1")

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Fields):
            return NotImplemented
        return self.raw() == other.raw()

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        shown = [(name, "<redacted>" if sensitive else value.decode("latin-1")) for name, value, sensitive in self._entries]
        return f"Fields({shown!r})"

    @contextlib.contextmanager
    def _native(self) -> Iterator[Any]:
        ptr = _made(lib.weida_http_fields_new, "weida_http_fields *")
        try:
            for name, value, sensitive in self._entries:
                pointer, length = byte_args(value)
                append = lib.weida_http_fields_append_sensitive if sensitive else lib.weida_http_fields_append
                check(append(ptr, name.encode(), pointer, length))
            yield ptr
        finally:
            lib.weida_http_fields_drop(ptr)


def coerce_fields(name: str, value: Any) -> Optional[Fields]:
    """`value` as `Fields`, for a `headers=` or `trailers=` argument: `None`
    stays `None`, a `Fields` is itself, a mapping or a list of pairs is
    converted."""
    if value is None or isinstance(value, Fields):
        return value
    try:
        return Fields(value)
    except TypeError:
        raise TypeError(f"{name} is Fields, a mapping or a list of (name, value) pairs") from None


@contextlib.contextmanager
def native_fields(fields: Optional[Fields]) -> Iterator[Any]:
    """The C builder of `fields`, or `NULL` for none, for one call."""
    if fields is None:
        yield ffi.NULL
    else:
        with fields._native() as ptr:
            yield ptr


def read_fields(ptr) -> Fields:
    """Copies a received field list out and drops it."""
    try:
        entries: List[_Entry] = []
        length = ffi.new("size_t *")
        for index in range(lib.weida_http_field_list_len(ptr)):
            name = ffi.unpack(lib.weida_http_field_list_name_at(ptr, index, length), length[0]).decode("ascii")
            value = lib.weida_http_field_list_value_at(ptr, index, length)
            entries.append((name, ffi.buffer(value, length[0])[:], False))
        return Fields._received(entries)
    finally:
        lib.weida_http_field_list_drop(ptr)


# --- URLs ---------------------------------------------------------------------


class Url(_Value):
    """An absolute `http` or `https` URL, parsed by the library: userinfo is
    refused, a fragment dropped, every octet must be visible ASCII. A bad one
    is `InvalidUrl` (also a `ValueError`) naming the rule it broke.

    `scheme` is `"http"` or `"https"`, `host` a name or an IP address (IPv6
    without brackets), `port` the URL's or the scheme's default,
    `path_and_query` starts with `/`, and `authority` is what a request sends
    as `host` or `:authority`: the host and, when it is not the scheme's
    default, the port.
    """

    __slots__ = ("scheme", "host", "port", "path_and_query", "authority")

    def __init__(self, text: str) -> None:
        out = ffi.new("weida_http_url **")
        check(lib.weida_http_url_parse(c_string("url", text), out))
        ptr = out[0]
        try:
            length = ffi.new("size_t *")

            def part(getter) -> str:
                return ffi.unpack(getter(ptr, length), length[0]).decode("ascii")

            self._fill(
                scheme=scheme_of(lib.weida_http_url_scheme(ptr)),
                host=part(lib.weida_http_url_host),
                port=lib.weida_http_url_port(ptr),
                path_and_query=part(lib.weida_http_url_path_and_query),
                authority=part(lib.weida_http_url_authority),
            )
        finally:
            lib.weida_http_url_drop(ptr)

    @classmethod
    def parse(cls, text: str) -> "Url":
        """The same as the constructor, named as the Rust `Url::parse`."""
        return cls(text)

    def __str__(self) -> str:
        return f"{self.scheme}://{self.authority}{self.path_and_query}"

    def __repr__(self) -> str:
        return f"Url({str(self)!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Url) and str(self) == str(other)

    def __hash__(self) -> int:
        return hash(str(self))


class Address(NamedTuple):
    """Where a listener bound: `host` (an IP address, IPv6 without brackets)
    and `port` (the one the OS picked for port 0)."""

    host: str
    port: int


def address_of(port: int, text: Optional[str]) -> Address:
    """The `Address` a bind op reports: the port, and the `ip:port` text of the
    bound socket."""
    if text is None:
        return Address("", port)
    host = text.rsplit(":", 1)[0]
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return Address(host, port)


# --- limits and options -------------------------------------------------------


def _optional_integer(name: str, value: Any, maximum: int, minimum: int = 0) -> Optional[int]:
    return None if value is None else integer(name, value, maximum, minimum)


class Limits(_Builder):
    """What this side accepts from its peer: bounds that hold back a peer that
    sends too much. Every bound is the recipient's own; there is no way to
    switch one off. `None` is the library's default
    (`weida_http.DEFAULT_MAX_*`).

    `max_head_bytes`: the largest head, field section or trailer section, in
    octets. `max_fields`: fields in one section. `max_chunk_line`: the largest
    HTTP/1.1 chunk-size line. `max_frame_size`: the largest HTTP/2 frame
    payload, 16 384 to 16 777 215 (checked when the options are built).
    """

    __slots__ = ("max_head_bytes", "max_fields", "max_chunk_line", "max_frame_size")

    def __init__(
        self,
        *,
        max_head_bytes: Optional[int] = None,
        max_fields: Optional[int] = None,
        max_chunk_line: Optional[int] = None,
        max_frame_size: Optional[int] = None,
    ) -> None:
        self._fill(
            max_head_bytes=_optional_integer("max_head_bytes", max_head_bytes, _U64),
            max_fields=_optional_integer("max_fields", max_fields, _U64),
            max_chunk_line=_optional_integer("max_chunk_line", max_chunk_line, _U64),
            max_frame_size=_optional_integer("max_frame_size", max_frame_size, _U32),
        )

    def _build(self):
        ptr = _made(lib.weida_http_limits_new, "weida_http_limits *")

        def settings(ptr) -> None:
            for value, setter in (
                (self.max_head_bytes, lib.weida_http_limits_set_max_head_bytes),
                (self.max_fields, lib.weida_http_limits_set_max_fields),
                (self.max_chunk_line, lib.weida_http_limits_set_max_chunk_line),
                (self.max_frame_size, lib.weida_http_limits_set_max_frame_size),
            ):
                if value is not None:
                    check(setter(ptr, value))

        return _configured(ptr, lib.weida_http_limits_drop, settings)

    _drop = staticmethod(lib.weida_http_limits_drop)

    def __repr__(self) -> str:
        return (
            f"Limits(max_head_bytes={self.max_head_bytes}, max_fields={self.max_fields}, "
            f"max_chunk_line={self.max_chunk_line}, max_frame_size={self.max_frame_size})"
        )


Anchor = Union[bytes, str, "os.PathLike[str]"]


class ClientTls(_Builder):
    """The client side of TLS: what a server's certificate must chain to, an
    optional client certificate, and whether to verify at all.

    `ca` is PEM certificates as `bytes`, or the path of a PEM file (a `str`
    or a path-like, read when the options are built, which is at
    construction), or a list of those. `identity` is an optional client
    certificate as `(chain_pem, key_pem)` bytes. The name the certificate
    must carry is the host of each URL: there is no `server_name`.
    `verify=False` accepts any certificate: it exists for a test against a
    server with a throwaway certificate and for nothing else.

    Verifying with no `ca` is refused where the options are built (`Tls`),
    because it could only fail every handshake.
    """

    __slots__ = ("ca", "identity", "verify")

    def __init__(
        self,
        ca: Union[Anchor, Sequence[Anchor], None] = None,
        *,
        identity: Optional[Tuple[bytes, bytes]] = None,
        verify: bool = True,
    ) -> None:
        if ca is None:
            anchors: Tuple[Anchor, ...] = ()
        elif isinstance(ca, (bytes, str, os.PathLike)):
            anchors = (ca,)
        else:
            anchors = tuple(ca)
        for anchor in anchors:
            if not isinstance(anchor, (bytes, str, os.PathLike)):
                raise TypeError("ca is PEM bytes, a path, or a list of those")
        if identity is not None:
            try:
                chain, key = identity
            except (TypeError, ValueError):
                raise TypeError("identity is (chain_pem, key_pem)") from None
            identity = (binary("identity chain", chain), binary("identity key", key))
        self._fill(ca=anchors, identity=identity, verify=bool(verify))

    def _build(self):
        ptr = _made(lib.weida_http_tls_client_new, "weida_http_tls_client *")

        def settings(ptr) -> None:
            for anchor in self.ca:
                if isinstance(anchor, bytes):
                    data, length = byte_args(anchor)
                    check(lib.weida_http_tls_client_add_anchors_pem(ptr, data, length))
                else:
                    check(lib.weida_http_tls_client_add_anchors_path(ptr, c_string("ca", os.fspath(anchor))))
            if self.identity is not None:
                chain, chain_length = byte_args(self.identity[0])
                key, key_length = byte_args(self.identity[1])
                check(lib.weida_http_tls_client_set_identity_pem(ptr, chain, chain_length, key, key_length))
            verify = lib.WEIDA_HTTP_TLS_VERIFY_PEER if self.verify else lib.WEIDA_HTTP_TLS_VERIFY_NONE
            check(lib.weida_http_tls_client_set_verify(ptr, verify))

        return _configured(ptr, lib.weida_http_tls_client_drop, settings)

    _drop = staticmethod(lib.weida_http_tls_client_drop)

    def __repr__(self) -> str:
        return f"ClientTls(verify={self.verify})"


class ServerTls(_Builder):
    """The server side of TLS: the certificate it presents, and what it asks
    of a client's.

    `identity` is `(chain_pem, key_pem)` bytes: the certificate chain, leaf
    first, and its private key. `client_ca` is what a client's certificate
    must chain to (PEM bytes, the path of a PEM file, or a list of those) and
    `client_auth` is a `ClientAuth`: `NONE` (the default) asks for no
    certificate, `OPTIONAL` verifies one when presented, `REQUIRED` requires
    one. `ClientAuth.OPTIONAL` and `REQUIRED` need a `client_ca`.
    """

    __slots__ = ("identity", "client_ca", "client_auth")

    def __init__(
        self,
        identity: Tuple[bytes, bytes],
        *,
        client_ca: Union[Anchor, Sequence[Anchor], None] = None,
        client_auth: ClientAuth = ClientAuth.NONE,
    ) -> None:
        try:
            chain, key = identity
        except (TypeError, ValueError):
            raise TypeError("identity is (chain_pem, key_pem)") from None
        if client_ca is None:
            anchors: Tuple[bytes, ...] = ()
        else:
            items = (client_ca,) if isinstance(client_ca, (bytes, str, os.PathLike)) else tuple(client_ca)
            loaded = []
            for anchor in items:
                if isinstance(anchor, bytes):
                    loaded.append(anchor)
                elif isinstance(anchor, (str, os.PathLike)):
                    with open(os.fspath(anchor), "rb") as handle:
                        loaded.append(handle.read())
                else:
                    raise TypeError("client_ca is PEM bytes, a path, or a list of those")
            anchors = tuple(loaded)
        if not isinstance(client_auth, ClientAuth):
            raise TypeError("client_auth is a weida_http.ClientAuth")
        self._fill(
            identity=(binary("identity chain", chain), binary("identity key", key)),
            client_ca=anchors,
            client_auth=client_auth,
        )

    def _build(self):
        ptr = _made(lib.weida_http_tls_server_new, "weida_http_tls_server *")

        def settings(ptr) -> None:
            chain, chain_length = byte_args(self.identity[0])
            key, key_length = byte_args(self.identity[1])
            check(lib.weida_http_tls_server_set_identity_pem(ptr, chain, chain_length, key, key_length))
            for anchor in self.client_ca:
                data, length = byte_args(anchor)
                check(lib.weida_http_tls_server_add_client_anchors_pem(ptr, data, length))
            check(lib.weida_http_tls_server_set_client_auth(ptr, int(self.client_auth)))

        return _configured(ptr, lib.weida_http_tls_server_drop, settings)

    _drop = staticmethod(lib.weida_http_tls_server_drop)

    def __repr__(self) -> str:
        return f"ServerTls(client_auth={self.client_auth.name})"


def _limits_of(limits: Any) -> Optional[Limits]:
    if limits is not None and not isinstance(limits, Limits):
        raise TypeError("limits is a weida_http.Limits")
    return limits


class ClientOptions(_Builder):
    """How a client connects and what it accepts. `None` for a setting is the
    library's default (a 10 s connect timeout, 90 s idle timeout, 4 idle
    connections per origin, 8 addresses, a 1 MiB stream window and a 4 MiB
    connection window, `Protocol.AUTO`, no TLS).

    `tls` is a `ClientTls`; without it an `https` URL is refused
    (`Configuration`). `connect_timeout` (seconds) covers the name lookup, the
    TCP connect and the TLS or QUIC handshake together; there is no request
    timeout (the caller's deadline is `asyncio.timeout` or the `timeout` of a
    blocking call). `idle_timeout` is how long an idle HTTP/1.1 connection is
    kept for reuse.

    Every refusal happens **at construction**: the library validates the
    options, a zero count or a window outside 1 to 2^31 - 1 is `Configuration`
    naming the option, and TLS terms it cannot use are `Tls`.
    """

    __slots__ = (
        "tls",
        "protocol",
        "connect_timeout",
        "idle_timeout",
        "max_idle_per_origin",
        "max_resolved_addresses",
        "stream_window",
        "connection_window",
        "limits",
    )

    def __init__(
        self,
        *,
        tls: Optional[ClientTls] = None,
        protocol: Optional[Protocol] = None,
        connect_timeout: Optional[float] = None,
        idle_timeout: Optional[float] = None,
        max_idle_per_origin: Optional[int] = None,
        max_resolved_addresses: Optional[int] = None,
        stream_window: Optional[int] = None,
        connection_window: Optional[int] = None,
        limits: Optional[Limits] = None,
    ) -> None:
        if tls is not None and not isinstance(tls, ClientTls):
            raise TypeError("tls is a weida_http.ClientTls")
        if protocol is not None and not isinstance(protocol, Protocol):
            raise TypeError("protocol is a weida_http.Protocol")
        self._fill(
            tls=tls,
            protocol=protocol,
            connect_timeout=seconds("connect_timeout", connect_timeout),
            idle_timeout=seconds("idle_timeout", idle_timeout),
            max_idle_per_origin=_optional_integer("max_idle_per_origin", max_idle_per_origin, _U64),
            max_resolved_addresses=_optional_integer("max_resolved_addresses", max_resolved_addresses, _U64),
            stream_window=_optional_integer("stream_window", stream_window, _U32),
            connection_window=_optional_integer("connection_window", connection_window, _U32),
            limits=_limits_of(limits),
        )
        with self._native() as ptr:
            check(lib.weida_http_client_options_validate(ptr))

    def _build(self):
        ptr = _made(lib.weida_http_client_options_new, "weida_http_client_options *")

        def settings(ptr) -> None:
            if self.tls is not None:
                with self.tls._native() as tls:
                    check(lib.weida_http_client_options_set_tls(ptr, tls))
            if self.protocol is not None:
                check(lib.weida_http_client_options_set_protocol(ptr, int(self.protocol)))
            if self.connect_timeout is not None:
                check(lib.weida_http_client_options_set_connect_timeout_ms(ptr, millis("connect_timeout", self.connect_timeout)))
            if self.idle_timeout is not None:
                check(lib.weida_http_client_options_set_idle_timeout_ms(ptr, millis("idle_timeout", self.idle_timeout)))
            for value, setter in (
                (self.max_idle_per_origin, lib.weida_http_client_options_set_max_idle_per_origin),
                (self.max_resolved_addresses, lib.weida_http_client_options_set_max_resolved_addresses),
                (self.stream_window, lib.weida_http_client_options_set_stream_window),
                (self.connection_window, lib.weida_http_client_options_set_connection_window),
            ):
                if value is not None:
                    check(setter(ptr, value))
            if self.limits is not None:
                with self.limits._native() as limits:
                    check(lib.weida_http_client_options_set_limits(ptr, limits))

        return _configured(ptr, lib.weida_http_client_options_drop, settings)

    _drop = staticmethod(lib.weida_http_client_options_drop)

    def __repr__(self) -> str:
        return f"ClientOptions(protocol={self.protocol}, tls={self.tls!r})"


class ServerOptions(_Builder):
    """How a server serves and what it accepts. `None` for a setting is the
    library's default (1024 connections, an accept queue of 64, 100
    concurrent HTTP/2 streams, a 10 s header timeout, a 60 s idle timeout, a
    5 s close timeout, a 1 MiB stream window and a 4 MiB connection window).

    `header_timeout` (seconds) is how long an HTTP/1.1 head, an HTTP/2
    preface, or a TLS or QUIC handshake may take; `idle_timeout` how long a
    connection may sit idle between requests; `close_timeout` how long
    `Server.close` waits for exchanges in flight. Every refusal happens at
    construction, as in `ClientOptions`.
    """

    __slots__ = (
        "max_connections",
        "accept_queue",
        "max_concurrent_streams",
        "header_timeout",
        "idle_timeout",
        "close_timeout",
        "stream_window",
        "connection_window",
        "limits",
    )

    def __init__(
        self,
        *,
        max_connections: Optional[int] = None,
        accept_queue: Optional[int] = None,
        max_concurrent_streams: Optional[int] = None,
        header_timeout: Optional[float] = None,
        idle_timeout: Optional[float] = None,
        close_timeout: Optional[float] = None,
        stream_window: Optional[int] = None,
        connection_window: Optional[int] = None,
        limits: Optional[Limits] = None,
    ) -> None:
        self._fill(
            max_connections=_optional_integer("max_connections", max_connections, _U64),
            accept_queue=_optional_integer("accept_queue", accept_queue, _U64),
            max_concurrent_streams=_optional_integer("max_concurrent_streams", max_concurrent_streams, _U32),
            header_timeout=seconds("header_timeout", header_timeout),
            idle_timeout=seconds("idle_timeout", idle_timeout),
            close_timeout=seconds("close_timeout", close_timeout),
            stream_window=_optional_integer("stream_window", stream_window, _U32),
            connection_window=_optional_integer("connection_window", connection_window, _U32),
            limits=_limits_of(limits),
        )
        with self._native() as ptr:
            check(lib.weida_http_server_options_validate(ptr))

    def _build(self):
        ptr = _made(lib.weida_http_server_options_new, "weida_http_server_options *")

        def settings(ptr) -> None:
            for value, setter in (
                (self.max_connections, lib.weida_http_server_options_set_max_connections),
                (self.accept_queue, lib.weida_http_server_options_set_accept_queue),
                (self.max_concurrent_streams, lib.weida_http_server_options_set_max_concurrent_streams),
                (self.stream_window, lib.weida_http_server_options_set_stream_window),
                (self.connection_window, lib.weida_http_server_options_set_connection_window),
            ):
                if value is not None:
                    check(setter(ptr, value))
            for seconds_value, name, setter in (
                (self.header_timeout, "header_timeout", lib.weida_http_server_options_set_header_timeout_ms),
                (self.idle_timeout, "idle_timeout", lib.weida_http_server_options_set_idle_timeout_ms),
                (self.close_timeout, "close_timeout", lib.weida_http_server_options_set_close_timeout_ms),
            ):
                if seconds_value is not None:
                    check(setter(ptr, millis(name, seconds_value)))
            if self.limits is not None:
                with self.limits._native() as limits:
                    check(lib.weida_http_server_options_set_limits(ptr, limits))

        return _configured(ptr, lib.weida_http_server_options_drop, settings)

    _drop = staticmethod(lib.weida_http_server_options_drop)

    def __repr__(self) -> str:
        return f"ServerOptions(max_connections={self.max_connections})"


__all__ = [
    "Address",
    "ClientAuth",
    "ClientOptions",
    "ClientTls",
    "Fields",
    "Limits",
    "Method",
    "Protocol",
    "ServerOptions",
    "ServerTls",
    "Status",
    "Url",
    "Version",
]
