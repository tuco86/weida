"""What crosses the boundary: the options a socket is opened with, the TLS
terms, a message, what a broadcast became, and the table of `nng_options(5)`.

Every class is an immutable value of plain Python. The ones a caller builds
(`SocketOptions`, `EndpointOptions`, `Tls`, `Message`) check their arguments
where they are written and become a C builder only for the call that needs it
(`_native`); the ones a caller reads (`Broadcast`, `NngOption`, and
`PipeInfo` of `_pipes`) are copied out of the library when they arrive, so
holding one pins nothing.

# Options are validated where they are written

`SocketOptions` builds the C options, runs the library's own `validate` and
reads every field back: a depth past the ceiling, a `max_ttl` of zero or a
zero handshake timeout fails at the line that wrote it (`EINVAL`), not at the
first send, and the attributes of the finished object are the library's values,
defaults included, so no default is typed twice.
"""

import contextlib
import enum
import os
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from weida_nng._convert import (
    binary,
    byte_args,
    c_string,
    integer,
    millis,
    optional_c_string,
    optional_millis,
    seconds,
    text,
)
from weida_nng._errors import NngError, check
from weida_nng._native import ffi, lib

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


def _flag(value: Any) -> int:
    return 1 if value else 0


class Broadcast(_Value):
    """What a broadcast became: how many peers took a copy and how many could
    not. PUB, BUS and SURVEYOR are best effort (delivery may reach some, all
    or none) and NNG's own send reports success either way; this is the only
    place the second number exists."""

    __slots__ = ("queued", "dropped")

    def __init__(self, queued: int, dropped: int) -> None:
        self._fill(queued=queued, dropped=dropped)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Broadcast) and (self.queued, self.dropped) == (other.queued, other.dropped)

    def __hash__(self) -> int:
        return hash((self.queued, self.dropped))

    def __repr__(self) -> str:
        return f"<weida_nng.Broadcast queued={self.queued} dropped={self.dropped}>"


class AuthMode(enum.IntEnum):
    """How a TLS peer is authenticated: `NONE` asks for no certificate,
    `OPTIONAL` verifies one when presented and `REQUIRED` refuses a peer with
    none (the default of `Tls`)."""

    NONE = lib.WEIDA_NNG_TLS_AUTH_MODE_NONE
    OPTIONAL = lib.WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL
    REQUIRED = lib.WEIDA_NNG_TLS_AUTH_MODE_REQUIRED


PemSource = Union[bytes, str, "os.PathLike[str]"]


def _pem(name: str, value: Union[PemSource, Sequence[PemSource], None]) -> Optional[bytes]:
    """PEM text from bytes, from a path (read now, so a missing file is a
    `FileNotFoundError` at the line that named it) or from a list of those,
    joined."""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return binary(name, value)
    if isinstance(value, (str, os.PathLike)):
        with open(os.fspath(value), "rb") as handle:
            return handle.read()
    try:
        items = list(value)
    except TypeError:
        raise TypeError(f"{name} is PEM bytes, a path, or a list of those") from None
    parts: List[bytes] = []
    for item in items:
        if isinstance(item, (list, tuple)):
            raise TypeError(f"{name} is PEM bytes, a path, or a list of those")
        part = _pem(name, item)
        assert part is not None
        parts.append(part if part.endswith(b"\n") else part + b"\n")
    return b"".join(parts)


class Tls(_Builder):
    """The terms of `tls+tcp://`, for both roles: a listener needs `cert` and
    `key`, a dialler needs `ca` (what the server's certificate must chain to),
    and `server_name` is the name the server's certificate must carry. The
    default `auth_mode` is `AuthMode.REQUIRED`.

    `ca`, `cert` and `key` are PEM `bytes`, the path of a PEM file (a `str` or
    a path-like, read when the object is built) or, for `ca`, a list of those.
    The key is **write only**, as in the library: nothing reads it back, and
    the library's copy is wiped when it is dropped.

    A CA that holds no PEM certificate is refused where it is written (`EINVAL`);
    which of the three a socket needs is judged when it dials or listens,
    because the same object serves both roles.
    """

    __slots__ = ("auth_mode", "ca", "cert", "server_name", "_key")

    def __init__(
        self,
        ca: Union[PemSource, Sequence[PemSource], None] = None,
        *,
        cert: Optional[PemSource] = None,
        key: Optional[PemSource] = None,
        server_name: Optional[str] = None,
        auth_mode: int = AuthMode.REQUIRED,
    ) -> None:
        try:
            mode = AuthMode(auth_mode)
        except ValueError:
            raise ValueError(f"auth_mode is an AuthMode, not {auth_mode!r}") from None
        if server_name is not None:
            c_string("server_name", server_name)
        self._fill(
            auth_mode=mode,
            ca=_pem("ca", ca),
            cert=_pem("cert", cert),
            _key=_pem("key", key),
            server_name=server_name,
        )
        # Refused here, where it is written: the library checks a CA when it
        # is set.
        with self._native():
            pass

    @property
    def has_key(self) -> bool:
        """Whether a key was given. The key itself is write only."""
        return self._key is not None

    def _build(self):
        ptr = _made(lib.weida_nng_tls_config_new, "weida_nng_tls_config *")

        def settings(ptr) -> None:
            check(lib.weida_nng_tls_config_set_auth_mode(ptr, int(self.auth_mode)))
            for pem, setter in (
                (self.ca, lib.weida_nng_tls_config_set_ca_pem),
                (self.cert, lib.weida_nng_tls_config_set_cert_pem),
                (self._key, lib.weida_nng_tls_config_set_key_pem),
            ):
                data, length = byte_args(pem)
                check(setter(ptr, data, length))
            check(lib.weida_nng_tls_config_set_server_name(ptr, optional_c_string("server_name", self.server_name)))

        return _configured(ptr, lib.weida_nng_tls_config_drop, settings)

    _drop = staticmethod(lib.weida_nng_tls_config_drop)

    def __repr__(self) -> str:
        return (
            f"Tls(server_name={self.server_name!r}, auth_mode={self.auth_mode.name}, "
            f"ca={self.ca is not None}, cert={self.cert is not None}, key={self.has_key})"
        )


class EndpointOptions(_Builder):
    """What one dialler or listener is configured with beyond its socket's
    options: the receive limit of that endpoint (`None` is the socket's).
    NNG says "set before endpoint creation, ideally per listener"."""

    __slots__ = ("recv_max_size",)

    def __init__(self, *, recv_max_size: Optional[int] = None) -> None:
        if recv_max_size is not None:
            integer("recv_max_size", recv_max_size, _U64)
        self._fill(recv_max_size=recv_max_size)

    def _build(self):
        ptr = _made(lib.weida_nng_endpoint_options_new, "weida_nng_endpoint_options *")

        def settings(ptr) -> None:
            if self.recv_max_size is not None:
                check(lib.weida_nng_endpoint_options_set_recv_max_size(ptr, self.recv_max_size))

        return _configured(ptr, lib.weida_nng_endpoint_options_drop, settings)

    _drop = staticmethod(lib.weida_nng_endpoint_options_drop)

    def __repr__(self) -> str:
        return f"EndpointOptions(recv_max_size={self.recv_max_size})"


def _prefixes(value) -> Tuple[bytes, ...]:
    """One subscription prefix, or an iterable of them."""
    if value is None:
        return ()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return (binary("subscribe", value),)
    try:
        items = list(value)
    except TypeError:
        raise TypeError("subscribe is a bytes prefix or a list of them") from None
    return tuple(binary("subscribe", item) for item in items)


class SocketOptions(_Builder):
    """What a socket is opened with.

    Every field is a keyword argument, every omitted one is the library's
    default (and is read back as such), and the whole set is validated at
    construction. Durations are **seconds**, as floats, with `None` for NNG's
    "wait forever" where the field has one. A socket type that does not support
    an option refuses it when the socket is opened (a `send_depth` on REQ, a
    `subscribe` on anything but SUB), by name, rather than ignoring it.

    `tls` is the `Tls` a `tls+tcp://` endpoint of this socket uses; without it
    such an endpoint is refused.
    """

    __slots__ = (
        "recv_max_size",
        "send_depth",
        "recv_depth",
        "send_timeout",
        "recv_timeout",
        "reconnect_min",
        "reconnect_max",
        "max_pipes",
        "handshake_timeout",
        "max_addresses",
        "max_pipes_per_peer",
        "max_tls_handshakes",
        "message_timeout",
        "idle_timeout",
        "sub_prefer_new",
        "resend_time",
        "max_ttl",
        "survey_time",
        "subscribe",
        "tls",
        "_given",
    )

    def __init__(
        self,
        *,
        recv_max_size: Optional[int] = None,
        send_depth: Optional[int] = None,
        recv_depth: Optional[int] = None,
        send_timeout: Optional[float] = None,
        recv_timeout: Optional[float] = None,
        reconnect_min: Optional[float] = None,
        reconnect_max: Optional[float] = None,
        max_pipes: Optional[int] = None,
        handshake_timeout: Optional[float] = None,
        max_addresses: Optional[int] = None,
        max_pipes_per_peer: Optional[int] = None,
        max_tls_handshakes: Optional[int] = None,
        message_timeout: Optional[float] = None,
        idle_timeout: Optional[float] = None,
        sub_prefer_new: Optional[bool] = None,
        resend_time: Optional[float] = None,
        max_ttl: Optional[int] = None,
        survey_time: Optional[float] = None,
        subscribe=None,
        tls: Optional[Tls] = None,
    ) -> None:
        if tls is not None and not isinstance(tls, Tls):
            raise TypeError("tls is a weida_nng.Tls")
        for name, value, maximum in (
            ("recv_max_size", recv_max_size, _U64),
            ("send_depth", send_depth, _U64 >> 1),
            ("recv_depth", recv_depth, _U64 >> 1),
            ("max_pipes", max_pipes, _U64),
            ("max_addresses", max_addresses, _U64),
            ("max_pipes_per_peer", max_pipes_per_peer, _U64),
            ("max_tls_handshakes", max_tls_handshakes, _U64),
            ("max_ttl", max_ttl, _U64),
        ):
            if value is not None:
                integer(name, value, maximum)
        for name, value in (
            ("send_timeout", send_timeout),
            ("recv_timeout", recv_timeout),
            ("reconnect_min", reconnect_min),
            ("reconnect_max", reconnect_max),
            ("handshake_timeout", handshake_timeout),
            ("message_timeout", message_timeout),
            ("idle_timeout", idle_timeout),
            ("resend_time", resend_time),
            ("survey_time", survey_time),
        ):
            seconds(name, value)
        given = {
            "recv_max_size": recv_max_size,
            "send_depth": send_depth,
            "recv_depth": recv_depth,
            "send_timeout": send_timeout,
            "recv_timeout": recv_timeout,
            "reconnect_min": reconnect_min,
            "reconnect_max": reconnect_max,
            "max_pipes": max_pipes,
            "handshake_timeout": handshake_timeout,
            "max_addresses": max_addresses,
            "max_pipes_per_peer": max_pipes_per_peer,
            "max_tls_handshakes": max_tls_handshakes,
            "message_timeout": message_timeout,
            "idle_timeout": idle_timeout,
            "sub_prefer_new": sub_prefer_new,
            "resend_time": resend_time,
            "max_ttl": max_ttl,
            "survey_time": survey_time,
        }
        self._fill(_given=given, subscribe=_prefixes(subscribe), tls=tls)
        # Refused here, at configuration time, and not at the first send: the
        # library validates the whole set, and what it accepted is read back,
        # which is where the defaults come from.
        with self._native() as ptr:
            check(lib.weida_nng_socket_options_validate(ptr))
            self._fill(**self._read(ptr))

    @staticmethod
    def _read(ptr) -> Dict[str, Any]:
        out = ffi.new("uint64_t *")

        def optional_count(getter) -> Optional[int]:
            return out[0] if getter(ptr, out) == 1 else None

        def optional_seconds(getter) -> Optional[float]:
            return out[0] / 1_000_000 if getter(ptr, out) == 1 else None

        return {
            "recv_max_size": lib.weida_nng_socket_options_recv_max_size(ptr),
            "send_depth": optional_count(lib.weida_nng_socket_options_send_depth),
            "recv_depth": optional_count(lib.weida_nng_socket_options_recv_depth),
            "send_timeout": optional_seconds(lib.weida_nng_socket_options_send_timeout_us),
            "recv_timeout": optional_seconds(lib.weida_nng_socket_options_recv_timeout_us),
            "reconnect_min": lib.weida_nng_socket_options_reconnect_min_us(ptr) / 1_000_000,
            "reconnect_max": lib.weida_nng_socket_options_reconnect_max_us(ptr) / 1_000_000,
            "max_pipes": lib.weida_nng_socket_options_max_pipes(ptr),
            "handshake_timeout": lib.weida_nng_socket_options_handshake_timeout_us(ptr) / 1_000_000,
            "max_addresses": lib.weida_nng_socket_options_max_addresses(ptr),
            "max_pipes_per_peer": lib.weida_nng_socket_options_max_pipes_per_peer(ptr),
            "max_tls_handshakes": lib.weida_nng_socket_options_max_tls_handshakes(ptr),
            "message_timeout": optional_seconds(lib.weida_nng_socket_options_message_timeout_us),
            "idle_timeout": optional_seconds(lib.weida_nng_socket_options_idle_timeout_us),
            "sub_prefer_new": bool(lib.weida_nng_socket_options_sub_prefer_new(ptr)),
            "resend_time": lib.weida_nng_socket_options_resend_time_us(ptr) / 1_000_000,
            "max_ttl": lib.weida_nng_socket_options_max_ttl(ptr),
            "survey_time": lib.weida_nng_socket_options_survey_time_us(ptr) / 1_000_000,
        }

    def _build(self):
        ptr = _made(lib.weida_nng_socket_options_new, "weida_nng_socket_options *")
        given = self._given

        def settings(ptr) -> None:
            o = lib
            if given["recv_max_size"] is not None:
                check(o.weida_nng_socket_options_set_recv_max_size(ptr, given["recv_max_size"]))
            if given["send_depth"] is not None:
                check(o.weida_nng_socket_options_set_send_depth(ptr, given["send_depth"]))
            if given["recv_depth"] is not None:
                check(o.weida_nng_socket_options_set_recv_depth(ptr, given["recv_depth"]))
            if given["send_timeout"] is not None:
                check(o.weida_nng_socket_options_set_send_timeout_ms(ptr, millis("send_timeout", given["send_timeout"])))
            if given["recv_timeout"] is not None:
                check(o.weida_nng_socket_options_set_recv_timeout_ms(ptr, millis("recv_timeout", given["recv_timeout"])))
            for name, setter in (
                ("reconnect_min", o.weida_nng_socket_options_set_reconnect_min_ms),
                ("reconnect_max", o.weida_nng_socket_options_set_reconnect_max_ms),
                ("handshake_timeout", o.weida_nng_socket_options_set_handshake_timeout_ms),
                ("resend_time", o.weida_nng_socket_options_set_resend_time_ms),
                ("survey_time", o.weida_nng_socket_options_set_survey_time_ms),
            ):
                if given[name] is not None:
                    check(setter(ptr, millis(name, given[name])))
            for name, setter in (
                ("max_pipes", o.weida_nng_socket_options_set_max_pipes),
                ("max_addresses", o.weida_nng_socket_options_set_max_addresses),
                ("max_pipes_per_peer", o.weida_nng_socket_options_set_max_pipes_per_peer),
                ("max_tls_handshakes", o.weida_nng_socket_options_set_max_tls_handshakes),
                ("max_ttl", o.weida_nng_socket_options_set_max_ttl),
            ):
                if given[name] is not None:
                    check(setter(ptr, given[name]))
            for name, setter in (
                ("message_timeout", o.weida_nng_socket_options_set_message_timeout_ms),
                ("idle_timeout", o.weida_nng_socket_options_set_idle_timeout_ms),
            ):
                if given[name] is not None:
                    check(setter(ptr, optional_millis(name, given[name])))
            if given["sub_prefer_new"] is not None:
                check(o.weida_nng_socket_options_set_sub_prefer_new(ptr, _flag(given["sub_prefer_new"])))
            if self.tls is not None:
                with self.tls._native() as tls:
                    check(o.weida_nng_socket_options_set_tls(ptr, tls))

        return _configured(ptr, lib.weida_nng_socket_options_drop, settings)

    _drop = staticmethod(lib.weida_nng_socket_options_drop)

    def __repr__(self) -> str:
        return f"<weida_nng.SocketOptions recv_max_size={self.recv_max_size} max_pipes={self.max_pipes} max_ttl={self.max_ttl}>"


class Message(_Builder):
    """A message as a raw socket sees it: a `header` and a `body`, which go out in
    that order. The eleven socket classes hand out and take the **body** alone
    as `bytes`; `Message` exists for `RawSocket`, where the protocol's header
    words are the application's: a raw receive returns the message exactly as it
    arrived, protocol header words (a request id, a tag stack, a hop count)
    included, as the `body` with an empty `header`, and a raw send takes the
    header words either in front of the body or as `header`."""

    __slots__ = ("header", "body")

    def __init__(self, body=b"", *, header=b"") -> None:
        self._fill(header=binary("header", header), body=binary("body", body))

    def _build(self):
        header, header_length = byte_args(self.header)
        body, body_length = byte_args(self.body)
        return _made(lib.weida_nng_message_from_parts, "weida_nng_message *", header, header_length, body, body_length)

    _drop = staticmethod(lib.weida_nng_message_drop)

    @classmethod
    def _take(cls, ptr) -> "Message":
        """Copies a received message out and drops it."""
        try:
            length = ffi.new("size_t *")
            header = lib.weida_nng_message_header(ptr, length)
            header_bytes = ffi.buffer(header, length[0])[:] if header != ffi.NULL else b""
            body = lib.weida_nng_message_body(ptr, length)
            body_bytes = ffi.buffer(body, length[0])[:] if body != ffi.NULL else b""
        finally:
            lib.weida_nng_message_drop(ptr)
        return cls(body_bytes, header=header_bytes)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Message) and (self.header, self.body) == (other.header, other.body)

    def __hash__(self) -> int:
        return hash((self.header, self.body))

    def __repr__(self) -> str:
        return f"<weida_nng.Message header={len(self.header)} bytes body={len(self.body)} bytes>"


def body_of(ptr) -> bytes:
    """The body of a received message, copied out, and the message dropped."""
    try:
        length = ffi.new("size_t *")
        body = lib.weida_nng_message_body(ptr, length)
        return ffi.buffer(body, length[0])[:] if body != ffi.NULL else b""
    finally:
        lib.weida_nng_message_drop(ptr)


_SCOPES = {
    lib.WEIDA_NNG_SCOPE_SOCKET: "socket",
    lib.WEIDA_NNG_SCOPE_DIALER: "dialer",
    lib.WEIDA_NNG_SCOPE_LISTENER: "listener",
    lib.WEIDA_NNG_SCOPE_PIPE: "pipe",
    lib.WEIDA_NNG_SCOPE_TRANSPORT: "transport",
}


class NngOption(_Value):
    """One row of `nng_options(5)`, as this library answers it: the `name` NNG
    uses (what a ported program greps for), the `scope` (`"socket"`, `"dialer"`,
    `"listener"`, `"pipe"` or `"transport"`), whether it is `honoured`, a `note`
    (what honours it, or what is missing), `honoured_by` (the Rust item that
    carries it, `None` when refused) and the `refusal`: why it is refused, or
    `None` when it is honoured."""

    __slots__ = ("name", "scope", "honoured", "note", "refusal", "honoured_by")

    def __init__(self, name, scope, honoured, note, refusal, honoured_by) -> None:
        self._fill(name=name, scope=scope, honoured=honoured, note=note, refusal=refusal, honoured_by=honoured_by)

    @classmethod
    def _row(cls, index: int) -> "NngOption":
        honoured = lib.weida_nng_option_is_honoured(index) == 1
        refusal = None
        if not honoured:
            try:
                check(lib.weida_nng_option_check(index))
            except NngError as refused:
                refusal = refused.cause
        return cls(
            text(lib.weida_nng_option_name, index) or "",
            _SCOPES[lib.weida_nng_option_scope(index)],
            honoured,
            text(lib.weida_nng_option_note, index) or "",
            refusal,
            text(lib.weida_nng_option_honoured_by, index),
        )

    def __repr__(self) -> str:
        return f"<weida_nng.NngOption {self.name} {'honoured' if self.honoured else 'refused'}>"


def _table() -> List[NngOption]:
    return [NngOption._row(index) for index in range(lib.weida_nng_option_count())]


OPTIONS: List[NngOption] = _table()
_BY_NAME: Dict[str, NngOption] = {row.name: row for row in OPTIONS}


def option(name: str) -> Optional[NngOption]:
    """`option("NNG_OPT_RECVMAXSZ")`: one row of `nng_options(5)`, or `None`
    for a name NNG does not have."""
    return _BY_NAME.get(name)


# What this package calls each socket type: the name `socket.protocol` answers
# and `RawSocket` takes, by the protocol constant of the header. NNG's own
# spelling of PAIR v0 is `pair` (and the library's table says `pair0`); these
# are the ten that agree and PAIR v0 as `"pair0"`, as this package has always
# said them.
PROTOCOLS: Dict[str, int] = {
    "pair0": lib.WEIDA_NNG_PROTOCOL_PAIR0,
    "pair1": lib.WEIDA_NNG_PROTOCOL_PAIR1,
    "pub": lib.WEIDA_NNG_PROTOCOL_PUB,
    "sub": lib.WEIDA_NNG_PROTOCOL_SUB,
    "req": lib.WEIDA_NNG_PROTOCOL_REQ,
    "rep": lib.WEIDA_NNG_PROTOCOL_REP,
    "push": lib.WEIDA_NNG_PROTOCOL_PUSH,
    "pull": lib.WEIDA_NNG_PROTOCOL_PULL,
    "surveyor": lib.WEIDA_NNG_PROTOCOL_SURVEYOR,
    "respondent": lib.WEIDA_NNG_PROTOCOL_RESPONDENT,
    "bus": lib.WEIDA_NNG_PROTOCOL_BUS,
}
PROTOCOL_NAMES: Dict[int, str] = {protocol: name for name, protocol in PROTOCOLS.items()}


def _check_protocols() -> None:
    """The library's table and this one name the same protocols: a protocol
    the codec adds fails the import instead of being unreachable."""
    table = {lib.weida_nng_protocol_at(index) for index in range(lib.weida_nng_protocol_count())}
    if table != set(PROTOCOL_NAMES):
        raise ImportError("libweida_nng has protocols this package does not name: " + str(sorted(table ^ set(PROTOCOL_NAMES))))


_check_protocols()
