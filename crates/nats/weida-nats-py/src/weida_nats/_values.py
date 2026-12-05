"""What crosses the boundary: a message in, the server's `INFO`, where a
connection is, a refusal, the TLS terms and a block of headers out.

Every class is an immutable value of plain Python. The ones a caller reads
(`Message`, `RemoteInfo`, `State`, `Refusal`) are copied out of the library's
handle when they arrive, so holding one pins nothing of the connection and
both surfaces hand back the *same* classes: `isinstance(message,
weida_nats.Message)` holds either way.

# Octets, not text

`Message.subject`, `reply_to` and `payload` are `bytes`, because that is what
the library keeps them as and why: the payload is opaque by definition, and a
subject is remote input that a conforming server may deliver in any encoding.
`Message.subject_str` is there for the ordinary case where it is text, and is
`None` where it is not: a decode that cannot fail is a decode that lies.

Header names and values are `str`, because the grammar is HTTP-like text and
a client compares them.
"""

import contextlib
import enum
import os
from collections.abc import Mapping
from typing import Any, Iterator, List, Optional, Sequence, Tuple, Union

from weida_nats._convert import binary, byte_args, c_string, raw, text
from weida_nats._errors import check, refusal
from weida_nats._native import ffi, lib

Pairs = Tuple[Tuple[str, str], ...]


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


def headers_of(headers) -> Pairs:
    """A header argument as `(name, value)` pairs, in order.

    Two spellings, because both are what a Python caller reaches for: a
    mapping (`{"Trace-Id": "abc"}`, whose insertion order is the order sent)
    and a sequence of pairs (`[("Link", "a"), ("Link", "b")]`, which is the
    only one of the two that can repeat a name)."""
    items = headers.items() if isinstance(headers, Mapping) else headers
    pairs: List[Tuple[str, str]] = []
    for item in items:
        try:
            name, value = item
        except (TypeError, ValueError):
            raise TypeError("headers is a mapping or a list of (name, value) pairs") from None
        c_string("header name", name)
        c_string("header value", value)
        pairs.append((name, value))
    return tuple(pairs)


@contextlib.contextmanager
def headers_native(pairs: Pairs) -> Iterator[Any]:
    """The `weida_nats_headers` block of `pairs` for one publish."""
    ptr = _made(lib.weida_nats_headers_new, "weida_nats_headers *")
    try:
        for name, value in pairs:
            check(lib.weida_nats_headers_push(ptr, c_string("header name", name), c_string("header value", value)))
        yield ptr
    finally:
        lib.weida_nats_headers_drop(ptr)


class Message(_Value):
    """One delivered message.

    `subject` is the literal subject it was published on, as octets, not the
    pattern that matched it. `sid` is the subscription this copy was delivered
    to: two subscriptions on one connection can match the same publication and
    each gets its own copy. `reply_to` is where the publisher is listening for
    a response, where there was one: the whole of request-reply's correlation.
    `payload` is exactly as long as the control line declared, may be empty
    and may hold `CRLF`.
    """

    __slots__ = ("subject", "sid", "reply_to", "payload", "_headers", "status", "is_no_responders")

    def __init__(self) -> None:
        raise TypeError("a Message arrives from a connection; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Message":
        """Copies a message handle out and drops it."""
        try:
            sid = ffi.new("uint64_t *")
            check(lib.weida_nats_message_sid(ptr, sid))
            headers = None
            block = ffi.new("weida_nats_header_block **")
            if check(lib.weida_nats_message_headers(ptr, block)) == 1:
                try:
                    headers = tuple(
                        (
                            text(lib.weida_nats_header_block_name_at, block[0], index) or "",
                            text(lib.weida_nats_header_block_value_at, block[0], index) or "",
                        )
                        for index in range(lib.weida_nats_header_block_len(block[0]))
                    )
                finally:
                    lib.weida_nats_header_block_drop(block[0])
            status = lib.weida_nats_message_status(ptr)
            self = object.__new__(cls)
            self._fill(
                subject=raw(lib.weida_nats_message_subject, ptr) or b"",
                sid=sid[0],
                reply_to=raw(lib.weida_nats_message_reply_to, ptr),
                payload=raw(lib.weida_nats_message_payload, ptr) or b"",
                _headers=headers,
                status=None if status < 0 else status,
                is_no_responders=bool(lib.weida_nats_message_is_no_responders(ptr)),
            )
            return self
        finally:
            lib.weida_nats_message_drop(ptr)

    @property
    def subject_str(self) -> Optional[str]:
        """The subject as text, or `None` where it is not UTF-8."""
        try:
            return self.subject.decode("utf-8")
        except UnicodeDecodeError:
            return None

    @property
    def headers(self) -> Optional[List[Tuple[str, str]]]:
        """The header block as `[(name, value)]`, or `None` where the message
        arrived as `MSG` rather than `HMSG`.

        A list of pairs and not a dict, for the two reasons the protocol
        gives: names may repeat with different values, and case is preserved
        between publisher and receiver. A dict would have to fold one of the
        two away. A fresh list on every access."""
        return None if self._headers is None else list(self._headers)

    def __repr__(self) -> str:
        status = "" if self.status is None else f" status={self.status}"
        return (
            f"<weida_nats.Message subject={self.subject.decode('utf-8', 'replace')!r} "
            f"sid={self.sid} payload={len(self.payload)} octets{status}>"
        )


class RemoteInfo(_Value):
    """The server's `INFO`, as the connection currently understands it: a
    snapshot, with the fields the protocol names. A later `INFO` merges into
    what the connection holds rather than replacing it, so a topology notice
    that mentions no `max_payload` does not change one."""

    __slots__ = (
        "server_id",
        "server_name",
        "version",
        "proto",
        "host",
        "port",
        "max_payload",
        "headers",
        "auth_required",
        "tls_required",
        "tls_available",
        "tls_verify",
        "nonce",
        "_connect_urls",
        "lame_duck",
    )

    def __init__(self) -> None:
        raise TypeError("a RemoteInfo is read from a connection; it is not built")

    @classmethod
    def _take(cls, ptr) -> "RemoteInfo":
        """Copies an info handle out and drops it."""
        try:
            port = ffi.new("uint64_t *")
            has_port = lib.weida_nats_info_port(ptr, port)
            self = object.__new__(cls)
            self._fill(
                server_id=text(lib.weida_nats_info_server_id, ptr),
                server_name=text(lib.weida_nats_info_server_name, ptr),
                version=text(lib.weida_nats_info_version, ptr),
                proto=lib.weida_nats_info_proto(ptr),
                host=text(lib.weida_nats_info_host, ptr),
                port=port[0] if has_port == 1 else None,
                max_payload=lib.weida_nats_info_max_payload(ptr),
                headers=bool(lib.weida_nats_info_headers(ptr)),
                auth_required=bool(lib.weida_nats_info_auth_required(ptr)),
                tls_required=bool(lib.weida_nats_info_tls_required(ptr)),
                tls_available=bool(lib.weida_nats_info_tls_available(ptr)),
                tls_verify=bool(lib.weida_nats_info_tls_verify(ptr)),
                nonce=text(lib.weida_nats_info_nonce, ptr),
                _connect_urls=tuple(
                    text(lib.weida_nats_info_connect_url_at, ptr, index) or ""
                    for index in range(lib.weida_nats_info_connect_url_count(ptr))
                ),
                lame_duck=bool(lib.weida_nats_info_lame_duck(ptr)),
            )
            return self
        finally:
            lib.weida_nats_info_drop(ptr)

    @property
    def connect_urls(self) -> List[str]:
        """"List of server urls that a client can connect to": the material a
        reconnect policy needs. This client has no such policy, because
        redialling is the caller's decision."""
        return list(self._connect_urls)

    def __repr__(self) -> str:
        lame_duck = " lame_duck" if self.lame_duck else ""
        return (
            f"<weida_nats.RemoteInfo server={self.server_name or '?'!r} "
            f"max_payload={self.max_payload} headers={self.headers}{lame_duck}>"
        )


_STATES = {
    lib.WEIDA_NATS_STATE_CONNECTED: "connected",
    lib.WEIDA_NATS_STATE_CLOSED: "closed",
    lib.WEIDA_NATS_STATE_FAILED: "failed",
}


class State(_Value):
    """Where a connection is. Three states and no fourth: NATS has no `CLOSE`
    verb, so ending a connection *is* ending the transport, and a connection
    that failed keeps the reason it failed for as long as the object lives.

    `name` is `"connected"`, `"closed"` or `"failed"`, `why` the reason of a
    failed one, and `is_usable` whether anything further can be sent."""

    __slots__ = ("name", "why")

    def __init__(self) -> None:
        raise TypeError("a State is read from a connection; it is not built")

    @classmethod
    def _take(cls, ptr) -> "State":
        """Copies a state handle out and drops it."""
        try:
            kind = lib.weida_nats_state_kind(ptr)
            self = object.__new__(cls)
            self._fill(name=_STATES[kind], why=text(lib.weida_nats_state_message, ptr))
            return self
        finally:
            lib.weida_nats_state_drop(ptr)

    @property
    def is_usable(self) -> bool:
        return self.name == "connected"

    def __repr__(self) -> str:
        if self.name == "failed":
            return f"<weida_nats.State failed: {self.why}>"
        return f"<weida_nats.State {self.name}>"


class RefusalKind(enum.IntEnum):
    """What a refused operation was refused for. `UNKNOWN` is a sentence this
    package has no name for (the library's kind is non-exhaustive)."""

    PERMISSION_VIOLATION = lib.WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION
    INVALID_SUBJECT = lib.WEIDA_NATS_REFUSAL_INVALID_SUBJECT
    SUBSCRIPTION_LIMIT = lib.WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT
    UNKNOWN = lib.WEIDA_NATS_REFUSAL_UNKNOWN

    @classmethod
    def _missing_(cls, value):
        return cls.UNKNOWN


class Refusal(_Value):
    """An `-ERR` that leaves the connection alone: a publish or subscription
    outside the user's permissions, a malformed subject, the subscription
    limit. The call that caused it returned long ago, which is why this is
    where an application learns that a publish was not accepted.

    `kind` is a `RefusalKind`, `subject` the subject the sentence names (or
    `None`) and `reason` the server's own sentence."""

    __slots__ = ("kind", "subject", "reason")

    def __init__(self) -> None:
        raise TypeError("a Refusal arrives from a connection; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Refusal":
        """Copies a refusal handle out and drops it."""
        try:
            self = object.__new__(cls)
            self._fill(
                kind=RefusalKind(lib.weida_nats_refusal_kind(ptr)),
                subject=text(lib.weida_nats_refusal_subject, ptr),
                reason=text(lib.weida_nats_refusal_reason, ptr) or "",
            )
            return self
        finally:
            lib.weida_nats_refusal_drop(ptr)

    def __repr__(self) -> str:
        return f"Refusal({self.kind.name}, subject={self.subject!r}, reason={self.reason!r})"


Anchor = Union[bytes, str, "os.PathLike[str]"]


class TlsConfig(_Builder):
    """The client side of TLS for a connection (`connect(..., tls=TlsConfig(...))`).

    `ca` is what the server's certificate must chain to: PEM certificates as
    `bytes`, or the path of a PEM file (a `str` or a path-like, read when the
    connection is started), or a list of those. `identity` is an optional
    client certificate as `(chain_pem, key_pem)` bytes, for a server whose
    `INFO` says `tls_verify`. `server_name` is the name the certificate must
    carry: this one, else the `tls_server_name` option, else the host.
    `verify=False` skips the certificate check entirely: it exists for a test
    against a server with a throwaway certificate and for nothing else.

    Handing terms over is asking for TLS whatever the server's `INFO` says
    (NATS upgrades the connection in place after it, there is no second
    port), and it completes before any ordinary traffic. Verifying with no
    `ca` is refused by the connect, `Configuration`, because it could only
    fail every handshake. Which authorities an application trusts is the
    application's decision, so none is chosen here: there is no default store.
    """

    __slots__ = ("ca", "identity", "server_name", "verify")

    def __init__(
        self,
        ca: Union[Anchor, Sequence[Anchor], None] = None,
        *,
        identity: Optional[Tuple[bytes, bytes]] = None,
        server_name: Optional[str] = None,
        verify: bool = True,
    ) -> None:
        if ca is None:
            anchors: Tuple[Anchor, ...] = ()
        elif isinstance(ca, (bytes, str, os.PathLike)):
            anchors = (ca,)
        else:
            try:
                anchors = tuple(ca)
            except TypeError:
                raise TypeError("ca is PEM bytes, a path, or a list of those") from None
        for anchor in anchors:
            if not isinstance(anchor, (bytes, str, os.PathLike)):
                raise TypeError("ca is PEM bytes, a path, or a list of those")
        if identity is not None:
            try:
                chain, key = identity
            except (TypeError, ValueError):
                raise TypeError("identity is (chain_pem, key_pem)") from None
            identity = (binary("identity chain", chain), binary("identity key", key))
        if server_name is not None:
            c_string("server_name", server_name)
        self._fill(ca=anchors, identity=identity, server_name=server_name, verify=bool(verify))

    def _build(self):
        ptr = _made(lib.weida_nats_tls_client_new, "weida_nats_tls_client *")

        def settings(ptr) -> None:
            for anchor in self.ca:
                if isinstance(anchor, bytes):
                    data, length = byte_args(anchor)
                    check(lib.weida_nats_tls_client_add_anchors_pem(ptr, data, length))
                else:
                    check(lib.weida_nats_tls_client_add_anchors_path(ptr, c_string("ca", os.fspath(anchor))))
            if self.identity is not None:
                chain, chain_length = byte_args(self.identity[0])
                key, key_length = byte_args(self.identity[1])
                check(lib.weida_nats_tls_client_set_identity_pem(ptr, chain, chain_length, key, key_length))
            if self.server_name is not None:
                check(lib.weida_nats_tls_client_set_server_name(ptr, c_string("server_name", self.server_name)))
            verify = lib.WEIDA_NATS_TLS_VERIFY_PEER if self.verify else lib.WEIDA_NATS_TLS_VERIFY_NONE
            check(lib.weida_nats_tls_client_set_verify(ptr, verify))

        return _configured(ptr, lib.weida_nats_tls_client_drop, settings)

    _drop = staticmethod(lib.weida_nats_tls_client_drop)

    def __repr__(self) -> str:
        return f"TlsConfig(server_name={self.server_name!r}, verify={self.verify})"


def matches(pattern: str, subject: str) -> bool:
    """Whether the subscription `pattern` selects `subject`, by the server's
    own rule: `*` is exactly one token and `>` one or more, last."""
    return bool(check(lib.weida_nats_subject_matches(c_string("pattern", pattern), c_string("subject", subject))))


def check_publish_subject(subject: str) -> None:
    """Raises `ValueError` where `subject` is not a subject this client will
    publish to (wildcards are for subscriptions), naming the rule it broke."""
    rc = lib.weida_nats_check_publish_subject(c_string("subject", subject))
    if rc < 0:
        raise refusal(rc)


def check_subscribe_subject(subject: str) -> None:
    """Raises `ValueError` where `subject` is not a legal subscription
    pattern, naming the rule it broke."""
    rc = lib.weida_nats_check_subscribe_subject(c_string("subject", subject))
    if rc < 0:
        raise refusal(rc)


def check_queue_group(group: str) -> None:
    """Raises `ValueError` where `group` is not a legal queue group name,
    naming the rule it broke."""
    rc = lib.weida_nats_check_queue_group(c_string("group", group))
    if rc < 0:
        raise refusal(rc)
