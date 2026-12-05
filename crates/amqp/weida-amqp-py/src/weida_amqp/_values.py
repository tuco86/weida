"""What crosses the boundary: a message out, a delivery in, a terminus, an
outcome, and the read-only snapshots (`Windows`, `Credit`, `Negotiated`).

Every class is an immutable value of plain Python. The ones a caller builds
(`Message`, `Source`, `Target`, `TlsClient`) check their arguments where they
are written and become a C builder only for the call that needs it
(`_native`); the ones a caller reads (`Delivery`, `Outcome`, `Windows`,
`Credit`, `Negotiated`) are copied out of the library's handle when they
arrive, so holding one pins nothing of the connection.

# Sections are decoded on demand, not on arrival

A delivery arrives as octets and `payload` hands them over unchanged. The
header, properties, annotations, application properties and footer are decoded
only when Python asks (once, and the objects built are kept: `d.body() is
d.body()`), because a forwarder that never looks should not pay for the decode
and because the octets are the message's identity: Part 3's bare message MUST
NOT be modified, so the octets are what a signature is computed over.
"""

import contextlib
import datetime
import os
import uuid
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from weida_amqp import _amqp_value
from weida_amqp._convert import (
    binary,
    byte_args,
    c_string,
    integer,
    millis,
    optional_c_string,
    raw,
    seconds,
    text,
)
from weida_amqp._errors import Configuration, check
from weida_amqp._native import ffi, lib

_U16 = 0xFFFF
_U32 = 0xFFFFFFFF
_U64 = 0xFFFFFFFFFFFFFFFF
_I64_MAX = 2**63 - 1

_UNSET: Any = object()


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


def _tristate(value: Optional[bool]) -> int:
    """`None` is the ABI's none (-1): the specification gives these flags no
    default, and unset is not `False`."""
    return -1 if value is None else (1 if value else 0)


def _choice(what: str, table: Dict[str, int], value: Any) -> int:
    """The constant of a name from `table`, or `Configuration` listing the
    names (a name outside the set is refused, never defaulted)."""
    if not isinstance(value, str) or value not in table:
        names = ", ".join(table)
        raise Configuration(f"{value!r} is not {what}; the names are: {names}")
    return table[value]


def _name_of(table: Dict[str, int], value: int) -> str:
    for name, number in table.items():
        if number == value:
            return name
    return f"unknown-{value}"


def _optional_binary(name: str, value) -> Optional[bytes]:
    return None if value is None else binary(name, value)


def _strings(name: str, value: Optional[Sequence[str]]) -> Tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        raise TypeError(f"{name} is a list of str, not one str")
    items = tuple(value)
    for item in items:
        c_string(name, item)
    return items


def _listed(count, at, handle) -> List[str]:
    return [text(at, handle, index) or "" for index in range(count(handle))]


# ---------------------------------------------------------------- settle modes

SENDER_SETTLE_MODES: Dict[str, int] = {
    "unsettled": lib.WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED,
    "settled": lib.WEIDA_AMQP_SND_SETTLE_MODE_SETTLED,
    "mixed": lib.WEIDA_AMQP_SND_SETTLE_MODE_MIXED,
}
RECEIVER_SETTLE_MODES: Dict[str, int] = {
    "first": lib.WEIDA_AMQP_RCV_SETTLE_MODE_FIRST,
    "second": lib.WEIDA_AMQP_RCV_SETTLE_MODE_SECOND,
}
DURABILITIES: Dict[str, int] = {
    "none": lib.WEIDA_AMQP_DURABILITY_NONE,
    "configuration": lib.WEIDA_AMQP_DURABILITY_CONFIGURATION,
    "unsettled-state": lib.WEIDA_AMQP_DURABILITY_UNSETTLED_STATE,
}
EXPIRY_POLICIES: Dict[str, int] = {
    "link-detach": lib.WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH,
    "session-end": lib.WEIDA_AMQP_EXPIRY_POLICY_SESSION_END,
    "connection-close": lib.WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE,
    "never": lib.WEIDA_AMQP_EXPIRY_POLICY_NEVER,
}
DISTRIBUTION_MODES: Dict[str, int] = {
    "move": lib.WEIDA_AMQP_DISTRIBUTION_MODE_MOVE,
    "copy": lib.WEIDA_AMQP_DISTRIBUTION_MODE_COPY,
}
OUTCOMES: Dict[str, int] = {
    "accepted": lib.WEIDA_AMQP_OUTCOME_ACCEPTED,
    "rejected": lib.WEIDA_AMQP_OUTCOME_REJECTED,
    "released": lib.WEIDA_AMQP_OUTCOME_RELEASED,
    "modified": lib.WEIDA_AMQP_OUTCOME_MODIFIED,
}
TLS_MODES: Dict[str, int] = {
    "layered": lib.WEIDA_AMQP_TLS_MODE_LAYERED,
    "direct": lib.WEIDA_AMQP_TLS_MODE_DIRECT,
}


def sender_settle_mode(name: str) -> int:
    """The `snd-settle-mode` a name asks for."""
    if not isinstance(name, str) or name not in SENDER_SETTLE_MODES:
        raise Configuration(
            f"{name!r} is not a snd-settle-mode; Part 2 section 2.7.3 names three: unsettled, settled, mixed"
        )
    return SENDER_SETTLE_MODES[name]


def receiver_settle_mode(name: str) -> int:
    """The `rcv-settle-mode` a name asks for."""
    if not isinstance(name, str) or name not in RECEIVER_SETTLE_MODES:
        raise Configuration(f"{name!r} is not a rcv-settle-mode; Part 2 section 2.7.3 names two: first, second")
    return RECEIVER_SETTLE_MODES[name]


# ------------------------------------------------------------------------- TLS

Anchor = Union[bytes, str, "os.PathLike[str]"]


class TlsClient(_Builder):
    """The client side of TLS for a connection (`amqps`).

    `ca` is what the server's certificate must chain to: PEM certificates as
    `bytes`, or the path of a PEM file (a `str` or a path-like, read when the
    connection is made), or a list of those. `identity` is an optional client
    certificate as `(chain_pem, key_pem)` bytes, which is what SASL `EXTERNAL`
    takes its identity from. `server_name` is the name the certificate must
    carry, the host of the connection by default. `verify=False` skips the
    certificate check entirely: it exists for a test against a server with a
    throwaway certificate and for nothing else.

    Verifying with no `ca` is refused where the connection is made
    (`Configuration`), because it could only fail every handshake. Pass it as
    `connect(..., tls=TlsClient(...))`; `tls_mode` says how TLS is reached.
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
        if server_name is not None:
            c_string("server_name", server_name)
        self._fill(ca=anchors, identity=identity, server_name=server_name, verify=bool(verify))

    def _build(self):
        ptr = _made(lib.weida_amqp_tls_client_new, "weida_amqp_tls_client *")

        def settings(ptr) -> None:
            for anchor in self.ca:
                if isinstance(anchor, bytes):
                    data, length = byte_args(anchor)
                    check(lib.weida_amqp_tls_client_add_anchors_pem(ptr, data, length))
                else:
                    check(lib.weida_amqp_tls_client_add_anchors_path(ptr, c_string("ca", os.fspath(anchor))))
            if self.identity is not None:
                chain, chain_length = byte_args(self.identity[0])
                key, key_length = byte_args(self.identity[1])
                check(lib.weida_amqp_tls_client_set_identity_pem(ptr, chain, chain_length, key, key_length))
            if self.server_name is not None:
                check(lib.weida_amqp_tls_client_set_server_name(ptr, c_string("server_name", self.server_name)))
            verify = lib.WEIDA_AMQP_TLS_VERIFY_PEER if self.verify else lib.WEIDA_AMQP_TLS_VERIFY_NONE
            check(lib.weida_amqp_tls_client_set_verify(ptr, verify))

        return _configured(ptr, lib.weida_amqp_tls_client_drop, settings)

    _drop = staticmethod(lib.weida_amqp_tls_client_drop)

    def __repr__(self) -> str:
        return f"TlsClient(server_name={self.server_name!r}, verify={self.verify})"


# -------------------------------------------------------------------- termini


class _Terminus(_Builder):
    """What a `Source` and a `Target` share. Every argument that is `None` is
    left to the library's default. Read back from a peer's `attach`, every
    field has a value."""

    __slots__ = (
        "address",
        "durable",
        "expiry_policy",
        "timeout",
        "dynamic",
        "dynamic_node_properties",
        "capabilities",
    )

    _KIND = ""

    def _fill_common(
        self,
        address,
        durable,
        expiry_policy,
        timeout,
        dynamic,
        dynamic_node_properties,
        capabilities,
        **more: Any,
    ) -> None:
        if address is not None:
            c_string("address", address)
        if durable is not None:
            _choice("a terminus durability", DURABILITIES, durable)
        if expiry_policy is not None:
            _choice("an expiry policy", EXPIRY_POLICIES, expiry_policy)
        if dynamic_node_properties is not None:
            _amqp_value.encode_map("dynamic_node_properties", dynamic_node_properties)
        self._fill(
            address=address,
            durable=durable,
            expiry_policy=expiry_policy,
            timeout=None if timeout is None else integer("timeout", timeout, _U32),
            dynamic=bool(dynamic),
            dynamic_node_properties=dynamic_node_properties,
            capabilities=_strings("capabilities", capabilities),
            **more,
        )

    def _setters(self, ptr) -> None:
        kind = self._KIND
        if self.address is not None:
            check(getattr(lib, f"weida_amqp_{kind}_set_address")(ptr, c_string("address", self.address)))
        if self.durable is not None:
            check(getattr(lib, f"weida_amqp_{kind}_set_durable")(ptr, DURABILITIES[self.durable]))
        if self.expiry_policy is not None:
            check(getattr(lib, f"weida_amqp_{kind}_set_expiry_policy")(ptr, EXPIRY_POLICIES[self.expiry_policy]))
        if self.timeout is not None:
            check(getattr(lib, f"weida_amqp_{kind}_set_timeout")(ptr, self.timeout))
        if self.dynamic:
            check(getattr(lib, f"weida_amqp_{kind}_set_dynamic")(ptr, 1))
        if self.dynamic_node_properties is not None:
            data, length = byte_args(_amqp_value.encode_map("dynamic_node_properties", self.dynamic_node_properties))
            check(getattr(lib, f"weida_amqp_{kind}_set_dynamic_node_properties")(ptr, data, length))
        for capability in self.capabilities:
            check(getattr(lib, f"weida_amqp_{kind}_add_capability")(ptr, c_string("capabilities", capability)))

    @classmethod
    def _read_common(cls, ptr) -> Dict[str, Any]:
        kind = cls._KIND
        return {
            "address": text(getattr(lib, f"weida_amqp_{kind}_address"), ptr),
            "durable": _name_of(DURABILITIES, getattr(lib, f"weida_amqp_{kind}_durable")(ptr)),
            "expiry_policy": _name_of(EXPIRY_POLICIES, getattr(lib, f"weida_amqp_{kind}_expiry_policy")(ptr)),
            "timeout": getattr(lib, f"weida_amqp_{kind}_timeout")(ptr),
            "dynamic": bool(getattr(lib, f"weida_amqp_{kind}_dynamic")(ptr)),
            "dynamic_node_properties": _decoded_map(getattr(lib, f"weida_amqp_{kind}_dynamic_node_properties"), ptr),
            "capabilities": tuple(
                _listed(
                    getattr(lib, f"weida_amqp_{kind}_capability_count"),
                    getattr(lib, f"weida_amqp_{kind}_capability_at"),
                    ptr,
                )
            ),
        }

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other) and all(
            getattr(self, name) == getattr(other, name) for name in _Terminus.__slots__ + type(self).__slots__
        )

    def __hash__(self) -> int:
        return hash((type(self).__name__, self.address, self.dynamic))

    def __repr__(self) -> str:
        return f"{type(self).__name__}(address={self.address!r}, dynamic={self.dynamic})"


class Source(_Terminus):
    """The source terminus of a link: where messages come from.

    `address` names the node; `dynamic=True` asks the peer to create one and
    report its address (read from `negotiated().remote_source`).
    `durable` is `"none"`, `"configuration"` or `"unsettled-state"`;
    `expiry_policy` is `"link-detach"`, `"session-end"`, `"connection-close"`
    or `"never"`; `timeout` is the whole seconds the terminus outlives its
    expiry policy. `distribution_mode` is `"move"` or `"copy"`. `filter` is a
    dict (`str` keys are symbols), for instance a `Described` selector;
    `default_outcome` is one value (a `Described` outcome); `outcomes` lists
    the outcome symbols the source supports. The library validates and carries
    these and interprets none of them.
    """

    __slots__ = ("distribution_mode", "filter", "default_outcome", "outcomes")
    _KIND = "source"

    def __init__(
        self,
        address: Optional[str] = None,
        *,
        durable: Optional[str] = None,
        expiry_policy: Optional[str] = None,
        timeout: Optional[int] = None,
        dynamic: bool = False,
        dynamic_node_properties: Optional[dict] = None,
        distribution_mode: Optional[str] = None,
        filter: Optional[dict] = None,
        default_outcome: Any = None,
        outcomes: Optional[Sequence[str]] = None,
        capabilities: Optional[Sequence[str]] = None,
    ) -> None:
        if distribution_mode is not None:
            _choice("a distribution mode", DISTRIBUTION_MODES, distribution_mode)
        if filter is not None:
            _amqp_value.encode_map("filter", filter)
        if default_outcome is not None:
            _amqp_value.encode(default_outcome)
        self._fill_common(
            address,
            durable,
            expiry_policy,
            timeout,
            dynamic,
            dynamic_node_properties,
            capabilities,
            distribution_mode=distribution_mode,
            filter=filter,
            default_outcome=default_outcome,
            outcomes=_strings("outcomes", outcomes),
        )

    def _build(self):
        ptr = _made(lib.weida_amqp_source_new, "weida_amqp_source *")

        def settings(ptr) -> None:
            self._setters(ptr)
            if self.distribution_mode is not None:
                check(lib.weida_amqp_source_set_distribution_mode(ptr, DISTRIBUTION_MODES[self.distribution_mode]))
            if self.filter is not None:
                data, length = byte_args(_amqp_value.encode_map("filter", self.filter))
                check(lib.weida_amqp_source_set_filter(ptr, data, length))
            if self.default_outcome is not None:
                data, length = byte_args(_amqp_value.encode(self.default_outcome))
                check(lib.weida_amqp_source_set_default_outcome(ptr, data, length))
            for outcome in self.outcomes:
                check(lib.weida_amqp_source_add_outcome(ptr, c_string("outcomes", outcome)))

        return _configured(ptr, lib.weida_amqp_source_drop, settings)

    _drop = staticmethod(lib.weida_amqp_source_drop)

    @classmethod
    def _take(cls, ptr) -> "Source":
        """Copies a source handle out and drops it."""
        try:
            self = object.__new__(cls)
            mode = lib.weida_amqp_source_distribution_mode(ptr)
            default = raw(lib.weida_amqp_source_default_outcome, ptr)
            self._fill(
                **cls._read_common(ptr),
                distribution_mode=None if mode < 0 else _name_of(DISTRIBUTION_MODES, mode),
                filter=_decoded_map(lib.weida_amqp_source_filter, ptr),
                default_outcome=None if default is None else _amqp_value.decode(default),
                outcomes=tuple(_listed(lib.weida_amqp_source_outcome_count, lib.weida_amqp_source_outcome_at, ptr)),
            )
            return self
        finally:
            lib.weida_amqp_source_drop(ptr)


class Target(_Terminus):
    """The target terminus of a link: where messages go. `address`,
    `durable`, `expiry_policy`, `timeout`, `dynamic` and `capabilities` are
    those of `Source`; an anonymous target is `Target()` with no address."""

    __slots__ = ()
    _KIND = "target"

    def __init__(
        self,
        address: Optional[str] = None,
        *,
        durable: Optional[str] = None,
        expiry_policy: Optional[str] = None,
        timeout: Optional[int] = None,
        dynamic: bool = False,
        dynamic_node_properties: Optional[dict] = None,
        capabilities: Optional[Sequence[str]] = None,
    ) -> None:
        self._fill_common(address, durable, expiry_policy, timeout, dynamic, dynamic_node_properties, capabilities)

    def _build(self):
        ptr = _made(lib.weida_amqp_target_new, "weida_amqp_target *")
        return _configured(ptr, lib.weida_amqp_target_drop, self._setters)

    _drop = staticmethod(lib.weida_amqp_target_drop)

    @classmethod
    def _take(cls, ptr) -> "Target":
        try:
            self = object.__new__(cls)
            self._fill(**cls._read_common(ptr))
            return self
        finally:
            lib.weida_amqp_target_drop(ptr)


# ---------------------------------------------------------------- the message

Identifier = Union[str, int, bytes, uuid.UUID]


def _identifier(name: str, value: Any) -> Any:
    if isinstance(value, bool) or not isinstance(value, (str, int, bytes, bytearray, memoryview, uuid.UUID)):
        raise TypeError(f"{name} is a str, an int (ulong), bytes or a uuid.UUID")
    if isinstance(value, str):
        c_string(name, value)
    elif isinstance(value, int):
        integer(name, value, _U64)
    elif not isinstance(value, uuid.UUID):
        return binary(name, value)
    return value


def _timestamp(name: str, value: Any) -> int:
    """A point in time as the milliseconds since the epoch."""
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            raise ValueError(f"{name} is a datetime with a time zone")
        return round(value.timestamp() * 1000)
    return integer(name, value, _I64_MAX, -(2**63))


def _set_identifier(setters: Dict[str, Any], ptr, name: str, value: Any) -> None:
    if isinstance(value, str):
        check(setters["string"](ptr, c_string(name, value)))
    elif isinstance(value, uuid.UUID):
        check(setters["uuid"](ptr, ffi.from_buffer("uint8_t[]", value.bytes)))
    elif isinstance(value, int):
        check(setters["ulong"](ptr, value))
    else:
        data, length = byte_args(value)
        check(setters["binary"](ptr, data, length))


_ID_SETTERS = {
    which: {
        kind: getattr(lib, f"weida_amqp_message_set_{which}_{kind}") for kind in ("ulong", "uuid", "binary", "string")
    }
    for which in ("message_id", "correlation_id")
}


class Message(_Builder):
    """One message to send: the body, and the sections around it.

    `body` is bytes-like and becomes one `data` section, which is what a
    payload is. A `str` is refused unless `text=True`, which sends it as an
    `amqp-value` of a string (what every broker's own example sends): choosing
    a section for somebody else's wire format is not this library's to
    choose. `value=` sends any value `weida_amqp.encode` can spell as an
    `amqp-value` instead (`body` is then not given).

    The fields are those of the sections of Part 3 section 3.2:

    * header: `durable` (a **demand**, not a hint: a target that cannot honour
      it MUST refuse the message), `priority`, `ttl` (seconds),
      `first_acquirer`, `delivery_count`;
    * properties: `message_id` and `correlation_id` (a `str`, an `int` as
      ulong, `bytes` or a `uuid.UUID`), `user_id` (bytes), `to`, `subject`,
      `reply_to`, `content_type`, `content_encoding`, `group_id`,
      `reply_to_group_id`, `group_sequence`, and `absolute_expiry_time` and
      `creation_time` (milliseconds since the epoch, or a timezone-aware
      `datetime`);
    * `application_properties` (a dict of `str` to a simple value),
      `message_annotations`, `delivery_annotations` and `footer` (dicts,
      `str` keys as symbols).
    """

    __slots__ = (
        "body",
        "kind",
        "durable",
        "priority",
        "ttl",
        "first_acquirer",
        "delivery_count",
        "message_id",
        "correlation_id",
        "user_id",
        "to",
        "subject",
        "reply_to",
        "content_type",
        "content_encoding",
        "group_id",
        "reply_to_group_id",
        "group_sequence",
        "absolute_expiry_time",
        "creation_time",
        "application_properties",
        "message_annotations",
        "delivery_annotations",
        "footer",
    )

    def __init__(
        self,
        body=None,
        *,
        text: bool = False,
        value: Any = _UNSET,
        durable: bool = False,
        priority: Optional[int] = None,
        ttl: Optional[float] = None,
        first_acquirer: Optional[bool] = None,
        delivery_count: Optional[int] = None,
        message_id: Optional[Identifier] = None,
        correlation_id: Optional[Identifier] = None,
        user_id=None,
        to: Optional[str] = None,
        subject: Optional[str] = None,
        reply_to: Optional[str] = None,
        content_type: Optional[str] = None,
        content_encoding: Optional[str] = None,
        group_id: Optional[str] = None,
        reply_to_group_id: Optional[str] = None,
        group_sequence: Optional[int] = None,
        absolute_expiry_time: Any = None,
        creation_time: Any = None,
        application_properties: Optional[Dict[str, Any]] = None,
        message_annotations: Optional[dict] = None,
        delivery_annotations: Optional[dict] = None,
        footer: Optional[dict] = None,
    ) -> None:
        if value is not _UNSET:
            if body is not None:
                raise TypeError("a message has a body or a value, not both")
            kind, content = "value", value
            _amqp_value.encode(value)
        elif body is None:
            raise TypeError("a message needs a body: bytes, a str with text=True, or value=")
        elif text:
            if not isinstance(body, str):
                raise TypeError(f"body is a str with text=True, not {type(body).__name__}")
            c_string("body", body)
            kind, content = "text", body
        elif isinstance(body, str):
            raise TypeError("body is bytes-like, not str; text=True sends a str as an amqp-value")
        else:
            kind, content = "data", binary("body", body)
        for name, field in (
            ("to", to),
            ("subject", subject),
            ("reply_to", reply_to),
            ("content_type", content_type),
            ("content_encoding", content_encoding),
            ("group_id", group_id),
            ("reply_to_group_id", reply_to_group_id),
        ):
            if field is not None:
                c_string(name, field)
        if application_properties is not None:
            if not isinstance(application_properties, dict):
                raise TypeError("application_properties is a dict")
            for key, item in application_properties.items():
                c_string("application_properties key", key)
                _amqp_value.encode(item)
            application_properties = dict(application_properties)
        for name, section in (
            ("message_annotations", message_annotations),
            ("delivery_annotations", delivery_annotations),
            ("footer", footer),
        ):
            if section is not None:
                _amqp_value.encode_map(name, section)
        self._fill(
            body=content,
            kind=kind,
            durable=bool(durable),
            priority=None if priority is None else integer("priority", priority, 255),
            ttl=seconds("ttl", ttl),
            first_acquirer=None if first_acquirer is None else bool(first_acquirer),
            delivery_count=None if delivery_count is None else integer("delivery_count", delivery_count, _U32),
            message_id=None if message_id is None else _identifier("message_id", message_id),
            correlation_id=None if correlation_id is None else _identifier("correlation_id", correlation_id),
            user_id=_optional_binary("user_id", user_id),
            to=to,
            subject=subject,
            reply_to=reply_to,
            content_type=content_type,
            content_encoding=content_encoding,
            group_id=group_id,
            reply_to_group_id=reply_to_group_id,
            group_sequence=None if group_sequence is None else integer("group_sequence", group_sequence, _U32),
            absolute_expiry_time=None
            if absolute_expiry_time is None
            else _timestamp("absolute_expiry_time", absolute_expiry_time),
            creation_time=None if creation_time is None else _timestamp("creation_time", creation_time),
            application_properties=application_properties,
            message_annotations=message_annotations,
            delivery_annotations=delivery_annotations,
            footer=footer,
        )

    def _build(self):
        if self.kind == "data":
            data, length = byte_args(self.body)
            ptr = _made(lib.weida_amqp_message_new_data, "weida_amqp_message *", data, length)
        else:
            data, length = byte_args(_amqp_value.encode(self.body))
            ptr = _made(lib.weida_amqp_message_new_value, "weida_amqp_message *", data, length)

        def settings(ptr) -> None:
            header = (
                self.durable
                or self.priority is not None
                or self.ttl is not None
                or self.first_acquirer is not None
                or self.delivery_count is not None
            )
            if header:
                check(lib.weida_amqp_message_set_durable(ptr, _flag(self.durable)))
            if self.priority is not None:
                check(lib.weida_amqp_message_set_priority(ptr, self.priority))
            if self.ttl is not None:
                check(lib.weida_amqp_message_set_ttl_ms(ptr, millis("ttl", self.ttl)))
            if self.first_acquirer is not None:
                check(lib.weida_amqp_message_set_first_acquirer(ptr, _flag(self.first_acquirer)))
            if self.delivery_count is not None:
                check(lib.weida_amqp_message_set_delivery_count(ptr, self.delivery_count))
            for name in ("to", "subject", "reply_to", "content_type", "content_encoding", "group_id", "reply_to_group_id"):
                field = getattr(self, name)
                if field is not None:
                    check(getattr(lib, f"weida_amqp_message_set_{name}")(ptr, c_string(name, field)))
            for name in ("message_id", "correlation_id"):
                field = getattr(self, name)
                if field is not None:
                    _set_identifier(_ID_SETTERS[name], ptr, name, field)
            if self.user_id is not None:
                data, length = byte_args(self.user_id)
                check(lib.weida_amqp_message_set_user_id(ptr, data, length))
            if self.group_sequence is not None:
                check(lib.weida_amqp_message_set_group_sequence(ptr, self.group_sequence))
            if self.absolute_expiry_time is not None:
                check(lib.weida_amqp_message_set_absolute_expiry_time(ptr, self.absolute_expiry_time))
            if self.creation_time is not None:
                check(lib.weida_amqp_message_set_creation_time(ptr, self.creation_time))
            for key, item in (self.application_properties or {}).items():
                data, length = byte_args(_amqp_value.encode(item))
                check(lib.weida_amqp_message_set_property_encoded(ptr, c_string("key", key), data, length))
            for name in ("message_annotations", "delivery_annotations", "footer"):
                section = getattr(self, name)
                if section is not None:
                    data, length = byte_args(_amqp_value.encode_map(name, section))
                    check(getattr(lib, f"weida_amqp_message_set_{name}")(ptr, data, length))

        return _configured(ptr, lib.weida_amqp_message_drop, settings)

    _drop = staticmethod(lib.weida_amqp_message_drop)

    def __repr__(self) -> str:
        return f"Message({self.kind}, subject={self.subject!r})"


# ---------------------------------------------------------------- the delivery


def _identifier_of(m, which: str) -> Any:
    kind = getattr(lib, f"weida_amqp_message_{which}_kind")(m)
    if kind < 0:
        return None
    if kind == lib.WEIDA_AMQP_MESSAGE_ID_ULONG:
        out = ffi.new("uint64_t *")
        check(getattr(lib, f"weida_amqp_message_{which}_ulong")(m, out))
        return out[0]
    if kind == lib.WEIDA_AMQP_MESSAGE_ID_UUID:
        out = ffi.new("uint8_t[16]")
        check(getattr(lib, f"weida_amqp_message_{which}_uuid")(m, out))
        return bytes(ffi.buffer(out, 16))
    if kind == lib.WEIDA_AMQP_MESSAGE_ID_BINARY:
        return raw(getattr(lib, f"weida_amqp_message_{which}_binary"), m) or b""
    return text(getattr(lib, f"weida_amqp_message_{which}_string"), m) or ""


def _decoded_map(getter, m) -> Optional[dict]:
    encoded = raw(getter, m)
    return None if encoded is None else _amqp_value.decode(encoded)


class _Sections:
    """The sections of one decoded message, as Python objects."""

    __slots__ = (
        "header",
        "properties",
        "application_properties",
        "message_annotations",
        "delivery_annotations",
        "footer",
        "body",
    )

    def __init__(self, m) -> None:
        self.header = None
        if lib.weida_amqp_message_has_header(m):
            ttl = lib.weida_amqp_message_ttl_ms(m)
            self.header = {
                "durable": bool(lib.weida_amqp_message_durable(m)),
                "priority": lib.weida_amqp_message_priority(m),
                "ttl": None if ttl < 0 else ttl,
                "first_acquirer": bool(lib.weida_amqp_message_first_acquirer(m)),
                "delivery_count": lib.weida_amqp_message_delivery_count(m),
            }
        properties: Dict[str, Any] = {}
        for name in ("message_id", "correlation_id"):
            found = _identifier_of(m, name)
            if found is not None:
                properties[name] = found
        user_id = raw(lib.weida_amqp_message_user_id, m)
        if user_id is not None:
            properties["user_id"] = user_id
        for name in ("to", "subject", "reply_to", "content_type", "content_encoding", "group_id", "reply_to_group_id"):
            found = text(getattr(lib, f"weida_amqp_message_{name}"), m)
            if found is not None:
                properties[name] = found
        stamp = ffi.new("int64_t *")
        for name in ("absolute_expiry_time", "creation_time"):
            if check(getattr(lib, f"weida_amqp_message_{name}")(m, stamp)) == 1:
                properties[name] = stamp[0]
        sequence = ffi.new("uint32_t *")
        if check(lib.weida_amqp_message_group_sequence(m, sequence)) == 1:
            properties["group_sequence"] = sequence[0]
        # The library has no "section present" question for `properties`: a
        # section with no field set reads as absent.
        self.properties = properties or None
        self.application_properties = None
        if lib.weida_amqp_message_has_application_properties(m):
            self.application_properties = {}
            for index in range(lib.weida_amqp_message_property_count(m)):
                key = text(lib.weida_amqp_message_property_key, m, index) or ""
                encoded = raw(lib.weida_amqp_message_property_encoded, m, index)
                self.application_properties[key] = _amqp_value.decode(encoded or b"\x40")
        self.message_annotations = _decoded_map(lib.weida_amqp_message_message_annotations, m)
        self.delivery_annotations = _decoded_map(lib.weida_amqp_message_delivery_annotations, m)
        self.footer = _decoded_map(lib.weida_amqp_message_footer, m)
        self.body = self._body(m)

    @staticmethod
    def _body(m) -> Any:
        kind = lib.weida_amqp_message_body_kind(m)
        count = lib.weida_amqp_message_body_count(m)
        if kind == lib.WEIDA_AMQP_BODY_DATA:
            return b"".join(raw(lib.weida_amqp_message_body_data, m, index) or b"" for index in range(count))
        if kind == lib.WEIDA_AMQP_BODY_VALUE:
            return _amqp_value.decode(raw(lib.weida_amqp_message_body_encoded, m, 0) or b"\x40")
        if kind == lib.WEIDA_AMQP_BODY_SEQUENCE:
            # One entry per `amqp-sequence` section, each of which is itself a
            # list; flattening them would lose the section boundaries the
            # sender chose.
            return [_amqp_value.decode(raw(lib.weida_amqp_message_body_encoded, m, index) or b"\x45") for index in range(count)]
        return None

def decode_sections(payload: bytes) -> _Sections:
    """The sections of the message `payload` encodes (`Decode` where it does
    not decode)."""
    data, length = byte_args(payload)
    out = ffi.new("weida_amqp_message **")
    check(lib.weida_amqp_message_decode(data, length, out, ffi.NULL, ffi.NULL, ffi.NULL))
    try:
        return _Sections(out[0])
    finally:
        lib.weida_amqp_message_drop(out[0])


class Delivery(_Value):
    """One message the peer sent, however many frames it took.

    `delivery_id` is the session-scoped id a `disposition` names, and the
    number every settle call takes; `delivery_tag` is the sender's tag;
    `settled` says whether the **sender** settled as it sent (no disposition
    is expected: settling this delivery writes nothing); `handle` is this
    end's handle of the link it arrived on; `payload` is the message's octets,
    every section, exactly as they arrived.

    The sections are read through methods and decoded once, on the first one:
    `body()` is `bytes` for one or more `data` sections, the value for an
    `amqp-value`, a list for `amqp-sequence` sections and `None` for a
    message with no body section at all, which Part 3 does not permit and a
    peer may still send. The objects built are kept, so `d.body() is
    d.body()`; a dict returned is the one the next call returns.
    """

    __slots__ = (
        "delivery_id",
        "delivery_tag",
        "message_format",
        "settled",
        "handle",
        "payload",
        "_sections",
    )

    def __init__(self) -> None:
        raise TypeError("a Delivery arrives from a link; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Delivery":
        """Copies a delivery handle out and drops it."""
        try:
            self = object.__new__(cls)
            self._fill(
                delivery_id=lib.weida_amqp_delivery_id(ptr),
                delivery_tag=raw(lib.weida_amqp_delivery_tag, ptr) or b"",
                message_format=lib.weida_amqp_delivery_message_format(ptr),
                settled=bool(lib.weida_amqp_delivery_settled(ptr)),
                handle=lib.weida_amqp_delivery_handle(ptr),
                payload=raw(lib.weida_amqp_delivery_payload, ptr) or b"",
                _sections=None,
            )
            return self
        finally:
            lib.weida_amqp_delivery_drop(ptr)

    def _decoded(self) -> _Sections:
        """The sections, decoded on first use. A message that does not decode
        is not cached, so the failure is raised again on the next access."""
        if self._sections is None:
            object.__setattr__(self, "_sections", decode_sections(self.payload))
        return self._sections

    def body(self) -> Any:
        """The body, decoded."""
        return self._decoded().body

    def header(self) -> Optional[Dict[str, Any]]:
        """`header`, as a dict of the five fields (`ttl` in milliseconds as on
        the wire), or `None` without a header section."""
        return self._decoded().header

    def properties(self) -> Optional[Dict[str, Any]]:
        """`properties`, as a dict of the fields that were present."""
        return self._decoded().properties

    def application_properties(self) -> Optional[Dict[str, Any]]:
        """`application-properties`, as a dict: the section Part 3 restricts
        to simple values, which is what makes it the one an intermediary
        filters on."""
        return self._decoded().application_properties

    def message_annotations(self) -> Optional[Dict[Any, Any]]:
        """`message-annotations`: what travels with the message indefinitely."""
        return self._decoded().message_annotations

    def delivery_annotations(self) -> Optional[Dict[Any, Any]]:
        """`delivery-annotations`: one hop only, sender to receiver."""
        return self._decoded().delivery_annotations

    def footer(self) -> Optional[Dict[Any, Any]]:
        """`footer`: the values computable only once the whole bare message
        is seen."""
        return self._decoded().footer

    def __repr__(self) -> str:
        return (
            f"<Delivery id={self.delivery_id} tag={self.delivery_tag!r} "
            f"settled={self.settled} {len(self.payload)} octets>"
        )


# ------------------------------------------------------------------ the outcome


class Outcome(_Value):
    """What the peer committed to: `accepted`, `rejected`, `released` or
    `modified`, as the specification spells them. It compares equal to that
    name (`outcome == "accepted"`).

    `may_be_redelivered` answers whether the message may reach a consumer
    again (`accepted` and `rejected` end its life at this node, `released` and
    `modified` put it back); `increments_delivery_count` whether this attempt
    counts against a redelivery limit. `error` is the `(condition,
    description)` a `rejected` carried, or `None`; `delivery_failed` and
    `undeliverable_here` are the flags of a `modified`, `None` where the peer
    left them unset (unset is not `False`: it leaves the node's own policy in
    charge); `message_annotations` are the annotations a `modified` carried.
    """

    __slots__ = (
        "name",
        "may_be_redelivered",
        "increments_delivery_count",
        "error",
        "delivery_failed",
        "undeliverable_here",
        "message_annotations",
    )

    def __init__(self) -> None:
        raise TypeError("an Outcome arrives from a peer; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Outcome":
        """Copies an outcome handle out and drops it."""
        try:
            self = object.__new__(cls)
            error = None
            condition = ffi.new("weida_amqp_condition **")
            if check(lib.weida_amqp_outcome_error(ptr, condition)) == 1:
                try:
                    description = None
                    if lib.weida_amqp_condition_has_description(condition[0]):
                        description = text(lib.weida_amqp_condition_description, condition[0])
                    error = (text(lib.weida_amqp_condition_name, condition[0]) or "", description)
                finally:
                    lib.weida_amqp_condition_drop(condition[0])
            failed = lib.weida_amqp_outcome_delivery_failed(ptr)
            undeliverable = lib.weida_amqp_outcome_undeliverable_here(ptr)
            annotations = raw(lib.weida_amqp_outcome_message_annotations, ptr)
            self._fill(
                name=ffi.string(lib.weida_amqp_outcome_name(ptr)).decode(),
                may_be_redelivered=bool(lib.weida_amqp_outcome_may_be_redelivered(ptr)),
                increments_delivery_count=bool(lib.weida_amqp_outcome_increments_delivery_count(ptr)),
                error=error,
                delivery_failed=None if failed < 0 else bool(failed),
                undeliverable_here=None if undeliverable < 0 else bool(undeliverable),
                message_annotations=None if annotations is None else _amqp_value.decode(annotations),
            )
            return self
        finally:
            lib.weida_amqp_outcome_drop(ptr)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str):
            return other == self.name
        if isinstance(other, Outcome):
            return all(getattr(self, name) == getattr(other, name) for name in self.__slots__)
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.name)

    def __repr__(self) -> str:
        return f"<Outcome {self.name}>"


def build_outcome(
    name: str,
    condition: Optional[str] = None,
    description: Optional[str] = None,
    delivery_failed: Optional[bool] = None,
    undeliverable_here: Optional[bool] = None,
    message_annotations: Optional[dict] = None,
):
    """A C outcome handle of a terminal state, for a settle: the four names
    and nothing else. `received` is not an outcome, and a name outside the
    set is refused rather than defaulted, because defaulting a misspelled
    "acccepted" to `accepted` would settle a delivery the caller meant to
    reject."""
    if name == "received":
        raise Configuration(
            "`received` is not an outcome: it is the one non-terminal delivery state and describes how far a "
            "partial body got, so settling with it would be settling on a progress report"
        )
    if not isinstance(name, str) or name not in OUTCOMES:
        raise Configuration(
            f"{name!r} is not a delivery outcome; Part 3 section 3.4 names four: accepted, rejected, released, modified"
        )
    if condition is not None:
        c_string("condition", condition)
    if description is not None:
        c_string("description", description)
    ptr = _made(lib.weida_amqp_outcome_new, "weida_amqp_outcome *", OUTCOMES[name])

    def settings(ptr) -> None:
        if name == "rejected" and condition is not None:
            check(lib.weida_amqp_outcome_set_error(ptr, c_string("condition", condition), optional_c_string("description", description)))
        if name == "modified":
            check(lib.weida_amqp_outcome_set_delivery_failed(ptr, _tristate(delivery_failed)))
            check(lib.weida_amqp_outcome_set_undeliverable_here(ptr, _tristate(undeliverable_here)))
            if message_annotations is not None:
                data, length = byte_args(_amqp_value.encode_map("message_annotations", message_annotations))
                check(lib.weida_amqp_outcome_set_message_annotations(ptr, data, length))

    return _configured(ptr, lib.weida_amqp_outcome_drop, settings)


# ------------------------------------------------------------------- snapshots


class Windows(_Value):
    """The six flow-control variables of a session (Part 2 section 2.5.6).

    `remote_incoming_window` at zero is what a stalled sender is waiting for,
    however much link credit it holds; having it readable is the difference
    between diagnosing that and guessing at it.
    """

    __slots__ = (
        "next_incoming_id",
        "incoming_window",
        "next_outgoing_id",
        "outgoing_window",
        "remote_incoming_window",
        "remote_outgoing_window",
    )

    def __init__(self) -> None:
        raise TypeError("Windows are read from a session; they are not built")

    @classmethod
    def _take(cls, ptr) -> "Windows":
        try:
            self = object.__new__(cls)
            self._fill(
                **{name: getattr(lib, f"weida_amqp_windows_{name}")(ptr) for name in cls.__slots__}
            )
            return self
        finally:
            lib.weida_amqp_windows_drop(ptr)

    def as_dict(self) -> Dict[str, int]:
        """The six, so a caller can hand them straight to a logger."""
        return {name: getattr(self, name) for name in self.__slots__}

    def __repr__(self) -> str:
        return (
            f"<Windows incoming={self.incoming_window} outgoing={self.outgoing_window} "
            f"remote_incoming={self.remote_incoming_window} remote_outgoing={self.remote_outgoing_window}>"
        )


class Credit(_Value):
    """One link's credit, counted in messages: `delivery_count` is where the
    sequence has reached (an RFC 1982 serial number, not a count),
    `link_credit` how many more messages may be sent (zero is a stall, not an
    error), `available` the sender's backlog and `drain` whether the receiver
    asked the sender to drain."""

    __slots__ = ("delivery_count", "link_credit", "available", "drain")

    def __init__(self) -> None:
        raise TypeError("Credit is read from a link; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Credit":
        try:
            self = object.__new__(cls)
            self._fill(
                delivery_count=lib.weida_amqp_credit_delivery_count(ptr),
                link_credit=lib.weida_amqp_credit_link_credit(ptr),
                available=lib.weida_amqp_credit_available(ptr),
                drain=bool(lib.weida_amqp_credit_drain(ptr)),
            )
            return self
        finally:
            lib.weida_amqp_credit_drop(ptr)

    def __repr__(self) -> str:
        return (
            f"<Credit count={self.delivery_count} credit={self.link_credit} "
            f"available={self.available} drain={self.drain}>"
        )


class Negotiated(_Value):
    """What the answering `attach` reported: the settle modes actually in
    force and the termini the peer actually created, worth reading rather than
    assuming (a broker may narrow `rcv-settle-mode` from `second` to `first`,
    and a caller that did not look would believe it had a guarantee it does
    not have).

    `source_address` and `target_address` are the addresses the peer says the
    termini have, `None` where it refused to provide one (after which it MUST
    detach immediately); `remote_source` and `remote_target` are the whole
    termini (`Source`, `Target`), with durability, expiry and filters as the
    peer set them. `max_message_size` is the peer's limit, `None` for none.
    """

    __slots__ = (
        "snd_settle_mode",
        "rcv_settle_mode",
        "source_address",
        "target_address",
        "remote_source",
        "remote_target",
        "max_message_size",
        "offered_capabilities",
    )

    def __init__(self) -> None:
        raise TypeError("Negotiated is read from a link; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Negotiated":
        try:
            self = object.__new__(cls)
            source = target = None
            out = ffi.new("weida_amqp_source **")
            if check(lib.weida_amqp_negotiated_remote_source(ptr, out)) == 1:
                source = Source._take(out[0])
            out = ffi.new("weida_amqp_target **")
            if check(lib.weida_amqp_negotiated_remote_target(ptr, out)) == 1:
                target = Target._take(out[0])
            limit = lib.weida_amqp_negotiated_remote_max_message_size(ptr)
            self._fill(
                snd_settle_mode=_name_of(SENDER_SETTLE_MODES, lib.weida_amqp_negotiated_snd_settle_mode(ptr)),
                rcv_settle_mode=_name_of(RECEIVER_SETTLE_MODES, lib.weida_amqp_negotiated_rcv_settle_mode(ptr)),
                source_address=None if source is None else source.address,
                target_address=None if target is None else target.address,
                remote_source=source,
                remote_target=target,
                max_message_size=None if limit < 0 else limit,
                offered_capabilities=_listed(
                    lib.weida_amqp_negotiated_remote_offered_capability_count,
                    lib.weida_amqp_negotiated_remote_offered_capability_at,
                    ptr,
                ),
            )
            return self
        finally:
            lib.weida_amqp_negotiated_drop(ptr)

    def __repr__(self) -> str:
        return (
            f"<Negotiated snd={self.snd_settle_mode} rcv={self.rcv_settle_mode} "
            f"source={self.source_address!r} target={self.target_address!r}>"
        )
