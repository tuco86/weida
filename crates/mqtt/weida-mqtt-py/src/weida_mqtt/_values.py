"""What crosses the boundary: a message out, a delivery in, what describes a
subscription, and everything a CONNECT declares.

Every class is an immutable value of plain Python. The ones a caller builds
(`Message`, `Subscription`, `Will`, `Tls`, `ConnectOptions`) check their
arguments where they are written and become a C builder only for the call
that needs it (`_native`); the ones a caller reads (`Delivery`, `Completion`)
are copied out of the library's handle when they arrive, so holding one pins
nothing of the connection.

# Why a delivery is a class and not a dict

A dict would need a key per property and a caller would have to remember
which keys exist. A class has attributes, so `delivery.subscription_ids`
either exists or raises `AttributeError` at the point of the typo. It also
makes the asymmetry visible: a `Message` has the fields a *publisher* sets and
a `Delivery` has the fields a *subscriber* reads, and the two lists differ: a
delivery has `dup` and `packet_id`, which nothing publishes, and a message
has `retain` as an instruction where a delivery has it as an observation.
"""

import contextlib
import os
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from weida_mqtt._convert import (
    binary,
    byte_args,
    c_string,
    integer,
    millis,
    optional_c_string,
    optional_millis,
    raw,
    seconds,
    text,
)
from weida_mqtt._errors import MqttError, check, refusal
from weida_mqtt._native import ffi, lib

Pairs = Tuple[Tuple[str, str], ...]

_U16 = 0xFFFF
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


def _qos(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("qos is an int")
    if value not in (0, 1, 2):
        raise ValueError(f"QoS is 0, 1 or 2; {value} is not one ([MQTT-3.3.1-4])")
    return value


def _pairs(name: str, value: Optional[Sequence[Tuple[str, str]]]) -> Pairs:
    """A list of `(name, value)` pairs: a list and not a dict, because the
    same name may appear more than once and order is kept ([MQTT-3.3.2-17])."""
    if value is None:
        return ()
    pairs: List[Tuple[str, str]] = []
    for item in value:
        try:
            key, val = item
        except (TypeError, ValueError):
            raise TypeError(f"{name} is a list of (name, value) pairs") from None
        c_string(name, key)
        c_string(name, val)
        pairs.append((key, val))
    return tuple(pairs)


def _optional_binary(name: str, value) -> Optional[bytes]:
    return None if value is None else binary(name, value)


def _flag(value: Any) -> int:
    return 1 if value else 0


class Message(_Builder):
    """One Application Message to publish.

    `topic` is a Topic **Name** and never a filter: `+` and `#` are refused
    when the message is published, because a name is not a pattern
    ([MQTT-3.3.2-2]). `payload` is bytes-like, empty by default; a `str` is
    refused. Durations are seconds.
    """

    __slots__ = (
        "topic",
        "payload",
        "qos",
        "retain",
        "content_type",
        "response_topic",
        "correlation_data",
        "message_expiry",
        "payload_format_utf8",
        "user_properties",
    )

    def __init__(
        self,
        topic: str,
        payload=None,
        *,
        qos: int = 0,
        retain: bool = False,
        content_type: Optional[str] = None,
        response_topic: Optional[str] = None,
        correlation_data=None,
        message_expiry: Optional[float] = None,
        payload_format_utf8: bool = False,
        user_properties: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> None:
        c_string("topic", topic)
        if content_type is not None:
            c_string("content_type", content_type)
        if response_topic is not None:
            c_string("response_topic", response_topic)
        self._fill(
            topic=topic,
            payload=b"" if payload is None else binary("payload", payload),
            qos=_qos(qos),
            retain=bool(retain),
            content_type=content_type,
            response_topic=response_topic,
            correlation_data=_optional_binary("correlation_data", correlation_data),
            message_expiry=seconds("message_expiry", message_expiry),
            payload_format_utf8=bool(payload_format_utf8),
            user_properties=_pairs("user_properties", user_properties),
        )

    @staticmethod
    def delete_retained(topic: str, *, qos: int = 0) -> "Message":
        """The delete of a topic's retained message: RETAIN 1 and an empty
        payload. "A PUBLISH with RETAIN 1 and a zero-byte payload removes the
        retained message for that topic, is delivered to current subscribers
        as a normal message, and is itself **not stored**" ([MQTT-3.3.1-6]).
        A constructor rather than a recipe, because `Message(topic, b"",
        retain=True)` reads like an oversight and this reads like the delete
        it is."""
        return Message(topic, b"", qos=qos, retain=True)

    def _build(self):
        topic = c_string("topic", self.topic)
        data, length = byte_args(self.payload)
        ptr = _made(lib.weida_mqtt_message_new, "weida_mqtt_message *", topic, data, length)

        def settings(ptr) -> None:
            check(lib.weida_mqtt_message_set_qos(ptr, self.qos))
            check(lib.weida_mqtt_message_set_retain(ptr, _flag(self.retain)))
            if self.payload_format_utf8:
                check(lib.weida_mqtt_message_set_payload_format(ptr, lib.WEIDA_MQTT_PAYLOAD_FORMAT_UTF8))
            check(lib.weida_mqtt_message_set_message_expiry_ms(ptr, optional_millis("message_expiry", self.message_expiry)))
            check(lib.weida_mqtt_message_set_content_type(ptr, optional_c_string("content_type", self.content_type)))
            check(lib.weida_mqtt_message_set_response_topic(ptr, optional_c_string("response_topic", self.response_topic)))
            if self.correlation_data is not None:
                data, length = byte_args(self.correlation_data)
                check(lib.weida_mqtt_message_set_correlation_data(ptr, data, length))
            for key, value in self.user_properties:
                check(lib.weida_mqtt_message_add_user_property(ptr, c_string("key", key), c_string("value", value)))

        return _configured(ptr, lib.weida_mqtt_message_drop, settings)

    _drop = staticmethod(lib.weida_mqtt_message_drop)

    def __repr__(self) -> str:
        return f"Message(topic={self.topic!r}, {len(self.payload)} bytes, qos={self.qos}, retain={self.retain})"


class Delivery(_Value):
    """One Application Message the server delivered.

    `topic` is always the Topic Name: a Topic Alias is resolved before a
    delivery reaches here, so it is never empty and never a number.
    """

    __slots__ = (
        "topic",
        "payload",
        "qos",
        "retain",
        "dup",
        "packet_id",
        "_subscription_ids",
        "_properties",
        "_origins",
    )

    def __init__(self) -> None:
        raise TypeError("a Delivery arrives from a connection; it is not built")

    @classmethod
    def _take(cls, ptr) -> "Delivery":
        """Copies a delivery handle out and drops it."""
        try:
            packet_id = ffi.new("uint16_t *")
            has_packet_id = lib.weida_mqtt_delivery_packet_id(ptr, packet_id)
            format_ = ffi.new("int *")
            has_format = lib.weida_mqtt_delivery_payload_format(ptr, format_)
            expiry = ffi.new("uint64_t *")
            has_expiry = lib.weida_mqtt_delivery_message_expiry_us(ptr, expiry)
            subscription_ids = [
                lib.weida_mqtt_delivery_subscription_identifier(ptr, index)
                for index in range(lib.weida_mqtt_delivery_subscription_identifier_count(ptr))
            ]
            properties = {
                "payload_format_utf8": has_format == 1 and format_[0] == lib.WEIDA_MQTT_PAYLOAD_FORMAT_UTF8,
                "message_expiry": expiry[0] // 1_000_000 if has_expiry == 1 else None,
                "content_type": text(lib.weida_mqtt_delivery_content_type, ptr),
                "response_topic": text(lib.weida_mqtt_delivery_response_topic, ptr),
                "correlation_data": raw(lib.weida_mqtt_delivery_correlation_data, ptr),
                "user_properties": tuple(
                    (
                        text(lib.weida_mqtt_delivery_user_property_key, ptr, index),
                        text(lib.weida_mqtt_delivery_user_property_value, ptr, index),
                    )
                    for index in range(lib.weida_mqtt_delivery_user_property_count(ptr))
                ),
                "subscription_ids": tuple(subscription_ids),
                # Whether the two lists above are all of what the PUBLISH
                # carried: past the library's per-delivery ceilings the first
                # are kept and this says so.
                "truncated": bool(lib.weida_mqtt_delivery_truncated(ptr)),
            }
            self = object.__new__(cls)
            self._fill(
                topic=text(lib.weida_mqtt_delivery_topic, ptr) or "",
                payload=raw(lib.weida_mqtt_delivery_payload, ptr) or b"",
                qos=lib.weida_mqtt_delivery_qos(ptr),
                retain=bool(lib.weida_mqtt_delivery_retain(ptr)),
                dup=bool(lib.weida_mqtt_delivery_dup(ptr)),
                packet_id=packet_id[0] if has_packet_id == 1 else None,
                _subscription_ids=tuple(subscription_ids),
                _properties=properties,
                _origins=(
                    _ORIGINS[lib.weida_mqtt_delivery_origin(ptr, 0)],
                    _ORIGINS[lib.weida_mqtt_delivery_origin(ptr, 1)],
                ),
            )
            return self
        finally:
            lib.weida_mqtt_delivery_drop(ptr)

    @property
    def subscription_ids(self) -> List[int]:
        """The Subscription Identifiers this delivery was caused by
        ([MQTT-3.3.4-4]). More than one is legal: overlapping subscriptions
        of one client may each contribute. Empty where the server sent none,
        which is what a server declaring `Subscription Identifiers Available`
        0 does; against such a server the answer is to match the topic
        against the filters this client subscribed with."""
        return list(self._subscription_ids)

    def origin(self, retain_as_published: bool = False) -> str:
        """Where this delivery came from, as far as the protocol can say:
        `"retained"`, `"live"`, or `"unknowable"`.

        `retain_as_published` is the option of the subscription that matched.
        Under 0, the default, the server sets RETAIN only on a message sent
        because a subscription was made ([MQTT-3.3.1-8]) and clears it on every
        forwarded live message ([MQTT-3.3.1-12]), so the flag *is* the answer.
        Under 1 the flag is the publisher's ([MQTT-3.3.1-13]) and a cached
        copy is indistinguishable from a live one: a loss of the protocol,
        named rather than guessed at.
        """
        return self._origins[1 if retain_as_published else 0]

    @property
    def properties(self) -> Dict[str, Any]:
        """Every property the PUBLISH carried, as a dict of eight keys:
        `payload_format_utf8`, `message_expiry` (seconds), `content_type`,
        `response_topic`, `correlation_data`, `user_properties` (pairs, in
        order), `subscription_ids` and `truncated`."""
        properties = dict(self._properties)
        properties["user_properties"] = list(properties["user_properties"])
        properties["subscription_ids"] = list(properties["subscription_ids"])
        return properties

    def __repr__(self) -> str:
        return (
            f"Delivery(topic={self.topic!r}, {len(self.payload)} bytes, qos={self.qos}, "
            f"retain={self.retain}, subscription_ids={self.subscription_ids})"
        )


_ORIGINS = {
    lib.WEIDA_MQTT_ORIGIN_RETAINED: "retained",
    lib.WEIDA_MQTT_ORIGIN_LIVE: "live",
    lib.WEIDA_MQTT_ORIGIN_UNKNOWABLE: "unknowable",
}


class Subscription(_Builder):
    """One Topic Filter and its options (3.8.3.1).

    `retain_handling` is 0 (send retained messages at subscribe), 1 (only if
    the subscription did not already exist) or 2 (never). **3 is not a
    value**: "it is a Protocol Error to send a Retain Handling of 3", so it is
    refused here rather than on the wire.
    """

    __slots__ = ("filter", "qos", "no_local", "retain_as_published", "retain_handling")

    def __init__(
        self,
        filter: str,
        qos: int = 0,
        *,
        no_local: bool = False,
        retain_as_published: bool = False,
        retain_handling: int = 0,
    ) -> None:
        c_string("filter", filter)
        if isinstance(retain_handling, bool) or not isinstance(retain_handling, int):
            raise TypeError("retain_handling is an int")
        if retain_handling == 3:
            raise ValueError(
                "Retain Handling 3 is a Protocol Error to send (3.8.3.1); the values are 0, 1 and 2"
            )
        if retain_handling not in (0, 1, 2):
            raise ValueError(f"Retain Handling is 0, 1 or 2; {retain_handling} is not one (3.8.3.1)")
        self._fill(
            filter=filter,
            qos=_qos(qos),
            no_local=bool(no_local),
            retain_as_published=bool(retain_as_published),
            retain_handling=retain_handling,
        )

    @property
    def shared(self) -> bool:
        """Whether this is a Shared Subscription (`$share/{ShareName}/{filter}`)."""
        with self._native() as ptr:
            return bool(lib.weida_mqtt_subscription_is_shared(ptr))

    def _build(self):
        ptr = _made(lib.weida_mqtt_subscription_new, "weida_mqtt_subscription *", c_string("filter", self.filter), self.qos)

        def settings(ptr) -> None:
            check(lib.weida_mqtt_subscription_set_no_local(ptr, _flag(self.no_local)))
            check(lib.weida_mqtt_subscription_set_retain_as_published(ptr, _flag(self.retain_as_published)))
            check(lib.weida_mqtt_subscription_set_retain_handling(ptr, self.retain_handling))

        return _configured(ptr, lib.weida_mqtt_subscription_drop, settings)

    _drop = staticmethod(lib.weida_mqtt_subscription_drop)

    def __repr__(self) -> str:
        return (
            f"Subscription(filter={self.filter!r}, qos={self.qos}, no_local={self.no_local}, "
            f"retain_as_published={self.retain_as_published}, retain_handling={self.retain_handling})"
        )


_KINDS = {
    lib.WEIDA_MQTT_COMPLETION_SENT: "sent",
    lib.WEIDA_MQTT_COMPLETION_ACKNOWLEDGED: "acknowledged",
    lib.WEIDA_MQTT_COMPLETION_COMPLETE: "complete",
    lib.WEIDA_MQTT_COMPLETION_REFUSED: "refused",
}


class Completion(_Value):
    """What a publish's hop certified, and nothing more.

    The kinds are not interchangeable and the type says so, because
    "published" means different things at the three QoS levels and none of
    them means durability or delivery to a subscriber: `"sent"` at QoS 0 (the
    bytes left this process), `"acknowledged"` on a PUBACK, `"complete"` on a
    PUBCOMP and `"refused"` on a PUBREC of 0x80 or above. `reason_code` is the
    acknowledgement's, `None` at QoS 0 where there is none.
    """

    __slots__ = ("kind", "reason_code")

    def __init__(self, kind: str, reason_code: Optional[int] = None) -> None:
        if kind not in _KINDS.values():
            raise ValueError(f"a completion is one of {', '.join(_KINDS.values())}, not {kind!r}")
        self._fill(kind=kind, reason_code=reason_code)

    @classmethod
    def _of(cls, kind: int, reason: int) -> "Completion":
        """From the C ABI's kind and reason code (-1 for none)."""
        return cls(_KINDS[kind], None if reason < 0 else reason)

    @property
    def accepted(self) -> bool:
        """Whether the hop accepted the message. A `"refused"` completion is
        **not** a failure of the call: the exchange ended the way the protocol
        says it should and the message "MUST NOT be retransmitted"
        ([MQTT-4.4.0-2]), so it is returned rather than raised and this is
        how a caller asks."""
        return self.kind != "refused"

    def __repr__(self) -> str:
        if self.reason_code is None:
            return f"Completion({self.kind})"
        return f"Completion({self.kind}, 0x{self.reason_code:02X})"


class Will(_Builder):
    """The message the server publishes when a connection ends abnormally
    (3.1.2.5).

    It is declared in CONNECT and kept by the server, which is why it is
    configuration rather than a call: a client cannot publish its own Will
    except by asking for it in the DISCONNECT. `delay` is the Will Delay
    Interval in seconds: the server publishes the Will after it or at session
    end, whichever is first, and MUST NOT publish it at all if a new
    connection to that session arrives first ([MQTT-3.1.3-9]); `None` means
    immediately.
    """

    __slots__ = (
        "topic",
        "payload",
        "qos",
        "retain",
        "delay",
        "message_expiry",
        "content_type",
        "response_topic",
        "correlation_data",
    )

    def __init__(
        self,
        topic: str,
        payload=None,
        *,
        qos: int = 0,
        retain: bool = False,
        delay: Optional[float] = None,
        message_expiry: Optional[float] = None,
        content_type: Optional[str] = None,
        response_topic: Optional[str] = None,
        correlation_data=None,
    ) -> None:
        c_string("topic", topic)
        if content_type is not None:
            c_string("content_type", content_type)
        if response_topic is not None:
            c_string("response_topic", response_topic)
        self._fill(
            topic=topic,
            payload=b"" if payload is None else binary("payload", payload),
            qos=_qos(qos),
            retain=bool(retain),
            delay=seconds("delay", delay),
            message_expiry=seconds("message_expiry", message_expiry),
            content_type=content_type,
            response_topic=response_topic,
            correlation_data=_optional_binary("correlation_data", correlation_data),
        )

    def _build(self):
        ptr = _made(lib.weida_mqtt_will_new, "weida_mqtt_will *")

        def settings(ptr) -> None:
            check(lib.weida_mqtt_will_set_topic(ptr, c_string("topic", self.topic)))
            data, length = byte_args(self.payload)
            check(lib.weida_mqtt_will_set_payload(ptr, data, length))
            check(lib.weida_mqtt_will_set_qos(ptr, self.qos))
            check(lib.weida_mqtt_will_set_retain(ptr, _flag(self.retain)))
            check(lib.weida_mqtt_will_set_delay_ms(ptr, optional_millis("delay", self.delay)))
            check(lib.weida_mqtt_will_set_message_expiry_ms(ptr, optional_millis("message_expiry", self.message_expiry)))
            check(lib.weida_mqtt_will_set_content_type(ptr, optional_c_string("content_type", self.content_type)))
            check(lib.weida_mqtt_will_set_response_topic(ptr, optional_c_string("response_topic", self.response_topic)))
            if self.correlation_data is not None:
                data, length = byte_args(self.correlation_data)
                check(lib.weida_mqtt_will_set_correlation_data(ptr, data, length))

        return _configured(ptr, lib.weida_mqtt_will_drop, settings)

    _drop = staticmethod(lib.weida_mqtt_will_drop)

    def __repr__(self) -> str:
        return f"Will(topic={self.topic!r}, {len(self.payload)} bytes, qos={self.qos}, retain={self.retain})"


Anchor = Union[bytes, str, "os.PathLike[str]"]


class Tls(_Builder):
    """The client side of TLS for a connection (`mqtts`).

    `ca` is what the server's certificate must chain to: PEM certificates as
    `bytes`, or the path of a PEM file (a `str` or a path-like, read when the
    options are built, which is at construction), or a list of those.
    `identity` is an optional client certificate as `(chain_pem, key_pem)`
    bytes. `server_name` is the name the certificate must carry, the host of
    the address by default. `verify=False` skips the certificate check
    entirely: it exists for a test against a broker with a throwaway
    certificate and for nothing else.

    Verifying with no `ca` is refused where the options are built, because it
    could only fail every handshake. The handshake completes before the
    CONNECT is written, so `Client.is_encrypted` is `True` for such a
    connection.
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
        ptr = _made(lib.weida_mqtt_tls_client_new, "weida_mqtt_tls_client *")

        def settings(ptr) -> None:
            for anchor in self.ca:
                if isinstance(anchor, bytes):
                    data, length = byte_args(anchor)
                    check(lib.weida_mqtt_tls_client_add_anchors_pem(ptr, data, length))
                else:
                    check(lib.weida_mqtt_tls_client_add_anchors_path(ptr, c_string("ca", os.fspath(anchor))))
            if self.identity is not None:
                chain, chain_length = byte_args(self.identity[0])
                key, key_length = byte_args(self.identity[1])
                check(lib.weida_mqtt_tls_client_set_identity_pem(ptr, chain, chain_length, key, key_length))
            if self.server_name is not None:
                check(lib.weida_mqtt_tls_client_set_server_name(ptr, c_string("server_name", self.server_name)))
            verify = lib.WEIDA_MQTT_TLS_VERIFY_PEER if self.verify else lib.WEIDA_MQTT_TLS_VERIFY_NONE
            check(lib.weida_mqtt_tls_client_set_verify(ptr, verify))

        return _configured(ptr, lib.weida_mqtt_tls_client_drop, settings)

    _drop = staticmethod(lib.weida_mqtt_tls_client_drop)

    def __repr__(self) -> str:
        return f"Tls(server_name={self.server_name!r}, verify={self.verify})"


class ConnectOptions(_Builder):
    """Everything a CONNECT declares.

    A zero-length `client_id` asks the server to assign one and return it as
    the Assigned Client Identifier ([MQTT-3.1.3-6]), readable afterwards as
    `Client.client_id`. `keep_alive` is seconds, and 0 disables the mechanism
    entirely (3.1.2.10), and with it the server's liveness detection, which is
    why it is worth saying rather than defaulting to quietly. `receive_maximum`
    is what the **server** may have in flight toward this client; it is a
    different number from what the server declares for itself, which is a
    ceiling on this client's publishes and not configurable here.

    Every refusal happens **at construction**: the library validates the
    options and a `ValueError` at the line that built them names the option.
    """

    __slots__ = (
        "client_id",
        "clean_start",
        "keep_alive",
        "session_expiry",
        "user_name",
        "password",
        "will",
        "user_properties",
        "receive_maximum",
        "maximum_packet_size",
        "topic_alias_maximum",
        "max_subscription_ids",
        "incoming_queue",
        "connect_timeout",
        "ping_timeout",
        "request_response_information",
        "request_problem_information",
        "authentication_method",
        "authentication_data",
        "tls",
    )

    def __init__(
        self,
        client_id: str = "",
        *,
        clean_start: bool = True,
        keep_alive: float = 60.0,
        session_expiry: Optional[float] = None,
        user_name: Optional[str] = None,
        password=None,
        will: Optional[Will] = None,
        user_properties: Optional[Sequence[Tuple[str, str]]] = None,
        receive_maximum: Optional[int] = None,
        maximum_packet_size: Optional[int] = None,
        topic_alias_maximum: Optional[int] = None,
        max_subscription_ids: Optional[int] = None,
        incoming_queue: Optional[int] = None,
        connect_timeout: Optional[float] = None,
        ping_timeout: Optional[float] = None,
        request_response_information: bool = False,
        request_problem_information: bool = True,
        authentication_method: Optional[str] = None,
        authentication_data=None,
        tls: Optional[Tls] = None,
    ) -> None:
        c_string("client_id", client_id)
        if user_name is not None:
            c_string("user_name", user_name)
        if authentication_method is not None:
            c_string("authentication_method", authentication_method)
        if will is not None and not isinstance(will, Will):
            raise TypeError("will is a weida_mqtt.Will")
        if tls is not None and not isinstance(tls, Tls):
            raise TypeError("tls is a weida_mqtt.Tls")
        self._fill(
            client_id=client_id,
            clean_start=bool(clean_start),
            keep_alive=seconds("keep_alive", keep_alive),
            session_expiry=seconds("session_expiry", session_expiry),
            user_name=user_name,
            password=_optional_binary("password", password),
            will=will,
            user_properties=_pairs("user_properties", user_properties),
            receive_maximum=None if receive_maximum is None else integer("receive_maximum", receive_maximum, _U16),
            maximum_packet_size=None
            if maximum_packet_size is None
            else integer("maximum_packet_size", maximum_packet_size, _U32),
            topic_alias_maximum=None
            if topic_alias_maximum is None
            else integer("topic_alias_maximum", topic_alias_maximum, _U16),
            max_subscription_ids=None
            if max_subscription_ids is None
            else integer("max_subscription_ids", max_subscription_ids, _U64),
            incoming_queue=None if incoming_queue is None else integer("incoming_queue", incoming_queue, _U64),
            connect_timeout=seconds("connect_timeout", connect_timeout),
            ping_timeout=seconds("ping_timeout", ping_timeout),
            request_response_information=bool(request_response_information),
            request_problem_information=bool(request_problem_information),
            authentication_method=authentication_method,
            authentication_data=_optional_binary("authentication_data", authentication_data),
            tls=tls,
        )
        # Refused here rather than on the wire: building the C options runs
        # every setter (the TLS terms included) and validating them runs the
        # library's own checks, whose refusals are a `ValueError` naming the
        # option.
        try:
            with self._native() as ptr:
                check(lib.weida_mqtt_connect_options_validate(ptr))
        except MqttError as refused:
            raise ValueError(refused.cause) from None

    def _limits(self):
        """The `Limits` of these options as a C handle the caller drops."""
        ptr = _made(lib.weida_mqtt_limits_new, "weida_mqtt_limits *")

        def settings(ptr) -> None:
            for value, setter in (
                (self.receive_maximum, lib.weida_mqtt_limits_set_receive_maximum),
                (self.maximum_packet_size, lib.weida_mqtt_limits_set_maximum_packet_size),
                (self.topic_alias_maximum, lib.weida_mqtt_limits_set_topic_alias_maximum),
                (self.max_subscription_ids, lib.weida_mqtt_limits_set_max_subscription_identifiers),
                (self.incoming_queue, lib.weida_mqtt_limits_set_incoming_queue),
            ):
                if value is not None:
                    check(setter(ptr, value))

        return _configured(ptr, lib.weida_mqtt_limits_drop, settings)

    def _build(self):
        ptr = _made(lib.weida_mqtt_connect_options_new, "weida_mqtt_connect_options *", c_string("client_id", self.client_id))

        def settings(ptr) -> None:
            check(lib.weida_mqtt_connect_options_set_clean_start(ptr, _flag(self.clean_start)))
            check(lib.weida_mqtt_connect_options_set_keep_alive_ms(ptr, millis("keep_alive", self.keep_alive)))
            check(lib.weida_mqtt_connect_options_set_session_expiry_ms(ptr, optional_millis("session_expiry", self.session_expiry)))
            check(lib.weida_mqtt_connect_options_set_request_response_information(ptr, _flag(self.request_response_information)))
            check(lib.weida_mqtt_connect_options_set_request_problem_information(ptr, _flag(self.request_problem_information)))
            check(lib.weida_mqtt_connect_options_set_user_name(ptr, optional_c_string("user_name", self.user_name)))
            if self.password is not None:
                data, length = byte_args(self.password)
                check(lib.weida_mqtt_connect_options_set_password(ptr, data, length))
            check(lib.weida_mqtt_connect_options_set_authentication_method(ptr, optional_c_string("authentication_method", self.authentication_method)))
            if self.authentication_data is not None:
                data, length = byte_args(self.authentication_data)
                check(lib.weida_mqtt_connect_options_set_authentication_data(ptr, data, length))
            for key, value in self.user_properties:
                check(lib.weida_mqtt_connect_options_add_user_property(ptr, c_string("key", key), c_string("value", value)))
            if self.will is not None:
                with self.will._native() as will:
                    check(lib.weida_mqtt_connect_options_set_will(ptr, will))
            if self.tls is not None:
                with self.tls._native() as tls:
                    check(lib.weida_mqtt_connect_options_set_tls(ptr, tls))
            limits = self._limits()
            try:
                check(lib.weida_mqtt_connect_options_set_limits(ptr, limits))
            finally:
                lib.weida_mqtt_limits_drop(limits)
            if self.connect_timeout is not None:
                check(lib.weida_mqtt_connect_options_set_connect_timeout_ms(ptr, millis("connect_timeout", self.connect_timeout)))
            check(lib.weida_mqtt_connect_options_set_ping_timeout_ms(ptr, optional_millis("ping_timeout", self.ping_timeout)))

        return _configured(ptr, lib.weida_mqtt_connect_options_drop, settings)

    _drop = staticmethod(lib.weida_mqtt_connect_options_drop)

    def __repr__(self) -> str:
        return f"ConnectOptions(client_id={self.client_id!r}, clean_start={self.clean_start}, keep_alive={self.keep_alive})"


def matches(filter: str, topic: str) -> bool:
    """Whether `filter` selects `topic`, by MQTT's own rules.

    `+` matches exactly one level and `#` matches the parent level and every
    level below it, so `sport/#` matches bare `sport`; a filter beginning with
    a wildcard never matches a `$`-prefixed topic ([MQTT-4.7.2-1]); and
    neither `$share` nor a ShareName is considered.

    Matching is the *server's* job, so this exists for the one case a client
    needs it: telling which of its own filters caused a delivery where the
    server declared `Subscription Identifiers Available` 0.
    """
    return bool(check(lib.weida_mqtt_matches(c_string("filter", filter), c_string("topic", topic))))


def check_topic_filter(filter: str) -> None:
    """Raises `ValueError` where `filter` is not a legal Topic Filter, naming
    the rule it broke.

    The whole grammar of 4.7.1: at least one character, at most 65,535 bytes,
    `+` occupying a whole level, `#` last and alone in its level, and a
    `$share/` prefix split off first so the rules apply to the filter and not
    to the ShareName.
    """
    rc = lib.weida_mqtt_check_topic_filter(c_string("filter", filter))
    if rc < 0:
        raise refusal(rc)


def check_topic_name(topic: str) -> None:
    """Raises `ValueError` where `topic` is not a legal Topic Name.

    A name is not a pattern: `+` and `#` are refused ([MQTT-3.3.2-2]), and a
    zero-length name is legal only with an established Topic Alias (3.3.2.1),
    which is not something a caller of this function has.
    """
    rc = lib.weida_mqtt_check_topic_name(c_string("topic", topic), 0)
    if rc < 0:
        raise refusal(rc)
