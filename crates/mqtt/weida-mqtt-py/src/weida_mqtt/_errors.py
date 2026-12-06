"""MQTT's reason codes, as exception classes.

Every acknowledgement in 5.0 carries a reason code, which is the protocol's
largest single improvement over 3.1.1: a client learns why a server objected
instead of watching it close the socket. A binding that folded them into one
exception would throw that away, so each code is its own class:

    Exception
     └── MqttError                  `except MqttError` catches all
          ├── NotAuthorized         one class per reason-code name
          ├── QosNotSupported
          ├── NotConnected          and per failure that has no code
          └── ...

and every instance carries `errno` (the class name), `cause` (why, the
library's own text), `reason_code` (the byte, or `None` where the failure has
none) and `condition` (the rule or wait that failed, when the library names
one). The byte is what a caller logs and the class is what a caller branches
on, which is why both are there.

One class per *name*, not per packet: `NotAuthorized` is 0x87 in CONNACK,
PUBACK, SUBACK, UNSUBACK and DISCONNECT alike, so `except NotAuthorized`
catches it wherever it arrived. A name is a name, not a packet: `ProtocolError`
is 0x82 once, though it is both a CONNACK and a DISCONNECT code.

The library reports a failure as a negative code (`WEIDA_MQTT_E*`) plus a
record on the calling thread; for the codes that carry a reason byte
(refused connect, server DISCONNECT, a refused feature, a protocol failure)
`class_of` picks the class from the pair. The classes are derived from the
`WEIDA_MQTT_CONNECT_*` and `WEIDA_MQTT_DISCONNECT_*` constants of the header
at import, so a code the library adds that has no class here fails the import
instead of arriving as the base class.
"""

from typing import Dict, Optional, Type

from weida_mqtt._native import ffi, lib

AGAIN = -lib.WEIDA_MQTT_EAGAIN
INTERRUPTED = -lib.WEIDA_MQTT_EINTR

# The codes of the library's own failures are 1..19; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_MQTT_EAGAIN


class MqttError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text,
    `reason_code` the MQTT reason code byte (`None` where MQTT gives the
    failure none) and `condition` the rule or wait that failed, if named."""

    errno: str = "MqttError"
    reason_code: Optional[int] = None
    condition: Optional[str] = None
    os_errno: Optional[int] = None

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


class AdministrativeAction(MqttError):
    """0x98: the server was told to close the connection."""

    reason_code = 0x98


class BadAuthenticationMethod(MqttError):
    """0x8C: the Authentication Method is not supported."""

    reason_code = 0x8C


class BadUserNameOrPassword(MqttError):
    """0x86: the User Name or Password is not accepted."""

    reason_code = 0x86


class Banned(MqttError):
    """0x8A: the client is banned."""

    reason_code = 0x8A


class ClientIdentifierNotValid(MqttError):
    """0x85: the Client Identifier is not allowed."""

    reason_code = 0x85


class ConnectionRateExceeded(MqttError):
    """0x9F: the connection rate limit was exceeded."""

    reason_code = 0x9F


class DisconnectWithWillMessage(MqttError):
    """0x04: a DISCONNECT that asks for the Will to be published."""

    reason_code = 0x04


class ImplementationSpecificError(MqttError):
    """0x83: the server refused for a reason of its own."""

    reason_code = 0x83


class KeepAliveTimeout(MqttError):
    """0x8D: no packet arrived within one and a half Keep Alive intervals."""

    reason_code = 0x8D


class MalformedPacket(MqttError):
    """0x81: a packet could not be parsed."""

    reason_code = 0x81


class MaximumConnectTime(MqttError):
    """0xA0: the connection exceeded the server's maximum connect time."""

    reason_code = 0xA0


class MessageRateTooHigh(MqttError):
    """0x96: the client publishes faster than the server allows."""

    reason_code = 0x96


class NormalDisconnection(MqttError):
    """0x00: an orderly DISCONNECT."""

    reason_code = 0x00


class NotAuthorized(MqttError):
    """0x87: the client may not do what it asked."""

    reason_code = 0x87


class PacketTooLarge(MqttError):
    """0x95: a packet exceeds the maximum packet size."""

    reason_code = 0x95


class PayloadFormatInvalid(MqttError):
    """0x99: a payload does not match its Payload Format Indicator."""

    reason_code = 0x99


class ProtocolError(MqttError):
    """0x82: a packet parsed and said something illegal."""

    reason_code = 0x82


class QosNotSupported(MqttError):
    """0x9B: the server does not support the requested QoS."""

    reason_code = 0x9B


class QuotaExceeded(MqttError):
    """0x97: an implementation or administrative limit was exceeded."""

    reason_code = 0x97


class ReceiveMaximumExceeded(MqttError):
    """0x93: more unacknowledged messages than the Receive Maximum."""

    reason_code = 0x93


class RetainNotSupported(MqttError):
    """0x9A: the server does not support retained messages."""

    reason_code = 0x9A


class ServerBusy(MqttError):
    """0x89: the server is busy."""

    reason_code = 0x89


class ServerMoved(MqttError):
    """0x9D: the client should use another server permanently."""

    reason_code = 0x9D


class ServerShuttingDown(MqttError):
    """0x8B: the server is shutting down."""

    reason_code = 0x8B


class ServerUnavailable(MqttError):
    """0x88: the server is not available."""

    reason_code = 0x88


class SessionTakenOver(MqttError):
    """0x8E: another connection with the same Client Identifier took over."""

    reason_code = 0x8E


class SharedSubscriptionsNotSupported(MqttError):
    """0x9E: the server does not support shared subscriptions."""

    reason_code = 0x9E


class SubscriptionIdentifiersNotSupported(MqttError):
    """0xA1: the server does not support subscription identifiers."""

    reason_code = 0xA1


class Success(MqttError):
    """0x00: a CONNACK that accepted the connection."""

    reason_code = 0x00


class TopicAliasInvalid(MqttError):
    """0x94: a Topic Alias is not valid."""

    reason_code = 0x94


class TopicFilterInvalid(MqttError):
    """0x8F: a Topic Filter is not valid."""

    reason_code = 0x8F


class TopicNameInvalid(MqttError):
    """0x90: a Topic Name is not valid."""

    reason_code = 0x90


class UnspecifiedError(MqttError):
    """0x80: the server refused and gave no reason."""

    reason_code = 0x80


class UnsupportedProtocolVersion(MqttError):
    """0x84: the server does not speak MQTT 5.0."""

    reason_code = 0x84


class UseAnotherServer(MqttError):
    """0x9C: the client should use another server."""

    reason_code = 0x9C


class WildcardSubscriptionsNotSupported(MqttError):
    """0xA2: the server does not support wildcard subscriptions."""

    reason_code = 0xA2


class ConnectionClosed(MqttError):
    """The peer closed the transport."""


class NotConnected(MqttError):
    """The connection is gone, or the delivery stream ended."""


class Timeout(MqttError):
    """A wait ran out: the connect's `connect_timeout`, a PINGRESP that did
    not come, or the `timeout` of a blocking receive."""


class Configuration(MqttError):
    """The library refuses a value: a setting, or a subscribe it cannot send."""


class InvalidTopic(MqttError):
    """A Topic Name or Filter breaks the grammar of 4.7.1; `condition` names
    the rule."""


class UnexpectedPacket(MqttError):
    """The server sent a packet that does not fit the exchange."""


class AuthenticationMethodMismatch(MqttError):
    """The server answered with another Authentication Method."""


class AuthenticationFailed(MqttError):
    """The enhanced authentication exchange failed or was refused."""


class SessionPresentWithoutState(MqttError):
    """The server kept a session this client has nothing to match against."""


class QuotaExhausted(MqttError):
    """The send quota is spent."""


class AcknowledgementLengthMismatch(MqttError):
    """A SUBACK or UNSUBACK carried another number of codes than filters."""


class EncodeError(MqttError):
    """A packet could not be encoded."""


class Io(MqttError):
    """The transport failed; `os_errno` is the OS error when there was one."""


class Runtime(MqttError):
    """The reactor could not be created or used."""


class InvalidArgument(MqttError, ValueError):
    """`WEIDA_MQTT_EINVAL`: a value the ABI refuses before the library sees it."""


class Closed(MqttError):
    """`WEIDA_MQTT_ECLOSED`: the object was dropped, spent or consumed."""


class Panic(MqttError):
    """`WEIDA_MQTT_EPANIC`: the library caught a panic."""


class Interrupted(MqttError):
    """`WEIDA_MQTT_EINTR`: a signal reached the waiting thread."""


def _by_byte(prefix: str) -> Dict[int, Type[MqttError]]:
    """The classes of one packet's reason-code constants (`WEIDA_MQTT_<prefix>_*`),
    by byte. The class a constant names is the CamelCase of its suffix, and its
    `reason_code` must be the constant's value."""
    table: Dict[int, Type[MqttError]] = {}
    marker = f"WEIDA_MQTT_{prefix}_"
    for name in dir(lib):
        if not name.startswith(marker):
            continue
        class_name = "".join(word.capitalize() for word in name[len(marker):].split("_"))
        cls = globals().get(class_name)
        value = getattr(lib, name)
        if cls is None or cls.reason_code != value:
            raise ImportError(
                f"{name} = {value:#04x} has no exception class {class_name} with that byte"
            )
        table[value] = cls
    return table


_CONNECT = _by_byte("CONNECT")
_DISCONNECT = _by_byte("DISCONNECT")

# What a refused feature earns: the class of the code the server would have
# sent had the packet been allowed to leave.
_UNAVAILABLE = {
    cls.reason_code: cls
    for cls in (
        RetainNotSupported,
        QosNotSupported,
        SharedSubscriptionsNotSupported,
        SubscriptionIdentifiersNotSupported,
        WildcardSubscriptionsNotSupported,
        TopicAliasInvalid,
    )
}

_PLAIN: Dict[int, Type[MqttError]] = {
    lib.WEIDA_MQTT_ECONNECTION_CLOSED: ConnectionClosed,
    lib.WEIDA_MQTT_EUNEXPECTED_PACKET: UnexpectedPacket,
    lib.WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH: AuthenticationMethodMismatch,
    lib.WEIDA_MQTT_EAUTHENTICATION_FAILED: AuthenticationFailed,
    lib.WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE: SessionPresentWithoutState,
    lib.WEIDA_MQTT_EQUOTA_EXHAUSTED: QuotaExhausted,
    lib.WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED: ReceiveMaximumExceeded,
    lib.WEIDA_MQTT_EINVALID_TOPIC: InvalidTopic,
    lib.WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH: AcknowledgementLengthMismatch,
    lib.WEIDA_MQTT_EENCODE: EncodeError,
    lib.WEIDA_MQTT_ECONFIGURATION: Configuration,
    lib.WEIDA_MQTT_ETIMEOUT: Timeout,
    lib.WEIDA_MQTT_ENOT_CONNECTED: NotConnected,
    lib.WEIDA_MQTT_EIO: Io,
    lib.WEIDA_MQTT_ERUNTIME: Runtime,
    # The ABI's own codes: `EAGAIN` is the caller's wait giving up, which is
    # what `Timeout` means to a caller of a blocking receive.
    lib.WEIDA_MQTT_EAGAIN: Timeout,
    lib.WEIDA_MQTT_EINTR: Interrupted,
    lib.WEIDA_MQTT_EINVAL: InvalidArgument,
    lib.WEIDA_MQTT_ECLOSED: Closed,
    lib.WEIDA_MQTT_EPANIC: Panic,
}


def class_of(code: int, reason: Optional[int]) -> Type[MqttError]:
    """The class for the positive library code `code` and the MQTT reason
    byte it came with (`None` for none)."""
    if code == lib.WEIDA_MQTT_ECONNECTION_REFUSED:
        return _CONNECT.get(reason, UnspecifiedError)
    if code == lib.WEIDA_MQTT_ESERVER_DISCONNECTED:
        return _DISCONNECT.get(reason, UnspecifiedError)
    if code == lib.WEIDA_MQTT_EUNAVAILABLE:
        return _UNAVAILABLE.get(reason, Configuration)
    if code == lib.WEIDA_MQTT_EPROTOCOL:
        # The client's judgement that the server broke the protocol; the
        # class is the code this client would send in its DISCONNECT, which
        # the decoder already chose: 0x81 where the bytes could not be parsed,
        # 0x82 where they parsed and said something illegal.
        return _DISCONNECT.get(reason, ProtocolError) if reason else ProtocolError
    return _PLAIN.get(code, MqttError)


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(
    code: int,
    reason: Optional[int],
    cause: str,
    condition: Optional[str] = None,
    os_code: int = 0,
) -> MqttError:
    """The exception for a failure recorded as these values."""
    cls = class_of(code, reason)
    error = cls(cause)
    if cls is MqttError:
        error.errno = f"E{code}"
    error.condition = condition
    if cls is Io and os_code:
        error.os_errno = os_code
    return error


def error(rc: int) -> MqttError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    code = -rc
    if code >= _FIRST_ABI_CODE:
        # The ABI's codes record nothing: reading the record would show an
        # earlier failure of this thread.
        return build(code, None, _string(lib.weida_mqtt_strerror(rc)) or "")
    reason = lib.weida_mqtt_last_error_reason()
    return build(
        code,
        reason,
        _string(lib.weida_mqtt_last_error_message()) or _string(lib.weida_mqtt_strerror(rc)) or "",
        _string(lib.weida_mqtt_last_error_condition()),
        lib.weida_mqtt_last_error_os_code(),
    )


def check(rc: int) -> int:
    """Raises for a negative status, reading the record of the failing call
    on this thread right after it; returns a non-negative one."""
    if rc < 0:
        raise error(rc)
    return rc


def closed() -> Closed:
    """The refusal of a call on an object that was dropped, raised without
    calling C (`_wait.Owner`)."""
    return Closed("the object was dropped")


def refusal(rc: int) -> ValueError:
    """A configuration the library refuses, as the `ValueError` a caller
    expects at the line that wrote it: the library's text names the option."""
    failure = error(rc)
    return ValueError(failure.cause)
