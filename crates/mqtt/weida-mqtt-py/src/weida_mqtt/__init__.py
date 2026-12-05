"""MQTT 5.0 for Python over the C ABI of `weida-mqtt`.

`import weida_mqtt` gets a context, a client, a delivery stream and MQTT's
reason codes as exception classes. Underneath is `libweida_mqtt`, the C ABI
of the `weida-mqtt` client (an MQTT 5.0 client with no C library of its own,
no `weida` and no `weida-protocol` in it), loaded through cffi: the wheel
carries the library, so installing needs no Rust toolchain and no compiler.

```python
import asyncio
import weida_mqtt

async def main():
    context = weida_mqtt.Context()
    options = weida_mqtt.ConnectOptions("sensor-1")
    client, events = await context.connect("127.0.0.1:1883", options)

    granted = await client.subscribe([weida_mqtt.Subscription("room/+", 2)])
    assert granted == [2]                       # one code per filter

    done = await client.publish(weida_mqtt.Message("room/12", b"21.5", qos=2))
    assert done.kind == "complete"              # the PUBCOMP arrived

    async for delivery in events:
        print(delivery.topic, delivery.payload, delivery.qos)
        break

    await client.disconnect()

asyncio.run(main())
```

# This is a client, and MQTT's topology is asymmetric

There is no `weida_mqtt.Broker`, and there will not be one here: retained
storage, the session store, subscription routing and the Will's timer all live
in the server. What this package has is everything a client says and reads.

# Two surfaces of one shape

The classes at this level (`Context`, `Client`, `Events`) are the asyncio
surface, also reachable as `weida_mqtt.asyncio`. `weida_mqtt.sync` is the same
client for a program with no event loop; the value classes (`Message`,
`Subscription`, `ConnectOptions`, `Session`, `Delivery`, `Completion`) and the
exception family are the same objects in both.

# Errors

Every failure is a class of this module, named for the MQTT reason code it
carries and derived from `weida_mqtt.MqttError`:

```python
try:
    await client.publish(weida_mqtt.Message("a", b"x", retain=True))
except weida_mqtt.RetainNotSupported as refused:
    assert refused.reason_code == 0x9A          # the byte, for a log
    assert "retain" in refused.cause.lower()    # the words, for a human
```

The refusal above never reaches the wire: the server declared `Retain
Available` 0 in CONNACK and the client answers with the code the server
*would* have sent.
"""

from weida_mqtt import asyncio, sync  # noqa: F401 - the submodules are attributes of the package
from weida_mqtt._auth import AuthRequest
from weida_mqtt._errors import (
    AcknowledgementLengthMismatch,
    AdministrativeAction,
    AuthenticationFailed,
    AuthenticationMethodMismatch,
    BadAuthenticationMethod,
    BadUserNameOrPassword,
    Banned,
    ClientIdentifierNotValid,
    Closed,
    Configuration,
    ConnectionClosed,
    ConnectionRateExceeded,
    DisconnectWithWillMessage,
    EncodeError,
    ImplementationSpecificError,
    Interrupted,
    InvalidArgument,
    InvalidTopic,
    Io,
    KeepAliveTimeout,
    MalformedPacket,
    MaximumConnectTime,
    MessageRateTooHigh,
    MqttError,
    NormalDisconnection,
    NotAuthorized,
    NotConnected,
    PacketTooLarge,
    Panic,
    PayloadFormatInvalid,
    ProtocolError,
    QosNotSupported,
    QuotaExceeded,
    QuotaExhausted,
    ReceiveMaximumExceeded,
    RetainNotSupported,
    Runtime,
    ServerBusy,
    ServerMoved,
    ServerShuttingDown,
    ServerUnavailable,
    SessionPresentWithoutState,
    SessionTakenOver,
    SharedSubscriptionsNotSupported,
    SubscriptionIdentifiersNotSupported,
    Success,
    Timeout,
    TopicAliasInvalid,
    TopicFilterInvalid,
    TopicNameInvalid,
    UnexpectedPacket,
    UnspecifiedError,
    UnsupportedProtocolVersion,
    UseAnotherServer,
    WildcardSubscriptionsNotSupported,
)
from weida_mqtt._native import LIBRARY_PATH, ffi, lib
from weida_mqtt._session import Session
from weida_mqtt._values import (
    Completion,
    ConnectOptions,
    Delivery,
    Message,
    Subscription,
    Tls,
    Will,
    check_topic_filter,
    check_topic_name,
    matches,
)
from weida_mqtt._version import __version__
from weida_mqtt.asyncio import Client, Context, Events

# The two DISCONNECT codes a client sends, named rather than left as magic
# numbers at every call site: 0x00 discards the Will ([MQTT-3.14.4-3]) and
# 0x04 asks for it anyway, and a caller writing `client.disconnect(4)` is a
# caller who will have to look it up.
NORMAL_DISCONNECTION = lib.WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION
DISCONNECT_WITH_WILL_MESSAGE = lib.WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE

DEFAULT_RECEIVE_MAXIMUM = lib.WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM
DEFAULT_TOPIC_ALIAS_MAXIMUM = lib.WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM
MAX_TOPIC_BYTES = lib.WEIDA_MQTT_MAX_TOPIC_BYTES
SHARE_PREFIX = "$share/"


def version() -> str:
    """The version of the native library this package loaded, which is the
    package's own (the loader refuses a library of another version)."""
    return ffi.string(lib.weida_mqtt_version()).decode()


def library_path() -> str:
    """The native library file this package loaded: its own bundled
    `libweida_mqtt`, or `libweida_full` when `weida-native-full` is installed
    at this version (and then the same file `weida` loaded)."""
    return LIBRARY_PATH


__all__ = [
    "AcknowledgementLengthMismatch",
    "AdministrativeAction",
    "AuthRequest",
    "AuthenticationFailed",
    "AuthenticationMethodMismatch",
    "BadAuthenticationMethod",
    "BadUserNameOrPassword",
    "Banned",
    "Client",
    "ClientIdentifierNotValid",
    "Closed",
    "Completion",
    "Configuration",
    "ConnectOptions",
    "ConnectionClosed",
    "ConnectionRateExceeded",
    "Context",
    "DEFAULT_RECEIVE_MAXIMUM",
    "DEFAULT_TOPIC_ALIAS_MAXIMUM",
    "DISCONNECT_WITH_WILL_MESSAGE",
    "Delivery",
    "DisconnectWithWillMessage",
    "EncodeError",
    "Events",
    "ImplementationSpecificError",
    "Interrupted",
    "InvalidArgument",
    "InvalidTopic",
    "Io",
    "KeepAliveTimeout",
    "MAX_TOPIC_BYTES",
    "MalformedPacket",
    "MaximumConnectTime",
    "Message",
    "MessageRateTooHigh",
    "MqttError",
    "NORMAL_DISCONNECTION",
    "NormalDisconnection",
    "NotAuthorized",
    "NotConnected",
    "PacketTooLarge",
    "Panic",
    "PayloadFormatInvalid",
    "ProtocolError",
    "QosNotSupported",
    "QuotaExceeded",
    "QuotaExhausted",
    "ReceiveMaximumExceeded",
    "RetainNotSupported",
    "Runtime",
    "SHARE_PREFIX",
    "ServerBusy",
    "ServerMoved",
    "ServerShuttingDown",
    "ServerUnavailable",
    "Session",
    "SessionPresentWithoutState",
    "SessionTakenOver",
    "SharedSubscriptionsNotSupported",
    "Subscription",
    "SubscriptionIdentifiersNotSupported",
    "Success",
    "Timeout",
    "Tls",
    "TopicAliasInvalid",
    "TopicFilterInvalid",
    "TopicNameInvalid",
    "UnexpectedPacket",
    "UnspecifiedError",
    "UnsupportedProtocolVersion",
    "UseAnotherServer",
    "WildcardSubscriptionsNotSupported",
    "Will",
    "__version__",
    "check_topic_filter",
    "check_topic_name",
    "library_path",
    "matches",
    "version",
]
