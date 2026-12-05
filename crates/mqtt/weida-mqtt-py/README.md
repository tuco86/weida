# weida-mqtt for Python

An MQTT 5.0 **client** for Python, synchronous and asyncio, over `libweida_mqtt`: the C ABI of
the Rust `weida-mqtt` client, loaded through cffi. MQTT's reason codes are exception classes, a
publish says in its type what it certified, and sessions are objects you hold.

- **Reason codes as classes.** Every failure is a class under `weida_mqtt.MqttError`, named for
  the MQTT reason code it carries, with the byte as `.reason_code`.
- **What a completion certifies, in the type.** `Completion.kind` is `"sent"` at QoS 0,
  `"acknowledged"` on a PUBACK, `"complete"` on a PUBCOMP and `"refused"` on a PUBREC of 0x80
  or above. None of them certifies durability and none reaches past this hop.
- **Sessions are objects.** A `Session` outlives every connection made on it, which is what makes
  a reconnect a *resumption*; there is no hidden reconnect loop.
- **TLS and enhanced authentication**, on both surfaces.

## Install

```sh
pip install weida-mqtt
```

`weida-mqtt` is published as wheels only. Each wheel contains `libweida_mqtt`, so installing
needs no Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves
CPython 3.9 and later, free-threaded CPython and PyPy. With
[`weida[mqtt]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.mqtt` is this module.
From a checkout, `crates/mqtt/weida-mqtt-py/package.sh` builds a wheel (needs Rust).

## asyncio

```python
import asyncio

import weida_mqtt


async def main() -> None:
    context = weida_mqtt.Context()
    options = weida_mqtt.ConnectOptions("sensor-1")
    client, events = await context.connect("127.0.0.1:1883", options)

    granted = await client.subscribe([weida_mqtt.Subscription("room/+", 2)])
    assert granted == [2]  # one granted code per filter

    done = await client.publish(weida_mqtt.Message("room/12", b"21.5", qos=2))
    assert done.kind == "complete"  # the PUBCOMP arrived

    async for delivery in events:
        print(delivery.topic, delivery.payload, delivery.qos)
        break

    await client.disconnect()


asyncio.run(main())
```

Cancelling a coroutine cancels its operation; for a publish that means the caller stops waiting
while the exchange, which is session state, survives to be retransmitted on the next connection.

## Without an event loop

`weida_mqtt.sync` is the same client for a program with no asyncio loop. Where the asyncio
surface has cancellation, a blocking receive has a deadline:

```python
import weida_mqtt
from weida_mqtt import sync

context = sync.Context()
client, deliveries = context.connect("127.0.0.1:1883", weida_mqtt.ConnectOptions("sync-1"))
client.subscribe([weida_mqtt.Subscription("room/+", 1)])
client.publish(weida_mqtt.Message("room/12", b"21.5", qos=2))

delivery = deliveries.recv(timeout=5.0)  # raises weida_mqtt.Timeout
print(delivery.topic, delivery.payload)

for delivery in deliveries:  # an ordinary iterator, ending with the connection
    print(delivery.topic)
    break

client.disconnect()
```

The value classes and the exceptions are the same objects on both surfaces; the GIL is released
while blocked, so one thread publishing and one consuming is two threads. `publish` has no
timeout, deliberately: a publish abandoned mid-exchange is still session state on both sides.

## TLS

```python
tls = weida_mqtt.Tls("ca.pem", server_name="broker.example")  # PEM bytes, a path, or a list
options = weida_mqtt.ConnectOptions("sensor-1", tls=tls)
client, events = await context.connect("broker.example:8883", options)
assert client.is_encrypted
```

A client certificate is `Tls(..., identity=(chain_pem, key_pem))`. Verifying with no trust anchor
is refused when the options are built.

## Enhanced authentication

The server's AUTH rounds are answered by an `authenticator`, a callable taking an
`AuthRequest` (a coroutine function on the asyncio surface). It answers by returning the bytes
to send, and refuses by returning `None` or raising:

```python
def authenticator(request: weida_mqtt.AuthRequest) -> bytes:
    if request.kind == "challenge":
        return sign(request.data)
    return b""  # "finish": the server's final data checked out

options = weida_mqtt.ConnectOptions("c", authentication_method="X-SIGN", authentication_data=b"hello")
client, events = context.connect("broker:1883", options, authenticator=authenticator)
client.reauthenticate()  # asks the same authenticator again
```

## Errors

```python
try:
    await client.publish(weida_mqtt.Message("a", b"x", retain=True))
except weida_mqtt.RetainNotSupported as refused:
    assert refused.reason_code == 0x9A  # the byte, for a log
    assert "retain" in refused.cause.lower()  # the words, for a human
```

That refusal never reaches the wire: the server declared `Retain Available` 0 in CONNACK and the
client answers with the code the server *would* have sent.

## Not here

- **Not a broker.** Retained storage, the session store, subscription routing and the Will's
  timer are the server's.
- **No automatic reconnect.** A reconnect is `connect_session` with the session you hold; a loop
  that did it invisibly would decide the Clean Start flag for you, and that flag decides whether
  messages are lost.
- **The session is in memory.** A restarted process that reconnects with `clean_start=False`
  against a broker that kept its half gets `SessionPresentWithoutState`; the answer is
  `clean_start=True`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/mqtt-py/): every row against
  paho-mqtt, every deviation and every test
- [Repository](https://github.com/tuco86/weida), package in `crates/mqtt/weida-mqtt-py`

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
