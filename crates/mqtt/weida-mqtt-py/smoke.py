"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, and a connection works end to end: a scripted
broker (a socket and a few packets, no real broker) answers CONNECT and
SUBSCRIBE and publishes one message, which both surfaces receive.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import struct
import sys
import threading

import weida_mqtt
from weida_mqtt import sync

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py", "shared"))
from pep440 import pep440  # noqa: E402

CONNACK = bytes([0x20, 0x03, 0x00, 0x00, 0x00])  # no Session Present, Success, no properties


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-mqtt")
    assert distribution.metadata["Name"] == "weida-mqtt", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_mqtt.__version__ == expected, weida_mqtt.__version__
    assert weida_mqtt.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_mqtt.version()
    assert os.path.exists(weida_mqtt.library_path()), weida_mqtt.library_path()
    print(f"weida-mqtt {distribution.version} installed as a wheel, libweida_mqtt {weida_mqtt.version()}")


def surface() -> None:
    for name in (
        "Context", "Client", "Events", "Session", "ConnectOptions", "Will", "Tls", "Message", "Delivery",
        "Subscription", "Completion", "AuthRequest", "MqttError",
    ):  # fmt: skip
        assert hasattr(weida_mqtt, name), name
    assert importlib.import_module("weida_mqtt.sync") is sync
    assert importlib.import_module("weida_mqtt.asyncio").Context is weida_mqtt.Context
    for name in ("Context", "Client", "Deliveries"):
        assert hasattr(sync, name), name
    assert weida_mqtt.NORMAL_DISCONNECTION == 0x00
    assert weida_mqtt.DISCONNECT_WITH_WILL_MESSAGE == 0x04
    assert weida_mqtt.DEFAULT_RECEIVE_MAXIMUM == 65535
    assert weida_mqtt.SHARE_PREFIX == "$share/"
    # Every reason-code class is a class under one base, and carries its byte.
    for name, code in (("NotAuthorized", 0x87), ("RetainNotSupported", 0x9A), ("SessionTakenOver", 0x8E)):
        assert getattr(weida_mqtt, name).reason_code == code, name
        assert issubclass(getattr(weida_mqtt, name), weida_mqtt.MqttError), name
    print("the surface is there")


def matcher_and_values() -> None:
    assert weida_mqtt.matches("sport/tennis/player1/#", "sport/tennis/player1")
    assert not weida_mqtt.matches("sport/+", "sport")
    assert not weida_mqtt.matches("#", "$SYS/broker/uptime")
    weida_mqtt.check_topic_filter("sport/+/player1")
    for illegal in ("sport/tennis#", "sport/#/ranking", ""):
        try:
            weida_mqtt.check_topic_filter(illegal)
        except ValueError:
            pass
        else:
            raise AssertionError(f"{illegal!r} should be refused")
    for refused in (
        lambda: weida_mqtt.Subscription("a/+", 1, retain_handling=3),  # a Protocol Error to send
        lambda: weida_mqtt.Message("a", b"x", qos=3),
        lambda: weida_mqtt.Message("a", "not bytes"),
        lambda: weida_mqtt.ConnectOptions("c", authentication_data=b"x"),  # data without a method
    ):
        try:
            refused()
        except (ValueError, TypeError):
            pass
        else:
            raise AssertionError("the value should be refused")
    delete = weida_mqtt.Message.delete_retained("a/b", qos=1)
    assert delete.retain and delete.payload == b""
    print("the matcher, the grammar and the values are MQTT's")


def a_connect_to_nothing_is_named_and_not_a_hang() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{probe.getsockname()[1]}"
    options = weida_mqtt.ConnectOptions("smoke", connect_timeout=2.0)
    try:
        sync.Context(worker_threads=1).connect(address, options)
    except weida_mqtt.MqttError as failed:
        # `Io` for a refused connection, `Timeout` where nothing answers:
        # either is a name, which is the claim.
        assert failed.errno in ("Io", "Timeout"), failed.errno
        assert failed.cause
        print(f"a connect to nothing raised {failed.errno} rather than hanging")
        return
    raise AssertionError("a connect to a closed port should fail")


def scripted_broker():
    """A broker that answers CONNECT, answers SUBSCRIBE and publishes one
    message to it, then reads until the client goes."""
    listener = socket.create_server(("127.0.0.1", 0))

    def read(conn):
        first = conn.recv(1)
        if not first:
            raise EOFError
        length, shift = 0, 0
        while True:
            byte = conn.recv(1)[0]
            length |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
        body = b""
        while len(body) < length:
            body += conn.recv(length - len(body))
        return first[0] >> 4, body

    def serve():
        while True:
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            with conn:
                try:
                    kind, _ = read(conn)
                    assert kind == 1, "CONNECT first"
                    conn.sendall(CONNACK)
                    while True:
                        kind, body = read(conn)
                        if kind == 8:  # SUBSCRIBE: grant QoS 1, then deliver one message
                            conn.sendall(bytes([0x90, 0x04]) + body[:2] + bytes([0x00, 0x01]))
                            topic = b"smoke/topic"
                            publish = struct.pack(">H", len(topic)) + topic + b"\x00" + b"hello"
                            conn.sendall(bytes([0x30, len(publish)]) + publish)
                except (EOFError, OSError):
                    pass

    threading.Thread(target=serve, daemon=True).start()
    return listener, f"127.0.0.1:{listener.getsockname()[1]}"


def sync_round_trip(address: str) -> None:
    context = sync.Context(worker_threads=1)
    client, deliveries = context.connect(address, weida_mqtt.ConnectOptions("smoke-sync"))
    assert client.client_id == "smoke-sync" and not client.is_encrypted
    assert client.subscribe([weida_mqtt.Subscription("smoke/#", 1)]) == [1]
    delivery = deliveries.recv(timeout=10.0)
    assert (delivery.topic, delivery.payload, delivery.qos) == ("smoke/topic", b"hello", 0), delivery
    assert delivery.origin() == "live"
    try:
        deliveries.recv(timeout=0.05)
    except weida_mqtt.Timeout:
        pass
    else:
        raise AssertionError("a receive with nothing to take should time out")
    client.disconnect()
    print("sync round trip: ok")


async def asyncio_round_trip(address: str) -> None:
    context = weida_mqtt.Context(worker_threads=1)
    client, events = await context.connect(address, weida_mqtt.ConnectOptions("smoke-async"))
    assert await client.subscribe([weida_mqtt.Subscription("smoke/#", 1)]) == [1]
    delivery = await events.__anext__()
    assert (delivery.topic, delivery.payload) == ("smoke/topic", b"hello"), delivery
    task = asyncio.ensure_future(events.__anext__())
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await client.disconnect()
    print("asyncio round trip: ok")


metadata()
surface()
matcher_and_values()
a_connect_to_nothing_is_named_and_not_a_hang()
listener, address = scripted_broker()
sync_round_trip(address)
asyncio.run(asyncio_round_trip(address))
listener.close()
print("smoke: ok")
