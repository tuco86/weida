"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, the surface is there, a refusal is a named
class, and a message crosses on both surfaces: a REQ/REP exchange between two
sockets of this package over `inproc://`, and a PUSH/PULL pair over loopback
`tcp://` with the peer on the other side of the wire being a plain socket of
the standard library that speaks a few ZMTP octets, so the wheel is proved
against something that is not itself.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import struct
import sys
import threading

import weida_zmq
from weida_zmq import sync

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py", "shared"))
from pep440 import pep440  # noqa: E402


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-zmq")
    assert distribution.metadata["Name"] == "weida-zmq", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_zmq.__version__ == expected, weida_zmq.__version__
    assert weida_zmq.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_zmq.version()
    assert os.path.exists(weida_zmq.library_path()), weida_zmq.library_path()
    print(f"weida-zmq {distribution.version} installed as a wheel, libweida_zmq {weida_zmq.version()}")


def surface() -> None:
    for name in (
        "Context", "ReqSocket", "RepSocket", "DealerSocket", "RouterSocket", "PubSocket", "SubSocket",
        "XPubSocket", "XSubSocket", "PushSocket", "PullSocket", "PairSocket", "DealerSend", "XSubRecv",
        "Multipart", "Sent", "Published", "Monitor", "MonitorEvent", "SocketOptions", "ContextOptions",
        "CurveKey", "RoutingId", "ZapUserId", "Peer", "ZmqError", "EAGAIN", "EFSM", "proxy", "proxy_steerable",
        "curve_keypair",
    ):  # fmt: skip
        assert hasattr(weida_zmq, name), name
    assert importlib.import_module("weida_zmq.sync") is sync
    assert importlib.import_module("weida_zmq.asyncio").Context is weida_zmq.Context
    for name in ("Context", "ReqSocket", "PairSocket"):
        assert hasattr(sync, name), name
    assert len(weida_zmq.OPTIONS) == 98
    assert weida_zmq.ZAP_ENDPOINT == "inproc://zeromq.zap.01"
    assert weida_zmq.CONTROL_STATISTICS == b"STATISTICS"
    assert weida_zmq.DEFAULT_CLOSE_BUDGET == 1.0
    for name in ("EAGAIN", "EFSM", "ETERM", "EINVAL", "ENOTSOCK"):
        assert issubclass(getattr(weida_zmq, name), weida_zmq.ZmqError), name
    print("the surface is there")


def refusals() -> None:
    context = sync.Context(worker_threads=1)
    for refused in (
        lambda: sync.ReqSocket(context).send("not bytes"),  # a str is refused
        lambda: weida_zmq.SocketOptions().set("ZMQ_TOS", 1),  # an option this library refuses
        lambda: weida_zmq.Context(max_sockets=0),
        lambda: sync.PullSocket(context).bind("udp://127.0.0.1:5555"),
        lambda: asyncio.run(weida_zmq.proxy(sync.ReqSocket(context), None)),  # REQ is no device end
    ):
        try:
            refused()
        except (weida_zmq.ZmqError, TypeError):
            pass
        else:
            raise AssertionError("the call should be refused")
    try:
        sync.ReqSocket(context).recv()
    except weida_zmq.EFSM as wrong_order:
        assert wrong_order.errno == "EFSM"
    else:
        raise AssertionError("a REQ that receives first is out of step")
    try:
        sync.PullSocket(context).recv(timeout=0.05)
    except weida_zmq.EAGAIN:
        pass
    else:
        raise AssertionError("a receive with nothing to take should time out")
    print("refusals are named classes")


def sync_round_trip() -> None:
    context = sync.Context(worker_threads=1)
    server = sync.RepSocket(context)
    client = sync.ReqSocket(context)
    client.connect(server.bind("inproc://smoke-sync"))
    client.send([b"Hello", b""])
    assert server.recv() == [b"Hello", b""]
    assert server.send(b"World").queued
    assert client.recv() == [b"World"]
    print("sync round trip: ok")


async def asyncio_round_trip() -> None:
    context = weida_zmq.Context(worker_threads=1)
    server = weida_zmq.RepSocket(context)
    client = weida_zmq.ReqSocket(context)
    await client.connect(await server.bind("tcp://127.0.0.1:0"))
    await client.send(b"Hello")
    assert await server.recv() == [b"Hello"]
    await server.send(b"World")
    assert await client.recv() == [b"World"]
    task = asyncio.ensure_future(server.recv(timeout=30.0))  # a REP with no request waits
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert await context.shutdown() >= 0
    print("asyncio round trip: ok")


def greeting() -> bytes:
    """A ZMTP 3.0 NULL greeting of a socket that is not this package."""
    signature = b"\xff" + b"\x00" * 8 + b"\x7f"
    return signature + b"\x03\x00" + b"NULL".ljust(20, b"\x00") + b"\x00" + b"\x00" * 31


def command(name: bytes, data: bytes) -> bytes:
    body = bytes([len(name)]) + name + data
    return bytes([0x04, len(body)]) + body


def a_plain_socket_is_a_peer() -> None:
    """A PUSH of this package sends a message to a PULL that is a `socket`
    and a few ZMTP octets, and the frame that arrives is the message."""
    listener = socket.create_server(("127.0.0.1", 0))
    received = {}

    def serve() -> None:
        connection, _ = listener.accept()
        with connection:
            connection.sendall(greeting())
            ready = command(b"READY", bytes([11]) + b"Socket-Type" + struct.pack(">I", 4) + b"PULL")
            connection.sendall(ready)
            data = b""
            while b"smoke" not in data:
                chunk = connection.recv(4096)
                if not chunk:
                    break
                data += chunk
            received["bytes"] = data

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    context = sync.Context(worker_threads=1)
    source = sync.PushSocket(context)
    source.connect(f"tcp://127.0.0.1:{listener.getsockname()[1]}")
    source.send(b"smoke", timeout=10.0)
    thread.join(10.0)
    listener.close()
    assert b"smoke" in received.get("bytes", b""), received
    print("a plain socket received the frame: ok")


metadata()
surface()
refusals()
sync_round_trip()
asyncio.run(asyncio_round_trip())
a_plain_socket_is_a_peer()
print("smoke: ok")
