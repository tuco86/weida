"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, and a connection works end to end on both
surfaces: a scripted peer (a socket and a few frames, no real broker) answers
the handshake, accepts one transfer and sends one.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import struct
import sys
import threading

import weida_amqp
from weida_amqp import sync

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py", "shared"))
from pep440 import pep440  # noqa: E402

HEADER = b"AMQP\x00\x01\x00\x00"


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-amqp")
    assert distribution.metadata["Name"] == "weida-amqp", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_amqp.__version__ == expected, weida_amqp.__version__
    assert weida_amqp.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_amqp.version()
    assert os.path.exists(weida_amqp.library_path()), weida_amqp.library_path()
    print(f"weida-amqp {distribution.version} installed as a wheel, libweida_amqp {weida_amqp.version()}")


def surface() -> None:
    for name in (
        "connect", "Connection", "Session", "Link", "Message", "Source", "Target", "TlsClient", "Delivery",
        "Outcome", "Credit", "Windows", "Negotiated", "AmqpError", "CONDITIONS",
    ):  # fmt: skip
        assert hasattr(weida_amqp, name), name
    assert importlib.import_module("weida_amqp.sync") is sync
    assert importlib.import_module("weida_amqp.asyncio").connect is weida_amqp.connect
    for name in ("connect", "Connection", "Session", "Link"):
        assert hasattr(sync, name), name
    assert len(weida_amqp.CONDITIONS) == 28
    for name, symbol in (("LinkStolen", "amqp:link:stolen"), ("NotFound", "amqp:not-found")):
        assert weida_amqp.CONDITIONS[name] == symbol
        assert issubclass(getattr(weida_amqp, name), weida_amqp.AmqpError), name
    print("the surface is there")


def refusals() -> None:
    for refused in (
        lambda: sync.connect("127.0.0.1", 1, max_frame_size=511),
        lambda: sync.connect("127.0.0.1", 1, sasl_anonymous=True, sasl_user="x"),
        lambda: sync.connect("127.0.0.1", 1, tls=weida_amqp.TlsClient()),  # verifying with no authority
    ):
        try:
            refused()
        except weida_amqp.Configuration:
            pass
        else:
            raise AssertionError("the configuration should be refused")
    for refused in (
        lambda: weida_amqp.Message("not bytes"),
        lambda: weida_amqp.Message(b"x", ttl=-1),
        lambda: weida_amqp.Source("q", durable="forever"),
    ):
        try:
            refused()
        except (ValueError, TypeError, weida_amqp.Configuration):
            pass
        else:
            raise AssertionError("the value should be refused")
    print("a bad configuration is refused before a socket is opened")


def a_connect_to_nothing_is_named_and_not_a_hang() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    try:
        sync.connect("127.0.0.1", port, container_id="smoke", handshake_timeout=2.0)
    except weida_amqp.AmqpError as failed:
        # `Io` for a refused connection, `HandshakeTimeout` where nothing
        # answers: either is a name, which is the claim.
        assert failed.errno in ("Io", "HandshakeTimeout"), failed.errno
        assert failed.cause
        print(f"a connect to nothing raised {failed.errno} rather than hanging")
        return
    raise AssertionError("a connect to a closed port should fail")


def u32(value: int) -> bytes:
    return struct.pack(">I", value)


def described(code: int, items: list) -> bytes:
    body = b"".join(items)
    return b"\x00\x53" + bytes([code]) + b"\xd0" + u32(len(body) + 4) + u32(len(items)) + body


def frame(channel: int, body: bytes, payload: bytes = b"") -> bytes:
    return u32(8 + len(body) + len(payload)) + b"\x02\x00" + struct.pack(">H", channel) + body + payload


def string(text: str) -> bytes:
    return b"\xa1" + bytes([len(text)]) + text.encode()


def uint(value: int) -> bytes:
    return b"\x70" + u32(value)


def attach_of(body: bytes):
    """`(name, client_is_receiver)` of an `attach` the client sent: the first
    field is the name, the second the handle, the third the role (`true` is
    receiver, Part 2 section 2.7.3). The client writes the compact forms."""
    if body[3] == 0xC0:
        at = 6
    else:
        assert body[3] == 0xD0, hex(body[3])
        at = 12
    assert body[at] == 0xA1, hex(body[at])
    length = body[at + 1]
    name = body[at + 2 : at + 2 + length]
    at += 2 + length
    at += {0x43: 1, 0x52: 2, 0x70: 5}[body[at]]  # the handle
    return name, body[at] == 0x41


def scripted_peer():
    """A peer that answers the handshake, a begin and two attaches, grants a
    sender credit, accepts a transfer and sends one to a receiver that
    granted credit."""
    listener = socket.create_server(("127.0.0.1", 0))

    def read_frame(conn):
        head = b""
        while len(head) < 8:
            chunk = conn.recv(8 - len(head))
            if not chunk:
                raise EOFError
            head += chunk
        size = struct.unpack(">I", head[:4])[0]
        body = b""
        while len(body) < size - 8:
            chunk = conn.recv(size - 8 - len(body))
            if not chunk:
                raise EOFError
            body += chunk
        return body

    def serve():
        while True:
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            with conn:
                try:
                    assert conn.recv(8) == HEADER
                    conn.sendall(HEADER)
                    read_frame(conn)  # open
                    conn.sendall(frame(0, described(0x10, [string("smoke-peer"), b"\x40", uint(65536)])))
                    handles = iter(range(10, 20))
                    receiving = None  # the peer's handle of the link the client receives on
                    while True:
                        body = read_frame(conn)
                        if not body:
                            continue
                        code = body[2]
                        if code == 0x11:  # begin
                            conn.sendall(
                                frame(1, described(0x11, [b"\x60\x00\x00", uint(0), uint(400), uint(400), uint(255)]))
                            )
                        elif code == 0x12:  # attach: echo the name, in the other role
                            name, client_is_receiver = attach_of(body)
                            handle = next(handles)
                            items = [
                                b"\xa1" + bytes([len(name)]) + name,
                                uint(handle),
                                b"\x42" if client_is_receiver else b"\x41",
                                b"\x50\x02",
                                b"\x50\x00",
                                described(0x28, [string("q")]),
                                described(0x29, [string("q")]),
                                b"\x40",
                                b"\x42",
                                uint(0) if client_is_receiver else b"\x40",
                            ]
                            conn.sendall(frame(1, described(0x12, items)))
                            if client_is_receiver:
                                receiving = handle
                            else:
                                flow = [uint(0), uint(400), uint(0), uint(400), uint(handle), uint(0), uint(10)]
                                conn.sendall(frame(1, described(0x13, flow + [uint(0), b"\x42", b"\x42"])))
                        elif code == 0x14:  # transfer: accept it
                            items = [b"\x41", uint(0), b"\x40", b"\x41", described(0x24, [])]
                            conn.sendall(frame(1, described(0x15, items)))
                        elif code == 0x13 and receiving is not None:  # credit granted: send one
                            items = [uint(receiving), uint(0), b"\xa0\x01t", uint(0), b"\x41", b"\x42"]
                            payload = b"\x00\x53\x75\xa0\x05hello"
                            conn.sendall(frame(1, described(0x14, items), payload))
                        elif code == 0x18:  # close
                            conn.sendall(frame(0, described(0x18, [b"\x40"])))
                            break
                except (EOFError, OSError, AssertionError):
                    pass

    threading.Thread(target=serve, daemon=True).start()
    return listener, listener.getsockname()[1]


def sync_round_trip(port: int) -> None:
    connection = sync.connect("127.0.0.1", port, container_id="smoke-sync")
    assert connection.remote()["container_id"] == "smoke-peer"
    session = connection.begin()
    sender = session.attach("orders", "sender", "q")
    # A peer that answered the attach has its own say about the terms.
    assert sender.negotiated().target_address == "q"
    receiver = session.attach("invoices", "receiver", "q")
    receiver.grant_credit(1)
    delivery = receiver.next_delivery(timeout=10.0)
    assert delivery is not None and delivery.body() == b"hello", delivery
    assert receiver.next_delivery(timeout=0.05) is None
    receiver.accept(delivery.delivery_id)
    outcome = sender.send(b"an order", subject="order")
    assert outcome == "accepted", outcome
    connection.close()
    print("sync round trip: ok")


async def asyncio_round_trip(port: int) -> None:
    connection = await weida_amqp.connect("127.0.0.1", port, container_id="smoke-async")
    session = await connection.begin()
    sender = await session.attach("orders", "sender", "q")
    receiver = await session.attach("invoices", "receiver", "q")
    await receiver.grant_credit(1)
    delivery = await receiver.next_delivery()
    assert delivery.body() == b"hello", delivery
    task = asyncio.ensure_future(receiver.next_delivery())
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    outcome = await sender.send(b"an order")
    assert outcome == "accepted" and not outcome.may_be_redelivered, outcome
    await connection.close()
    print("asyncio round trip: ok")


metadata()
surface()
refusals()
a_connect_to_nothing_is_named_and_not_a_hang()
listener, port = scripted_peer()
sync_round_trip(port)
asyncio.run(asyncio_round_trip(port))
listener.close()
print("smoke: ok")
