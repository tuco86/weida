"""A scripted MQTT 5.0 peer: the broker side of a few packets, over a socket.

No broker is needed for what these tests are about (a TLS handshake, the AUTH
rounds of enhanced authentication, a try handle that gets cancelled), and
none could be made to misbehave on cue. The peer reads one packet at a time
and answers what the test tells it to; everything else is the test's own
assertions about what the client sent.
"""

import socket
import struct
import threading
from typing import Any, Callable, Dict, List, Optional, Tuple

CONNECT, CONNACK, PUBLISH, SUBSCRIBE, SUBACK, DISCONNECT, AUTH = 1, 2, 3, 8, 9, 14, 15

# The value of each property the client sends in a CONNECT or AUTH (and the
# peer sends back), by identifier (3.1.2.11).
_PROPERTY_TYPES = {
    0x01: "byte", 0x02: "u32", 0x03: "str", 0x08: "str", 0x09: "bin", 0x0B: "varint",
    0x11: "u32", 0x12: "str", 0x13: "u16", 0x15: "str", 0x16: "bin", 0x17: "byte",
    0x18: "u32", 0x19: "byte", 0x1A: "str", 0x1C: "str", 0x1F: "str", 0x21: "u16",
    0x22: "u16", 0x23: "u16", 0x24: "byte", 0x25: "byte", 0x26: "pair", 0x27: "u32",
    0x28: "byte", 0x29: "byte", 0x2A: "byte",
}  # fmt: skip


def varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte, value = value & 0x7F, value >> 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def string(text: str) -> bytes:
    data = text.encode()
    return struct.pack(">H", len(data)) + data


def binary(data: bytes) -> bytes:
    return struct.pack(">H", len(data)) + data


def packet(kind: int, flags: int, body: bytes) -> bytes:
    return bytes([(kind << 4) | flags]) + varint(len(body)) + body


def properties(*items: Tuple[int, bytes]) -> bytes:
    """A property block from `(identifier, encoded value)` pairs."""
    body = b"".join(bytes([identifier]) + value for identifier, value in items)
    return varint(len(body)) + body


def connack(*, session_present: bool = False, reason: int = 0, props: bytes = b"\x00") -> bytes:
    return packet(CONNACK, 0, bytes([1 if session_present else 0, reason]) + props)


def auth(reason: int, method: str, data: Optional[bytes] = None) -> bytes:
    items = [(0x15, string(method))]
    if data is not None:
        items.append((0x16, binary(data)))
    return packet(AUTH, 0, bytes([reason]) + properties(*items))


def suback(packet_id: int, *codes: int) -> bytes:
    return packet(SUBACK, 0, struct.pack(">H", packet_id) + b"\x00" + bytes(codes))


def publish(topic: str, payload: bytes) -> bytes:
    return packet(PUBLISH, 0, string(topic) + b"\x00" + payload)


def _read_properties(body: bytes, offset: int) -> Tuple[Dict[int, List[Any]], int]:
    length, offset = _read_varint(body, offset)
    end = offset + length
    found: Dict[int, List[Any]] = {}
    while offset < end:
        identifier = body[offset]
        offset += 1
        kind = _PROPERTY_TYPES[identifier]
        if kind == "byte":
            value, offset = body[offset], offset + 1
        elif kind == "u16":
            (value,), offset = struct.unpack_from(">H", body, offset), offset + 2
        elif kind == "u32":
            (value,), offset = struct.unpack_from(">I", body, offset), offset + 4
        elif kind == "varint":
            value, offset = _read_varint(body, offset)
        elif kind in ("str", "bin"):
            (size,) = struct.unpack_from(">H", body, offset)
            raw = body[offset + 2 : offset + 2 + size]
            value, offset = (raw.decode() if kind == "str" else raw), offset + 2 + size
        else:  # pair
            (size,) = struct.unpack_from(">H", body, offset)
            key = body[offset + 2 : offset + 2 + size].decode()
            offset += 2 + size
            (size,) = struct.unpack_from(">H", body, offset)
            value = (key, body[offset + 2 : offset + 2 + size].decode())
            offset += 2 + size
        found.setdefault(identifier, []).append(value)
    return found, end


def _read_varint(body: bytes, offset: int) -> Tuple[int, int]:
    value, shift = 0, 0
    while True:
        byte = body[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, offset
        shift += 7


def parse_connect(body: bytes) -> Dict[str, Any]:
    """The client identifier and properties of a CONNECT's body."""
    (size,) = struct.unpack_from(">H", body, 0)
    offset = 2 + size + 1  # protocol name, version
    flags = body[offset]
    offset += 1 + 2  # flags, keep alive
    props, offset = _read_properties(body, offset)
    (size,) = struct.unpack_from(">H", body, offset)
    client_id = body[offset + 2 : offset + 2 + size].decode()
    return {"client_id": client_id, "properties": props, "flags": flags}


def parse_auth(body: bytes) -> Dict[str, Any]:
    """The reason code and properties of an AUTH's body."""
    if not body:
        return {"reason": 0, "properties": {}}
    props, _ = _read_properties(body, 1)
    return {"reason": body[0], "properties": props}


class Peer:
    """One accepted connection, read a packet at a time."""

    def __init__(self, conn: socket.socket) -> None:
        self.conn = conn

    def _exactly(self, count: int) -> bytes:
        data = b""
        while len(data) < count:
            chunk = self.conn.recv(count - len(data))
            if not chunk:
                raise EOFError("the client closed the connection")
            data += chunk
        return data

    def read(self) -> Tuple[int, int, bytes]:
        """The next packet as `(type, flags, body)`."""
        first = self._exactly(1)[0]
        length, shift = 0, 0
        while True:
            byte = self._exactly(1)[0]
            length |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
        return first >> 4, first & 0x0F, self._exactly(length)

    def send(self, data: bytes) -> None:
        self.conn.sendall(data)

    def drain(self) -> None:
        """Reads and ignores everything until the client closes."""
        try:
            while True:
                self.read()
        except (EOFError, OSError):
            pass


class Server:
    """A listener on a free loopback port that hands each connection to a
    script on a thread of its own. `wrap` turns the accepted socket into
    another (a TLS one); `failures` collects what a script raised, for the
    test to look at."""

    def __init__(self, script: Callable[[Peer], None], wrap: Optional[Callable[[socket.socket], socket.socket]] = None):
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self._listener.getsockname()[1]}"
        self._script = script
        self._wrap = wrap
        self.failures: List[BaseException] = []
        self.connections = 0
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        try:
            with conn:
                if self._wrap is not None:
                    conn = self._wrap(conn)
                self._script(Peer(conn))
        except BaseException as failure:  # noqa: BLE001 - kept for the test
            self.failures.append(failure)

    def close(self) -> None:
        self._listener.close()
