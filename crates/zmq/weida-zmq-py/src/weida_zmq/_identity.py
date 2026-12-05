"""The three ZeroMQ identities, as three Python types that convert to nothing.

A CURVE key, a routing id and a ZAP user id are **different claims about
different things**, and decision 0013 section 4.4 item 6 keeps them apart from
weida's proved identities: no conversion between the two groups exists in
this workspace, and none may be added. Here the rule is structural: this
package has no weida identity to convert to, and what the three types have is
the one conversion each that is honest, bytes in and bytes out under their own
name.

| Type | What it is | What it is not |
| --- | --- | --- |
| `CurveKey` | 32 octets of X25519, or 40 characters of Z85 | a proof of anything until a handshake uses it |
| `RoutingId` | 1-255 self-asserted octets with a nonzero first one | authenticated: a peer picks its own |
| `ZapUserId` | whatever string a ZAP handler chose for a 200 | a weida principal, or a routing id |
"""

import hashlib
import hmac
import os
from typing import Optional, Tuple

from weida_zmq._convert import binary, byte_args, raw, text
from weida_zmq._errors import EINVAL, check
from weida_zmq._native import ffi, lib

# The key every `CurveKey`'s `hash()` is computed under, drawn once per
# process: `hash(key)` is then a value that equal keys share and that says
# nothing about the octets, however many of them a log, a `dict` ordering or
# a debugging print shows. (Hashing the octets themselves would publish 64
# bits of a secret key the first time one was used as a `dict` key.)
_HASH_KEY = os.urandom(16)


class CurveKey:
    """A CURVE key: 32 octets, taken as bytes or as 40 characters of Z85.

    One type for both halves of a pair, as libzmq has one option type for
    `ZMQ_CURVE_PUBLICKEY`, `ZMQ_CURVE_SECRETKEY` and `ZMQ_CURVE_SERVERKEY`:
    the octets do not say which role they are for.

    Because the type cannot know whether it holds a secret, it treats every
    key as one: `repr` and `str` name the type and print no octets, so a log
    line, a traceback, a REPL echo or an assertion diff cannot carry a secret
    key (`bytes` and `z85` are the deliberate way to write a key down);
    `hash` is keyed per process; and `==` looks at every octet however early
    two keys differ.
    """

    __slots__ = ("_octets",)

    def __init__(self, value) -> None:
        """`CurveKey(b"<32 octets>")` or `CurveKey("<40 characters of Z85>")`."""
        if isinstance(value, CurveKey):
            self._octets = value._octets
            return
        given = value.encode() if isinstance(value, str) else binary("a CURVE key", value)
        out = ffi.new("uint8_t[32]")
        data, length = byte_args(given)
        check(lib.weida_zmq_curve_public_key_parse(data, length, out))
        self._octets = bytes(out)

    @property
    def bytes(self) -> bytes:
        """The 32 octets."""
        return self._octets

    @property
    def z85(self) -> str:
        """The 40-character Z85 form, which is what a configuration file holds."""
        out = ffi.new("char[41]")
        check(lib.weida_zmq_curve_public_key_to_z85(self._octets, out))
        return ffi.string(out).decode()

    def public_key(self) -> "CurveKey":
        """The public key these octets derive, **treating them as a secret key**.

        X25519 derives a public key from a secret one, which is why libzmq's
        manual says a CURVE server "does not need to know its own public key"."""
        out = ffi.new("uint8_t[32]")
        data, length = byte_args(self._octets)
        check(lib.weida_zmq_curve_secret_key_public_key(data, length, out))
        return CurveKey(bytes(out))

    def __eq__(self, other) -> bool:
        if not isinstance(other, CurveKey):
            return False
        return hmac.compare_digest(self._octets, other._octets)

    def __hash__(self) -> int:
        digest = hashlib.blake2b(self._octets, key=_HASH_KEY, digest_size=8).digest()
        return int.from_bytes(digest, "little")

    def __repr__(self) -> str:
        return "<weida_zmq.CurveKey redacted>"


def curve_keypair() -> Tuple[CurveKey, CurveKey]:
    """A fresh CURVE key pair, `(public, secret)`, as `zmq_curve_keypair`
    returns."""
    public, secret = ffi.new("uint8_t[32]"), ffi.new("uint8_t[32]")
    check(lib.weida_zmq_curve_keypair(public, secret))
    return CurveKey(bytes(public)), CurveKey(bytes(secret))


class RoutingId:
    """`ZMQ_ROUTING_ID`: 1-255 octets a socket asserts about itself."""

    __slots__ = ("_octets",)

    def __init__(self, value) -> None:
        """`RoutingId(b"worker-3")`, refused here if it is empty, longer than
        255 octets, or starts with a zero octet, which libzmq reserves."""
        if isinstance(value, RoutingId):
            self._octets = value._octets
            return
        octets = binary("a routing id", value)
        if not 1 <= len(octets) <= lib.WEIDA_ZMQ_MAX_ROUTING_ID_BYTES:
            raise EINVAL(
                f"a routing id is 1 to {lib.WEIDA_ZMQ_MAX_ROUTING_ID_BYTES} octets, not {len(octets)}"
            )
        if octets[0] == 0:
            raise EINVAL("a routing id may not start with a zero octet: libzmq generates those itself")
        self._octets = octets

    @classmethod
    def _of(cls, octets: bytes) -> "RoutingId":
        """Wraps one the library produced, checked already."""
        value = cls.__new__(cls)
        value._octets = octets
        return value

    @property
    def bytes(self) -> bytes:
        """The octets, as they go on the wire."""
        return self._octets

    def __eq__(self, other) -> bool:
        if isinstance(other, RoutingId):
            return self._octets == other._octets
        if isinstance(other, (bytes, bytearray, memoryview)):
            return self._octets == bytes(other)
        return False

    def __hash__(self) -> int:
        return hash(self._octets)

    def __repr__(self) -> str:
        return f"<weida_zmq.RoutingId {self._octets.decode('utf-8', 'replace')}>"


class ZapUserId:
    """The user id a ZAP handler returned with a 200.

    A string a handler chose. It proves that *that handler* said yes, and
    nothing else: it is not a key, not a routing id and not a weida principal.
    """

    __slots__ = ("_text",)

    def __init__(self, text: str) -> None:
        """`ZapUserId("admin")`, for comparing with what a handler issued."""
        if not isinstance(text, str):
            raise TypeError("a ZAP user id is a str")
        self._text = text

    @property
    def text(self) -> str:
        """The string itself."""
        return self._text

    def __str__(self) -> str:
        return self._text

    def __eq__(self, other) -> bool:
        if isinstance(other, ZapUserId):
            return self._text == other._text
        if isinstance(other, str):
            return self._text == other
        return False

    def __hash__(self) -> int:
        return hash(self._text)

    def __repr__(self) -> str:
        return f"<weida_zmq.ZapUserId {self._text}>"


class Peer:
    """One of a socket's peers, as a snapshot.

    "Application code cannot manipulate individual underlying connections",
    but it can read what the library knows about one: what the peer
    announced, what a ZAP handler said about it, and what the kernel says
    about a local one."""

    __slots__ = (
        "id", "connected", "announced", "attempts", "endpoint", "routing_id", "user_id", "credentials",
    )  # fmt: skip

    def __init__(self, ptr) -> None:
        self.id = lib.weida_zmq_peer_id(ptr)
        #: Whether a connection is up right now.
        self.connected = bool(lib.weida_zmq_peer_connected(ptr))
        #: Whether the handshake finished, which is when the routing id means
        #: anything.
        self.announced = bool(lib.weida_zmq_peer_announced(ptr))
        #: Connect attempts made for this peer, which is how a reconnect loop
        #: is visible without a monitor.
        self.attempts = lib.weida_zmq_peer_attempts(ptr)
        #: The endpoint this socket dialled, or `None` for a peer that
        #: arrived on a bound one.
        self.endpoint: Optional[str] = None
        endpoint = ffi.new("weida_zmq_endpoint **")
        if check(lib.weida_zmq_peer_endpoint(ptr, endpoint)) == 1:
            self.endpoint = text(lib.weida_zmq_endpoint_text, endpoint[0])
            lib.weida_zmq_endpoint_drop(endpoint[0])
        identity = raw(lib.weida_zmq_peer_identity, ptr)
        #: The identity this peer announced, if any.
        self.routing_id = None if identity is None else RoutingId._of(identity)
        user = text(lib.weida_zmq_peer_user_id, ptr)
        #: The user id a ZAP handler returned for this connection, if it was
        #: authorized.
        self.user_id = None if user is None else ZapUserId(user)
        uid, gid, pid = ffi.new("uint32_t *"), ffi.new("uint32_t *"), ffi.new("int64_t *")
        #: `(uid, gid, pid)` for an `ipc://` peer: the kernel's statement, and
        #: not an identity the peer asserted.
        self.credentials = None
        if check(lib.weida_zmq_peer_credentials(ptr, uid, gid, pid)) == 1:
            self.credentials = (uid[0], gid[0], None if pid[0] < 0 else pid[0])

    def __repr__(self) -> str:
        state = "connected" if self.connected else "disconnected"
        user = f" user={self.user_id.text}" if self.user_id is not None else ""
        return f"<weida_zmq.Peer {self.id} {state}{user}>"
