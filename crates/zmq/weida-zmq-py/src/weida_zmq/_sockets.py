"""The eleven stable socket types, and the ten halves `split` makes, as data
and as the base classes the two surfaces build their classes on.

libzmq has one `Socket` type and a constant to say what it is; this package
has eleven classes, because the patterns are not interchangeable and a type
error at construction beats `ENOTSUP` at the first send. A PUB has no `recv`
because a PUB cannot receive, rather than having one that always fails.

`SOCKETS` and `HALVES` say which of five shapes each type has, as
`zmq_socket(3)`'s "action in mute state" column tells them apart:

| Flag | Socket types | What a full queue does |
| --- | --- | --- |
| `transmit` | REQ, DEALER, PUSH, PAIR | Blocks, bounded by `ZMQ_SNDTIMEO`; never discards. |
| `report` | REP, ROUTER | Drops, and says so: the drop is the return value. |
| `publish` / `upstream` | PUB, XPUB, XSUB | Fans out to the matching subscribers, dropping for any whose queue is full. A publisher never blocks. |
| `recv` | everything except PUB and PUSH | Blocks, bounded by `ZMQ_RCVTIMEO`. |

`asyncio.py` and `sync.py` add the waiting to these, and nothing else: no
protocol behaviour is decided in Python (REQ's alternation, the mute actions,
ROUTER's routing table and the timeouts are the library's).

# One operation at a time, per socket object

The C layer serialises the callers of one socket (docs/c/zmq.md, "Sockets and
threads"), and a receive that waits is cancelled by any other call on the
socket, so a coroutine may park in `recv` and another may `connect` or
`subscribe`. What it does not allow is a *send* that waits for room while a
receive is parked on the same object: a send is an op that holds the socket
until it is done. Where the two directions are independent, `split()` hands
out a sending and a receiving half onto the same connections, usable from two
coroutines at once. REQ and REP have no halves: their two directions
alternate, which a split would promise away.
"""

import collections
from typing import Callable, Deque, Dict, List, NamedTuple, Optional, Tuple

from weida_zmq._context import ContextBase
from weida_zmq._convert import byte_args, c_string, text
from weida_zmq._errors import EINVAL, check, telling_the_library_apart
from weida_zmq._handle import Handle
from weida_zmq._identity import Peer
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Op, Spec
from weida_zmq._options import SocketOptions
from weida_zmq._values import Multipart, from_c
from weida_zmq._wait import held



class SocketShape(NamedTuple):
    """One socket type: its Python name, the type it announces in its ZMTP
    `READY`, the stem of its C functions, its shapes, the halves it splits
    into (send half, receive half) and whether it can be a device end."""

    name: str
    kind: str
    stem: str
    flags: Tuple[str, ...]
    doc: str
    halves: Optional[Tuple[str, str]] = None
    device: bool = True
    # The C function of the publish shape: PUB and XPUB `publish`, XSUB `send`.
    publishes_as: str = "publish"


class HalfShape(NamedTuple):
    name: str
    stem: str
    flags: Tuple[str, ...]
    doc: str
    publishes_as: str = "publish"


SOCKETS: Tuple[SocketShape, ...] = (
    SocketShape("ReqSocket", "REQ", "req_socket", ("transmit", "recv"),
                "A REQ socket: one request out, one reply in, in that order (`EFSM` otherwise).",
                device=False),
    SocketShape("RepSocket", "REP", "rep_socket", ("report", "recv"),
                "A REP socket: one request in, one reply out, with the envelope kept between them.",
                device=False),
    SocketShape("DealerSocket", "DEALER", "dealer_socket", ("transmit", "recv", "split"),
                "A DEALER socket: request-reply without the lockstep, round-robin out and fair-queued in.",
                halves=("DealerSend", "DealerRecv")),
    SocketShape("RouterSocket", "ROUTER", "router_socket", ("report", "report_now", "recv", "split"),
                "A ROUTER socket: every message carries the peer's routing id as its first frame.",
                halves=("RouterSend", "RouterRecv")),
    SocketShape("PubSocket", "PUB", "pub_socket", ("publish",),
                "A PUB socket: publisher-side prefix matching, and a drop rather than a block at the high-water mark."),
    SocketShape("SubSocket", "SUB", "sub_socket", ("recv", "subscribe"),
                "A SUB socket: nothing arrives until something is subscribed to."),
    SocketShape("XPubSocket", "XPUB", "xpub_socket", ("publish", "recv", "subscribe", "split"),
                "An XPUB socket: PUB, with its subscribers' subscriptions delivered to the application.",
                halves=("XPubPublish", "XPubRecv")),
    SocketShape("XSubSocket", "XSUB", "xsub_socket", ("publish", "recv", "subscribe", "split"),
                "An XSUB socket: SUB, with subscriptions sent upstream as messages.",
                halves=("XSubSend", "XSubRecv"), publishes_as="send"),
    SocketShape("PushSocket", "PUSH", "push_socket", ("transmit",),
                "A PUSH socket: round-robin over the workers with room, blocking rather than discarding."),
    SocketShape("PullSocket", "PULL", "pull_socket", ("recv",),
                "A PULL socket: the fair-queued sink of a pipeline."),
    SocketShape("PairSocket", "PAIR", "pair_socket", ("transmit", "recv", "split"),
                "A PAIR socket: exactly one peer, no reconnection, no routing.",
                halves=("PairSend", "PairRecv")),
)  # fmt: skip

HALVES: Tuple[HalfShape, ...] = (
    HalfShape("DealerSend", "dealer_send", ("transmit",), "The sending half of a split DealerSocket."),
    HalfShape("DealerRecv", "dealer_recv", ("recv",), "The receiving half of a split DealerSocket."),
    HalfShape("RouterSend", "router_send", ("report", "report_now"),
              "The sending half of a split RouterSocket: the first frame is the routing id."),
    HalfShape("RouterRecv", "router_recv", ("recv",),
              "The receiving half of a split RouterSocket: every message carries the peer's routing id."),
    HalfShape("PairSend", "pair_send", ("transmit",), "The sending half of a split PairSocket."),
    HalfShape("PairRecv", "pair_recv", ("recv",), "The receiving half of a split PairSocket."),
    HalfShape("XPubPublish", "xpub_publish", ("publish",), "The publishing half of a split XPubSocket."),
    HalfShape("XPubRecv", "xpub_recv", ("recv", "subscribe"),
              "The receiving half of a split XPubSocket: subscriptions arrive here, and "
              "`subscribe`/`unsubscribe` act on the subscriber that spoke last."),
    HalfShape("XSubSend", "xsub_send", ("publish", "subscribe"),
              "The sending half of a split XSubSocket: subscriptions and upstream messages.",
              publishes_as="send"),
    HalfShape("XSubRecv", "xsub_recv", ("recv",), "The receiving half of a split XSubSocket."),
)  # fmt: skip

SHAPES: Dict[str, SocketShape] = {shape.name: shape for shape in SOCKETS}


class Port(Handle):
    """What a socket and a half have in common: the C functions named by
    their stem, and the receive side, which keeps what a cancelled receive
    took."""

    _stem: str = ""
    _kind: str = ""
    _shape: Optional[SocketShape] = None
    _functions: Dict[str, Callable]

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls._functions = {}
        cls._specs = {}

    def __init__(self, ptr) -> None:
        super().__init__(ptr, self._fn("drop"))
        # What a receive took in the instant its waiter was cancelled (R3a:
        # the library lost nothing, Python still can): handed out first by
        # the next receive.
        self._kept: Deque = collections.deque()

    @classmethod
    def _fn(cls, name: str) -> Callable:
        try:
            return cls._functions[name]
        except KeyError:
            function = cls._functions[name] = getattr(lib, f"weida_zmq_{cls._stem}_{name}")
            return function

    @classmethod
    def _spec(cls, method: str, outs: Tuple[str, ...] = ()) -> Spec:
        """The op of `method` (`bind`, `send`)."""
        try:
            return cls._specs[method]
        except KeyError:
            stem = f"weida_zmq_{cls._stem}_{method}"
            spec = cls._specs[method] = Spec(f"{stem}_op", stem, outs)
            return spec

    # -- the receive side --------------------------------------------------

    def _recv_attempt(self):
        out = ffi.new("weida_zmq_message **")
        receive = self._fn("recv")
        return out, telling_the_library_apart(lambda ms: held(receive, self, ms, out))

    def _keep(self, ptr) -> None:
        """Keeps a message that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append(ffi.gc(ptr, lib.weida_zmq_message_drop))

    def _kept_message(self) -> Optional[Multipart]:
        try:
            ptr = self._kept.popleft()
        except IndexError:
            return None
        ffi.gc(ptr, None)
        return from_c(ptr)

    def _take_now(self) -> Multipart:
        """`ZMQ_DONTWAIT`: the message if one is queued, `EAGAIN` if not."""
        kept = self._kept_message()
        if kept is not None:
            return kept
        out, attempt = self._recv_attempt()
        check(attempt(0))
        return from_c(out[0])

    def __repr__(self) -> str:
        return f"<weida_zmq.{type(self).__name__}>"


def endpoint_text(ptr) -> str:
    """The text of an endpoint handle, which is dropped."""
    try:
        return text(lib.weida_zmq_endpoint_text, ptr) or ""
    finally:
        lib.weida_zmq_endpoint_drop(ptr)


def peers_of(ptr) -> List[Peer]:
    """The snapshot of a `weida_zmq_peers` list, which is dropped."""
    try:
        peers = []
        for index in range(lib.weida_zmq_peers_len(ptr)):
            out = ffi.new("weida_zmq_peer **")
            check(lib.weida_zmq_peers_at(ptr, index, out))
            try:
                peers.append(Peer(out[0]))
            finally:
                lib.weida_zmq_peer_drop(out[0])
        return peers
    finally:
        lib.weida_zmq_peers_drop(ptr)


class SocketBase(Port):
    """A socket of one of the eleven types: the endpoint surface every socket
    has. Everything that waits is added by a surface."""

    def __init__(self, context: ContextBase, options: Optional[SocketOptions] = None) -> None:
        """Opens the socket on `context`, against its `ZMQ_MAX_SOCKETS`
        ceiling, with `options` if any are given.

        Every option is honoured or refused **here**, where it is configured:
        a `ZMQ_SUBSCRIBE` set on a socket type that has no subscriptions fails
        at this line rather than silently doing nothing."""
        if not isinstance(context, ContextBase):
            raise TypeError("a socket is made on a Context")
        if options is not None and not isinstance(options, SocketOptions):
            raise TypeError("options is a SocketOptions")
        out = ffi.new(f"weida_zmq_{self._stem} **")
        check(held(self._fn("new"), context, ffi.NULL if options is None else options._ptr, out))
        super().__init__(out[0])
        if options is not None and options.subscriptions:
            try:
                self._apply_subscriptions(options.subscriptions)
            except BaseException:
                self.drop()
                raise

    def _apply_subscriptions(self, wanted) -> None:
        if "subscribe" not in type(self)._shape.flags:
            raise EINVAL(
                "ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; "
                f"{type(self).__name__} has no subscriptions, and libzmq refuses them here too"
            )
        for prefix, add in wanted:
            data, length = byte_args(prefix)
            check(held(self._fn("subscribe" if add else "unsubscribe"), self, data, length))

    @property
    def socket_type(self) -> str:
        """The socket type this socket announces in its ZMTP `READY`."""
        return self._kind

    def _bind_op(self, endpoint: str):
        return held(Op.start, self._spec("bind", ("weida_zmq_endpoint **",)), self, c_string("endpoint", endpoint))

    def _device(self):
        """This socket as the type-erased end of a device."""
        out = ffi.new("weida_zmq_device **")
        check(held(self._fn("as_device"), self, out))
        return ffi.gc(out[0], lib.weida_zmq_device_drop)

    def __repr__(self) -> str:
        return f"<weida_zmq.{self._surface}{type(self).__name__} {self._kind}>"

    _surface = ""


__all__ = ["HALVES", "SOCKETS", "SHAPES", "HalfShape", "Port", "SocketBase", "SocketShape", "endpoint_text", "peers_of"]
