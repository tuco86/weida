"""The values that cross: a message, and what a send did with it.

`Multipart` is one value. ZMTP delivers a message "all frames or none", and
the zguide's corollary is that nothing goes on the wire until the last frame
is given to the socket, so a message here is a value handed over whole rather
than a sequence of calls that could be interrupted halfway (libzmq's
`ZMQ_SNDMORE` is the opposite bargain: a caller that forgets the final frame
leaves a half-built message in the socket). A `Multipart` is a sequence of
`bytes`: `len()`, `[0]`, iteration and equality against a plain list all
work, so `assert await sock.recv() == [b"Hello"]` reads the way a test should
while the value that crossed is still one message.

`Sent` and `Published` are reports, not booleans: `zmq_send` on a socket whose
mute action is *drop* (PUB, ROUTER, REP) returns success whether the message
was queued or thrown away, and a caller that counts them needs to tell them
apart.
"""

from typing import Iterable, Iterator, List, Sequence, Union

from weida_zmq._convert import binary, byte_args
from weida_zmq._errors import EINVAL, check
from weida_zmq._native import ffi, lib


class Multipart:
    """One ZeroMQ message: one or more frames, sent and received atomically."""

    __slots__ = ("_frames",)

    def __init__(self, *frames) -> None:
        """`Multipart(b"one", b"two")`, or `Multipart([b"one", b"two"])`.

        A message of no frames does not exist (the smallest one is a single
        empty frame, which is the envelope delimiter), so an empty call is
        `EINVAL` rather than a value that fails later on the wire."""
        if len(frames) == 1 and not isinstance(frames[0], (bytes, bytearray, memoryview)):
            frames = tuple(frames[0]) if not isinstance(frames[0], str) else frames
        collected = tuple(binary("a frame", frame) for frame in frames)
        if not collected:
            raise EINVAL("a message has at least one frame; the smallest one is a single empty frame")
        self._frames = collected

    @classmethod
    def _of(cls, frames: Sequence[bytes]) -> "Multipart":
        """Wraps frames the library produced, checked already."""
        message = cls.__new__(cls)
        message._frames = tuple(frames)
        return message

    @property
    def frames(self) -> List[bytes]:
        """The frames, in order, as a list of `bytes`."""
        return list(self._frames)

    def __len__(self) -> int:
        return len(self._frames)

    def __getitem__(self, index):
        return list(self._frames[index]) if isinstance(index, slice) else self._frames[index]

    def __iter__(self) -> Iterator[bytes]:
        return iter(self._frames)

    def __eq__(self, other) -> bool:
        """Equal to another `Multipart`, and to any sequence of `bytes` with
        the same frames, which is what makes a test read as one."""
        if isinstance(other, Multipart):
            return self._frames == other._frames
        if isinstance(other, (list, tuple)):
            return all(isinstance(f, bytes) for f in other) and self._frames == tuple(other)
        return False

    def __hash__(self) -> int:
        return hash(self._frames)

    def __repr__(self) -> str:
        sizes = ", ".join(str(len(frame)) for frame in self._frames)
        return f"<weida_zmq.Multipart {len(self._frames)} frame(s), bytes: [{sizes}]>"


Message = Union[Multipart, bytes, bytearray, memoryview, Iterable[bytes]]


def message_from(message: Message) -> Multipart:
    """Takes a message from Python: a `Multipart`, one `bytes` frame, or an
    iterable of frames."""
    if isinstance(message, Multipart):
        return message
    if isinstance(message, (bytes, bytearray, memoryview)):
        return Multipart._of((binary("a message", message),))
    if isinstance(message, str):
        raise TypeError("a message is bytes-like, not str: encode it first")
    try:
        frames = list(message)
    except TypeError:
        raise TypeError(f"a message is a Multipart, bytes or an iterable of bytes, not {type(message).__name__}") from None
    return Multipart(frames) if frames else Multipart()


def to_c(message: Message):
    """A C message handle holding `message`'s frames, released by the garbage
    collector. A send copies it, so it is the caller's again afterwards."""
    frames = message_from(message)._frames
    out = ffi.new("weida_zmq_message **")
    if len(frames) == 1:
        data, length = byte_args(frames[0])
        check(lib.weida_zmq_message_single(data, length, out))
        return ffi.gc(out[0], lib.weida_zmq_message_drop)
    check(lib.weida_zmq_message_new(out))
    handle = ffi.gc(out[0], lib.weida_zmq_message_drop)
    for frame in frames:
        data, length = byte_args(frame)
        check(lib.weida_zmq_message_add_frame(handle, data, length))
    return handle


def from_c(ptr) -> Multipart:
    """Copies a received message handle out and drops it."""
    try:
        length = ffi.new("size_t *")
        frames = []
        for index in range(lib.weida_zmq_message_len(ptr)):
            data = lib.weida_zmq_message_frame_data(ptr, index, length)
            frames.append(b"" if data == ffi.NULL else ffi.buffer(data, length[0])[:])
        return Multipart._of(frames)
    finally:
        lib.weida_zmq_message_drop(ptr)


class Sent:
    """What a send did on a socket type that drops rather than blocks."""

    __slots__ = ("queued",)

    def __init__(self, queued: bool) -> None:
        self.queued = queued

    @property
    def dropped(self) -> bool:
        """Whether the message was thrown away because the queue was full,
        or the peer was gone. Nothing will retry it; that is what this
        socket type's mute action means."""
        return not self.queued

    def __bool__(self) -> bool:
        return self.queued

    def __repr__(self) -> str:
        return "<weida_zmq.Sent queued>" if self.queued else "<weida_zmq.Sent dropped>"


class Published:
    """What a publish reached."""

    __slots__ = ("delivered", "dropped", "unmatched")

    def __init__(self, delivered: int, dropped: int, unmatched: int = 0) -> None:
        #: Subscribers whose queue took a copy.
        self.delivered = delivered
        #: Subscribers that matched but whose queue was full, so their copy
        #: was dropped: a publisher never blocks.
        self.dropped = dropped
        #: Peers whose subscriptions did not match.
        self.unmatched = unmatched

    @classmethod
    def _of(cls, c) -> "Published":
        return cls(c.delivered, c.dropped, c.unmatched)

    def __repr__(self) -> str:
        return f"<weida_zmq.Published delivered={self.delivered} dropped={self.dropped}>"


class Discarded:
    """What a `disconnect` threw away, in messages, in both directions."""

    __slots__ = ("outgoing", "incoming")

    def __init__(self, outgoing: int, incoming: int) -> None:
        #: Messages queued for the peer and never sent.
        self.outgoing = outgoing
        #: Messages received from the peer and never read.
        self.incoming = incoming

    def __repr__(self) -> str:
        return f"<weida_zmq.Discarded outgoing={self.outgoing} incoming={self.incoming}>"


class ProxyStatistics:
    """The counters `zmq_proxy_steerable`'s `STATISTICS` reports."""

    __slots__ = (
        "frontend_messages_in", "frontend_bytes_in", "frontend_messages_out", "frontend_bytes_out",
        "backend_messages_in", "backend_bytes_in", "backend_messages_out", "backend_bytes_out",
        "refused",
    )  # fmt: skip

    def __init__(self, c) -> None:
        self.frontend_messages_in = c.frontend_in_messages
        self.frontend_bytes_in = c.frontend_in_bytes
        self.frontend_messages_out = c.frontend_out_messages
        self.frontend_bytes_out = c.frontend_out_bytes
        self.backend_messages_in = c.backend_in_messages
        self.backend_bytes_in = c.backend_in_bytes
        self.backend_messages_out = c.backend_out_messages
        self.backend_bytes_out = c.backend_out_bytes
        self.refused = c.refused

    def __repr__(self) -> str:
        return (
            f"<weida_zmq.ProxyStatistics frontend in {self.frontend_messages_in}/{self.frontend_bytes_in} "
            f"out {self.frontend_messages_out}/{self.frontend_bytes_out}, backend in "
            f"{self.backend_messages_in}/{self.backend_bytes_in} out {self.backend_messages_out}/"
            f"{self.backend_bytes_out}>"
        )


def _event_names() -> dict:
    """libzmq's name of each event bit, minus the `ZMQ_EVENT_` prefix."""
    names = {}
    for name in dir(lib):
        if name.startswith("WEIDA_ZMQ_EVENT_"):
            names[getattr(lib, name)] = name[len("WEIDA_ZMQ_EVENT_"):]
    return names


_EVENT_NAMES = _event_names()


class MonitorEvent:
    """One `ZMQ_EVENT_*`, typed."""

    __slots__ = ("id", "endpoint", "reason", "value")

    def __init__(self, id: int, endpoint: str, reason: str, value: int) -> None:
        #: The `ZMQ_EVENT_*` bit.
        self.id = id
        #: The endpoint the event is about, as the application named it.
        self.endpoint = endpoint
        #: Why it failed, for the events that are failures; empty otherwise.
        #: libzmq's wire form carries a number in this position; the words
        #: are what a log needs.
        self.reason = reason
        #: libzmq's value field: the retry interval in milliseconds for
        #: `CONNECT_RETRIED`, and zero elsewhere.
        self.value = value

    @property
    def name(self) -> str:
        """libzmq's name without the prefix: `"CONNECTED"`, `"ACCEPTED"`..."""
        return _EVENT_NAMES.get(self.id, f"EVENT_{self.id:#x}")

    def __repr__(self) -> str:
        if not self.reason:
            return f"<weida_zmq.MonitorEvent {self.name} {self.endpoint}>"
        return f"<weida_zmq.MonitorEvent {self.name} {self.endpoint}: {self.reason}>"
