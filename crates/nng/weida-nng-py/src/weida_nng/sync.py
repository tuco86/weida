"""`weida_nng.sync`: SP for a Python program with no event loop.

```python
from weida_nng import SocketOptions, sync

options = SocketOptions(recv_timeout=5.0, send_timeout=5.0)
context = sync.Context()
server = sync.RepSocket(context, options)
server.listen("tcp://127.0.0.1:5555")
while True:
    request = server.recv()
    server.send(b"World")
```

It implements nothing: every operation is the one `weida_nng.asyncio` starts,
waited for by blocking the calling thread instead of awaiting, so REQ's
alternation and resend timer, the tag stacks, the survey deadline and the
full-queue actions are decided once, in the library, and the two surfaces cannot
disagree: a `sync` socket and an asyncio socket exchange a message. The classes
a caller *passes* are the same objects in both surfaces (`SocketOptions`, `Tls`,
`EndpointOptions`, `Message`) and so are the ones it gets back (`Broadcast`,
`PipeInfo`, `PipeEvent`) and the exception family; only the contexts, the
sockets and the pipe-event stream differ, because only they can: they block
where their asyncio counterparts return a coroutine.

The GIL is released while blocked, so one thread parked in `recv` does not stop
another, and the usual shape of a synchronous NNG program, one thread per socket
or one per context, is threads and not one. Ctrl-C ends a wait.

**A timeout is what makes a stall an exception.** `recv_timeout` and
`send_timeout` are the socket's options (NNG's `NNG_OPT_RECVTIMEO` and
`NNG_OPT_SENDTIMEO`), and NNG's default is to wait forever, which is a hang in a
synchronous program: every example here sets them.
"""

from typing import Iterator, Optional, Tuple

from weida_nng._connection import (
    Broadcasts,
    DiscardsLate,
    DropsOverTtl,
    DropsRequests,
    ContextBase,
    ContextHandle,
    EndpointBase,
    RawBase,
    RawReceives,
    Receives,
    Sends,
    Subscribes,
    TryReceives,
    TrySends,
    WithContexts,
    _device_op,
)
from weida_nng._convert import millis
from weida_nng._errors import Closed
from weida_nng._pipes import PipeEvent, PipeEventsBase
from weida_nng._values import Broadcast, EndpointOptions, Message

__all__ = [
    "BusSocket",
    "Context",
    "Pair0Socket",
    "Pair1Socket",
    "PipeEvents",
    "PubSocket",
    "PullSocket",
    "PushSocket",
    "RawSocket",
    "RepSocket",
    "ReplyContext",
    "ReqContext",
    "ReqSocket",
    "RespondentSocket",
    "SubSocket",
    "SurveyContext",
    "SurveyorSocket",
    "device",
]


class Context(ContextBase):
    """A context that owns its reactor, for a caller with no loop; `shutdown`
    blocks."""

    def shutdown(self) -> int:
        """Admits no further socket, then waits at most `close_budget` for the
        open ones to be closed. Returns how many were still open when it ran
        out. The GIL is released while waiting, as everywhere else here."""
        op = self._shutdown_op()
        if op is None:
            return self._outstanding or 0
        return self._finished(op.result())

    def __repr__(self) -> str:
        if self._shut:
            return f"<weida_nng.sync.Context closed max_sockets={self.max_sockets}>"
        return f"<weida_nng.sync.Context sockets={self.socket_count} max_sockets={self.max_sockets}>"


class PipeEvents(PipeEventsBase):
    """The stream of a socket's pipe events, from `socket.pipe_events()`,
    blocking.

    `for event in events:` yields every `PipeEvent` and ends when `close()` is
    called; `recv(timeout=...)` is the one-event form. Iterate it on a thread of
    its own: the thread that blocks in a dial or a listen on the socket, if it
    is also the only one that could answer an `add_pre` question, deadlocks the
    dial until the question's bound rejects the pipe."""

    def recv(self, *, timeout: Optional[float] = None) -> PipeEvent:
        """The next event, blocking until one arrives. `timeout` (seconds)
        ends the wait with `ETIMEDOUT` and leaves the queue alone: nothing was
        consumed, and the next call waits again. `Closed` once the queue was
        closed."""
        if timeout is not None:
            millis("timeout", timeout)
        return self._next(timeout)

    def __iter__(self) -> Iterator[PipeEvent]:
        return self

    def __next__(self) -> PipeEvent:
        try:
            return self._next(None)
        except Closed:
            raise StopIteration from None

    def __repr__(self) -> str:
        return "sync.PipeEvents()"


class _Endpoint:
    """What every socket of this surface adds to the endpoint base: the calls
    that block for a dial or a listen."""

    _events_class = PipeEvents

    def dial(self, url: str, options: Optional[EndpointOptions] = None) -> str:
        """`nng_dial()`: blocks until the peer's protocol header has arrived,
        bounded by the handshake timeout, and returns the URL. `options`
        (`EndpointOptions`) configure this dialler only."""
        return self._dialled(self._dial_op(url, options).result())  # type: ignore[attr-defined]

    def listen(self, url: str, options: Optional[EndpointOptions] = None) -> str:
        """`nng_listen()`: returns the endpoint actually bound. `options`
        (`EndpointOptions`) configure this listener only."""
        return self._listening(self._listen_op(url, options).result())  # type: ignore[attr-defined]

    def __repr__(self) -> str:
        return f"<weida_nng.sync.{type(self).__name__} {self.protocol} pipes={self.pipe_count}>"  # type: ignore[attr-defined]


class _Send:
    def send(self, body) -> None:
        """Sends one message, blocking until it is queued.

        Bounded by the socket's `send_timeout`; the expiry is `ETIMEDOUT`
        rather than a thread that never returns. The GIL is released while
        waiting."""
        self._send_op(body).result()  # type: ignore[attr-defined]


class _Recv:
    def recv(self) -> bytes:
        """Receives the next message body, blocking until one arrives.

        Bounded by the socket's `recv_timeout`; the expiry is `ETIMEDOUT`. The
        GIL is released while waiting, and Ctrl-C ends it."""
        return self._recv_blocking()  # type: ignore[attr-defined]


class _BroadcastSend:
    def send(self, body) -> Broadcast:
        """Sends one copy to every connected peer and reports what became of
        them. Never blocks."""
        return self._broadcast(body)  # type: ignore[attr-defined]


class _ContextRepr:
    def __repr__(self) -> str:
        return f"<weida_nng.sync.{type(self).__name__} id={self.id}>"  # type: ignore[attr-defined]


class ReqContext(_Send, _Recv, _ContextRepr, ContextHandle):
    """One REQ transaction, blocking."""

    _KIND = "req"


class ReplyContext(_Recv, _Send, _ContextRepr, ContextHandle):
    """One REP or RESPONDENT transaction, blocking."""

    _KIND = "rep"


class SurveyContext(_Send, _Recv, _ContextRepr, ContextHandle):
    """One survey, blocking, with its own deadline."""

    _KIND = "surveyor"


class ReqSocket(_Send, _Recv, _Endpoint, Sends, Receives, WithContexts, EndpointBase):
    """A REQ socket: send a request, then receive its reply."""

    _TYPE = "req"
    _CONTEXT_KIND = "req"
    _context_class = ReqContext


class RepSocket(_Recv, _Send, _Endpoint, DropsRequests, Sends, Receives, WithContexts, EndpointBase):
    """A REP socket: receive a request, then answer it."""

    _TYPE = "rep"
    _CONTEXT_KIND = "rep"
    _context_class = ReplyContext


class PushSocket(_Send, _Endpoint, TrySends, EndpointBase):
    """A PUSH socket: round-robin over the peers that can take a message."""

    _TYPE = "push"


class PullSocket(_Recv, _Endpoint, TryReceives, EndpointBase):
    """A PULL socket: the fair-queued sink of a pipeline."""

    _TYPE = "pull"


class PubSocket(_BroadcastSend, _Endpoint, Broadcasts, EndpointBase):
    """A PUB socket: one copy to every subscriber, best effort."""

    _TYPE = "pub"


class SubSocket(_Recv, _Endpoint, Subscribes, TryReceives, EndpointBase):
    """A SUB socket: receive only what matches a subscription."""

    _TYPE = "sub"


class Pair0Socket(_Send, _Recv, _Endpoint, TrySends, TryReceives, EndpointBase):
    """A PAIR v0 socket: one peer at a time, no protocol header."""

    _TYPE = "pair0"


class Pair1Socket(_Send, _Recv, _Endpoint, DropsOverTtl, TrySends, Receives, EndpointBase):
    """A PAIR v1 socket: one peer at a time, with a hop count."""

    _TYPE = "pair1"


class SurveyorSocket(_Send, _Recv, _Endpoint, DiscardsLate, Sends, Receives, WithContexts, EndpointBase):
    """A SURVEYOR socket: broadcast, then collect until the deadline."""

    _TYPE = "surveyor"
    _CONTEXT_KIND = "surveyor"
    _context_class = SurveyContext


class RespondentSocket(_Recv, _Send, _Endpoint, DropsRequests, Sends, Receives, WithContexts, EndpointBase):
    """A RESPONDENT socket: receive a survey, then answer it."""

    _TYPE = "respondent"
    _CONTEXT_KIND = "respondent"
    _context_class = ReplyContext


class BusSocket(_BroadcastSend, _Recv, _Endpoint, Broadcasts, TryReceives, EndpointBase):
    """A BUS socket: one hop, best effort, to every connected peer."""

    _TYPE = "bus"


class RawSocket(_Endpoint, RawReceives, RawBase):
    """A raw socket of one protocol, blocking: see `weida_nng.RawSocket`."""

    def send(self, message: Message) -> int:
        """Sends `message` to whichever pipe the protocol picks and returns that
        pipe's id."""
        return self._send_op(message).result()[0]

    def send_to(self, pipe: int, message: Message) -> None:
        """Sends `message` to the pipe named by `pipe`."""
        self._send_to_op(pipe, message).result()

    def recv(self) -> Tuple[int, Message]:
        """Receives the next message, whole, as `(pipe, Message)`."""
        return self._recv_blocking()


def device(first: RawSocket, second: RawSocket) -> Tuple[int, int]:
    """Forwards messages between two raw sockets until either is closed, and
    returns `(forwarded, dropped)`. `ENOTSUP` when the protocols do not pair."""
    forwarded, dropped = _device_op(first, second).result()
    return forwarded, dropped
