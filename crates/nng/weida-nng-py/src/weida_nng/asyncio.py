"""The asyncio surface: every call that can wait is a coroutine, driven on the
reactor the context owns; nothing blocks the event loop and nothing holds the
GIL while waiting.

```python
import asyncio
import weida_nng

async def main():
    context = weida_nng.Context()
    server = weida_nng.RepSocket(context)
    client = weida_nng.ReqSocket(context)
    url = await server.listen("tcp://127.0.0.1:0")   # the chosen port
    await client.dial(url)

    await client.send(b"Hello")
    assert await server.recv() == b"Hello"
    await server.send(b"World")
    assert await client.recv() == b"World"

    await context.shutdown()

asyncio.run(main())
```

Two coroutines may use one socket at the same time: a receive parked on an
empty socket does not hold it against a send. Where a protocol *does* need one
transaction at a time it says so per context, with `ESTATE`, which is why
`socket.context()` exists and why concurrent requests are concurrent rather
than queued.

A cancelled task cancels the operation underneath, and a cancelled receive
loses nothing: a message the receive had taken in the instant of the cancel is
read first by the next one. `weida_nng.Context` and the eleven socket classes
are the classes of this module, so `weida_nng.asyncio` is also where to import
them by their full name.
"""

from typing import AsyncIterator, Optional, Tuple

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
    """A context that owns its reactor; `shutdown` is a coroutine."""

    async def shutdown(self) -> int:
        """Admits no further socket, then waits at most `close_budget` for the
        open ones to be closed.

        Returns how many sockets were still open when the budget ran out: a
        number to log or retry against, not an exception, because a peer that
        will not go away is not this call's failure."""
        op = self._shutdown_op()
        if op is None:
            return self._outstanding or 0
        return self._finished(await op.result_async())

    def __repr__(self) -> str:
        if self._shut:
            return f"<weida_nng.Context closed max_sockets={self.max_sockets}>"
        return f"<weida_nng.Context sockets={self.socket_count} max_sockets={self.max_sockets}>"


class PipeEvents(PipeEventsBase):
    """The stream of a socket's pipe events, from `socket.pipe_events()`.

    `async for event in events:` yields every `PipeEvent`: `add_pre` questions
    to answer (`event.accept()`, `event.reject(cause)`) and the `add_post` and
    `rem_post` events that are told. The iteration ends when `close()` is
    called. Iterate it in a task of its own: a task that awaits a dial or a
    listen on the socket and is also the only one that could answer deadlocks
    the dial until the question's bound rejects the pipe. Cancelling a receive
    loses nothing."""

    def __aiter__(self) -> AsyncIterator[PipeEvent]:
        return self

    async def __anext__(self) -> PipeEvent:
        try:
            return await self._next_async()
        except Closed:
            raise StopAsyncIteration from None

    async def next_event(self) -> PipeEvent:
        """The next event. `Closed` once the queue was closed."""
        return await self._next_async()

    def __repr__(self) -> str:
        return "PipeEvents()"


class _Endpoint:
    """What every socket of this surface adds to the endpoint base: the
    coroutines that wait for a dial or a listen."""

    _events_class = PipeEvents

    async def dial(self, url: str, options: Optional[EndpointOptions] = None) -> str:
        """Dials `url` and returns once the peer's protocol header has arrived,
        which is what NNG's synchronous `nng_dial` does, and the URL.

        Unlike NNG's, the wait costs no thread and is bounded by the socket's
        handshake timeout. `options` (`EndpointOptions`) configure this dialler
        only."""
        return self._dialled(await self._dial_op(url, options).result_async())  # type: ignore[attr-defined]

    async def listen(self, url: str, options: Optional[EndpointOptions] = None) -> str:
        """Listens on `url` and returns the endpoint actually bound, which is
        the only way to learn a wildcard port. `options` (`EndpointOptions`)
        configure this listener only."""
        return self._listening(await self._listen_op(url, options).result_async())  # type: ignore[attr-defined]

    def __repr__(self) -> str:
        return f"<weida_nng.{type(self).__name__} {self.protocol} pipes={self.pipe_count}>"  # type: ignore[attr-defined]


class _Send:
    async def send(self, body) -> None:
        """Sends one message, whole.

        Bounded by `send_timeout`; the expiry is `ETIMEDOUT` and the message is
        still the caller's. A cancelled task leaves the socket usable, and a
        message not yet queued is withdrawn."""
        await self._send_op(body).result_async()  # type: ignore[attr-defined]


class _Recv:
    async def recv(self) -> bytes:
        """Receives the next message body, whole.

        Bounded by `recv_timeout`; the expiry is `ETIMEDOUT`. A cancelled task
        leaves the socket usable, and a message the receive had already taken
        when the task was cancelled is read first by the next receive."""
        return await self._recv_async()  # type: ignore[attr-defined]


class _BroadcastSend:
    async def send(self, body) -> Broadcast:
        """Sends one copy to every connected peer and reports what became of
        them.

        This protocol is best effort: a peer whose queue is full has its copy
        discarded and the send still succeeds, so the answer is a `Broadcast`
        counting both: the only place that number exists."""
        return self._broadcast(body)  # type: ignore[attr-defined]


class _ContextRepr:
    def __repr__(self) -> str:
        return f"<weida_nng.{type(self).__name__} id={self.id}>"  # type: ignore[attr-defined]


class ReqContext(_Send, _Recv, _ContextRepr, ContextHandle):
    """One REQ transaction: send a request, then receive its reply.

    The request id is this context's, so two contexts on one socket may have
    two requests outstanding and each reply finds its own."""

    _KIND = "req"


class ReplyContext(_Recv, _Send, _ContextRepr, ContextHandle):
    """One REP or RESPONDENT transaction: receive, then answer what was
    received. The two protocols are one machine and therefore one class.

    An answer nobody asked for is `ESTATE`, which is the protocol's own refusal
    and is per context rather than per socket."""

    _KIND = "rep"


class SurveyContext(_Send, _Recv, _ContextRepr, ContextHandle):
    """One survey: broadcast, then collect until this context's own deadline
    expires with `ETIMEDOUT`. The deadline starts at the send, so two contexts
    surveying at different moments expire at different moments."""

    _KIND = "surveyor"


class ReqSocket(_Send, _Recv, _Endpoint, Sends, Receives, WithContexts, EndpointBase):
    """A REQ socket: send a request, then receive its reply.

    The socket's own `send` and `recv` are one implicit context, as NNG's are.
    `context()` opens more, and several contexts on one socket run their
    transactions in parallel."""

    _TYPE = "req"
    _CONTEXT_KIND = "req"
    _context_class = ReqContext


class RepSocket(_Recv, _Send, _Endpoint, DropsRequests, Sends, Receives, WithContexts, EndpointBase):
    """A REP socket: receive a request, then answer it. The tag stack of the
    request is remembered and written back in front of the reply, which is how
    an answer finds its way home through any number of devices."""

    _TYPE = "rep"
    _CONTEXT_KIND = "rep"
    _context_class = ReplyContext


class PushSocket(_Send, _Endpoint, TrySends, EndpointBase):
    """A PUSH socket: send only, round-robin over the peers that can take a
    message now. A PUSH never discards: with no eligible peer the send waits
    and then reports `ETIMEDOUT`."""

    _TYPE = "push"


class PullSocket(_Recv, _Endpoint, TryReceives, EndpointBase):
    """A PULL socket: receive only, fair-queued over its pipes."""

    _TYPE = "pull"


class PubSocket(_BroadcastSend, _Endpoint, Broadcasts, EndpointBase):
    """A PUB socket: send only, one copy to every subscriber. There is no
    filtering here, because SP filters at the receiver: every subscriber gets
    every publication and drops what it did not ask for."""

    _TYPE = "pub"


class SubSocket(_Recv, _Endpoint, Subscribes, TryReceives, EndpointBase):
    """A SUB socket: receive only, and only what matches a subscription."""

    _TYPE = "sub"


class Pair0Socket(_Send, _Recv, _Endpoint, TrySends, TryReceives, EndpointBase):
    """A PAIR v0 socket: one peer at a time, in both directions. No protocol
    header at all, which is what makes v0 the legacy-compatible choice."""

    _TYPE = "pair0"


class Pair1Socket(_Send, _Recv, _Endpoint, DropsOverTtl, TrySends, Receives, EndpointBase):
    """A PAIR v1 socket: one peer at a time, with a hop count. The 32-bit
    hop-count word in front of the body is what makes a forwarding topology
    safe: a message past `max_ttl` hops is dropped and the pipe is kept."""

    _TYPE = "pair1"


class SurveyorSocket(_Send, _Recv, _Endpoint, DiscardsLate, Sends, Receives, WithContexts, EndpointBase):
    """A SURVEYOR socket: broadcast a survey, then collect answers until the
    deadline. The deadline starts at the send and runs for `survey_time`; when
    it expires the collect reports `ETIMEDOUT`, which is indistinguishable from
    silence because that is all SP gives a surveyor."""

    _TYPE = "surveyor"
    _CONTEXT_KIND = "surveyor"
    _context_class = SurveyContext


class RespondentSocket(_Recv, _Send, _Endpoint, DropsRequests, Sends, Receives, WithContexts, EndpointBase):
    """A RESPONDENT socket: receive a survey, then answer it, or do not, which
    SP treats as absence rather than failure."""

    _TYPE = "respondent"
    _CONTEXT_KIND = "respondent"
    _context_class = ReplyContext


class BusSocket(_BroadcastSend, _Recv, _Endpoint, Broadcasts, TryReceives, EndpointBase):
    """A BUS socket: one hop, best effort, to every directly connected peer. A
    mesh must be fully connected for every node to see a message."""

    _TYPE = "bus"


class RawSocket(_Endpoint, RawReceives, RawBase):
    """A raw socket of one protocol: the protocol header is the application's.

    `RawSocket(context, "req")` (or `"pair1"`, ...; the names of
    `weida_nng.PROTOCOLS`) takes and gives `Message` values, header and body,
    and names a pipe by its id. It is the building block of a forwarder:
    `device(first, second)` forwards between two of them. There are no
    contexts on a raw socket."""

    async def send(self, message: Message) -> int:
        """Sends `message` to whichever pipe the protocol picks and returns that
        pipe's id."""
        return (await self._send_op(message).result_async())[0]

    async def send_to(self, pipe: int, message: Message) -> None:
        """Sends `message` to the pipe named by `pipe`."""
        await self._send_to_op(pipe, message).result_async()

    async def recv(self) -> Tuple[int, Message]:
        """Receives the next message, whole, as `(pipe, Message)`: the body
        exactly as it arrived behind its header."""
        return await self._recv_async()


async def device(first: RawSocket, second: RawSocket) -> Tuple[int, int]:
    """Forwards messages between two raw sockets until either is closed, and
    returns `(forwarded, dropped)`. `ENOTSUP` when the protocols do not pair.
    Cancelling it stops the forwarding."""
    forwarded, dropped = await _device_op(first, second).result_async()
    return forwarded, dropped
