"""The asyncio surface: every call is a coroutine, driven on the reactor the
connection owns; nothing blocks the event loop and nothing holds the GIL while
waiting.

```python
import asyncio
import weida_nats

async def main():
    nats = await weida_nats.connect("127.0.0.1", 4222)

    orders = await nats.subscribe("orders.>")
    await nats.publish("orders.created", b"{}")
    message = await orders.next()
    assert message.subject_str == "orders.created"

    # The window is mandatory: a request API that can hang is a bug.
    reply = await nats.request("service.echo", b"ping", 2.0)
    assert reply.payload == b"ping"

    await nats.close()

asyncio.run(main())
```

A cancelled task cancels the operation underneath, and a receive cancelled
after its message was taken keeps that message for the next one.
`weida_nats.Connection`, `Subscription` and `Refusals` are the classes of this
module, so `weida_nats.asyncio` is also where to import them by their full
name.
"""

from typing import Any, AsyncIterator, List, Optional

from weida_nats._connection import ConnectionBase, new_core, no_ambient_reactor, start_connect
from weida_nats._convert import integer
from weida_nats._handle import Handle
from weida_nats._stream import RefusalsBase, SubscriptionBase
from weida_nats._values import Message, Refusal, State, TlsConfig

__all__ = ["Connection", "Refusals", "Subscription", "connect"]


class Subscription(SubscriptionBase):
    """One `SUB`, and an async iterator over what it receives.

    A subscription ends when it is unsubscribed, when an auto-unsubscribe
    count is reached, when the server refuses it or when the connection goes
    away. `next()` returns `None` then, and an `async for` ends: Python spells
    the end of an async iteration with `StopAsyncIteration`. `next()` itself
    returns `None` instead, because a caller who wrote `message = await
    subscription.next()` asked a question rather than started a loop.

    One reader at a time is served in turn: the library's receive takes the
    subscription's lock, and a cancelled receive gives the subscription back
    together with a message it had already taken.
    """

    def __aiter__(self) -> AsyncIterator[Message]:
        return self

    async def __anext__(self) -> Message:
        message = await self._next_async()
        if message is None:
            raise StopAsyncIteration
        return message

    async def next(self) -> Optional[Message]:
        """The next message, waiting for one, or `None` once the subscription
        has ended.

        Unbounded on purpose: the protocol gives a subscription no deadline,
        and a caller that wants one wraps this in `asyncio.wait_for`, which
        cancels it and gives the subscription back."""
        return await self._next_async()

    def try_next(self) -> Optional[Message]:
        """The next message if one is already queued, and `None` if not.

        Not a coroutine: there is nothing to await. It raises
        `BlockingIOError`, Python's own `EAGAIN`, when another coroutine is
        reading this subscription, because returning `None` would say "no
        message" about a subscription that may well have one."""
        return self._try()

    async def unsubscribe(self) -> None:
        """`UNSUB <sid>`: removes the subscription now. Messages the server
        had already written are still in the queue and still readable:
        dropping them would be pretending the `UNSUB` travelled back in
        time."""
        await self._wait_async(self._unsubscribe_attempt())

    async def unsubscribe_after(self, max_msgs: int) -> None:
        """`UNSUB <sid> <max_msgs>`: removes the subscription once it has
        received `max_msgs` messages in total. The count is the total on this
        subscription, as the server counts it, so a subscription that has
        already had that many ends at once."""
        await self._wait_async(self._unsubscribe_after_attempt(integer("max_msgs", max_msgs, 2**64 - 1)))

    def __repr__(self) -> str:
        return self._repr("weida_nats")


class Refusals(RefusalsBase):
    """The refusals of one connection, as an async iterator and by `next()`."""

    def __aiter__(self) -> AsyncIterator[Refusal]:
        return self

    async def __anext__(self) -> Refusal:
        refusal = await self._next_async()
        if refusal is None:
            raise StopAsyncIteration
        return refusal

    async def next(self) -> Optional[Refusal]:
        """The next refusal, waiting for one, or `None` once the connection
        has ended and every refusal was taken."""
        return await self._next_async()

    def try_next(self) -> Optional[Refusal]:
        """The next refusal if one is already queued, and `None` if not."""
        return self._try()

    def __repr__(self) -> str:
        return "<weida_nats.Refusals>"


class Connection(ConnectionBase):
    """One connection to one server; every method that waits is a coroutine."""

    _subscription_class = Subscription
    _refusals_class = Refusals

    @classmethod
    async def connect_current(cls, host: str, port: int, **options: Any) -> "Connection":
        """Always raises `Runtime`: see `connect_sharing` for the way to share
        a reactor."""
        raise no_ambient_reactor()

    @classmethod
    async def connect_sharing(
        cls, other: "Connection", host: str, port: int, *, tls: Optional[TlsConfig] = None, **options: Any
    ) -> "Connection":
        """A second connection on `other`'s reactor: two connections over one
        thread pool, which is what a program that talks to two clusters
        wants."""
        return await _dial(other._parent, host, port, tls, options)

    async def lame_duck_notice(self) -> bool:
        """Waits for the server to enter Lame Duck Mode: `True` when the
        notice arrived, `False` when the connection ended first. A program
        that wants to redial before being dropped awaits this; where to redial
        *to* is `info().connect_urls`, because reconnection is a client-library
        policy and this library has none."""
        return self._notified(await self._lame_duck_notice_op().result_async())

    async def closed(self) -> State:
        """Waits for the connection to stop being usable, and says why."""
        return self._ended(await self._closed_op().result_async())

    async def publish(self, subject: Any, payload: Any) -> None:
        """`PUB <subject> <#bytes>`.

        Returning means the operation was queued for the driver and nothing
        more: Core NATS has no publish acknowledgement, and a successful
        socket write only establishes that bytes went toward the server.
        `flush` is how a caller learns the server read them; `refusals()` is
        how it learns the server did not accept them."""
        await self._publish_op(subject, payload).result_async()

    async def publish_with(
        self, subject: Any, *, reply_to: Any = None, headers: Any = None, payload: Any = None
    ) -> None:
        """`PUB` or `HPUB`, with an optional reply subject and header block.

        The reply subject is what makes a publication a request: it is where
        a responder publishes its answer. `headers` is a mapping or a list of
        `(name, value)` pairs (the list is the one that can repeat a name) and
        needs `headers_supported()`: a server that did not advertise them does
        not know the `HPUB` verb, and that refusal is the library's."""
        await self._publish_with_op(subject, reply_to, headers, payload).result_async()

    async def subscribe(self, subject: Any) -> Subscription:
        """`SUB <subject> <sid>`: one copy of every matching publication."""
        return self._subscription(await self._subscribe_op(subject).result_async())

    async def subscribe_with_queue_group(self, subject: Any, queue_group: Any) -> Subscription:
        """`SUB <subject> <queue group> <sid>`: one copy per publication
        between all members of the group.

        A queue group is not a broker queue: an ordinary subscription beside
        one still gets its own copy, and which member receives a publication
        is the server's choice."""
        return self._subscription(
            await self._subscribe_with_queue_group_op(subject, queue_group).result_async()
        )

    async def request(self, subject: Any, payload: Any, timeout: float) -> Message:
        """Publishes a request and waits at most `timeout` seconds for one
        reply.

        `timeout` is a plain argument with no default, because a request API
        that can hang is the failure this call exists to prevent. Three
        outcomes, and they are different facts: a `Message`;
        `weida_nats.NoResponders`, which arrives in one round trip because
        nobody was subscribed *then*; and `weida_nats.RequestTimeout`, which
        means somebody may well have been."""
        return self._message(await self._request_op(subject, payload, timeout).result_async())

    async def request_many(self, subject: Any, payload: Any, timeout: float, max_replies: int) -> List[Message]:
        """Publishes a request and collects every reply that arrives inside
        `timeout` seconds, up to `max_replies`.

        Scatter-gather. It returns what arrived when the window closed, which
        may be an empty list: the caller asked for a window, not for an
        answer. A `NATS/1.0 503` is still `weida_nats.NoResponders`, because
        that is a definite answer rather than an empty window."""
        return self._messages(await self._request_many_op(subject, payload, timeout, max_replies).result_async())

    async def flush(self) -> None:
        """`PING`, answered when the `PONG` comes back.

        The protocol's only round trip, and therefore the only way to learn
        that the server has read everything written before it. It is not a
        delivery confirmation: Core NATS has none."""
        await self._flush_op().result_async()

    async def close(self) -> None:
        """Ends the connection. Idempotent, because closing a closed
        connection is not a failure and there is no `CLOSE` verb to be
        refused."""
        await self._close_op().result_async()

    def __repr__(self) -> str:
        return self._repr("weida_nats", " headers" if self.headers_supported() else "")


async def _dial(
    core: Handle, host: str, port: int, tls: Optional[TlsConfig], options: dict
) -> Connection:
    """Runs the handshake on `core` and wraps what comes back: the one place
    a connection is made, so the constructors differ in the line that chose
    the reactor and in nothing else."""
    op, serving = start_connect(core, host, port, tls, options)
    try:
        outs = await op.result_async(serving)
    finally:
        if serving is not None:
            serving.drop()
    return Connection(outs[0], core)


async def connect(
    host: str, port: int, *, worker_threads: int = 1, tls: Optional[TlsConfig] = None, **options: Any
) -> Connection:
    """`await weida_nats.connect("127.0.0.1", 4222)`: a connection that owns
    its reactor.

    Every keyword of `**options` is a `CONNECT` field or a bound (the
    credentials among them: `token`, `user` and `password`, `jwt` with an
    optional `signer`, `nkey_signer`); an unknown one is refused with
    `Configuration`. `tls=TlsConfig(...)` asks for TLS. `worker_threads` sizes the
    reactor rather than the connection, and one thread is enough for a driver
    whose work is a socket and a timer. A signer may be a coroutine function,
    and runs on the loop while this call is awaited."""
    return await _dial(new_core(worker_threads), host, port, tls, options)
