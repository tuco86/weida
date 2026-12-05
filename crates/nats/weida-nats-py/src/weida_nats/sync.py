"""`weida_nats.sync`: Core NATS for a Python program with no event loop.

```python
from weida_nats import sync

nats = sync.connect("127.0.0.1", 4222)
orders = nats.subscribe("orders.>")
nats.publish("orders.created", b"{}")
print(orders.next_msg(2.0).payload)
reply = nats.request("service.echo", b"ping", 2.0)
nats.close()
```

It implements nothing: every operation is the one `weida_nats.asyncio`
starts, waited for by blocking the calling thread instead of awaiting, so
subject validation, `INFO.max_payload`, the inbox, the mandatory request
window, the 503-versus-timeout distinction, queue groups and every bound are
decided once, in the library, and the two surfaces cannot disagree. The value
classes (`Message`, `RemoteInfo`, `State`, `Refusal`, `TlsConfig`) and the
exceptions are the same objects in both.

The GIL is released while blocked, so one thread waiting in `next_msg` does
not stop another: the usual shape of a synchronous messaging program, one
thread per subscription, is several threads and not one. Ctrl-C ends a wait.

# What has no synchronous form

`__aiter__` and `__anext__`, because they are asyncio's spelling of a loop; a
synchronous caller writes `while (message := sub.next_msg(1.0))`.
"""

from typing import Any, List, Optional

from weida_nats._connection import ConnectionBase, new_core, start_connect
from weida_nats._convert import integer, millis
from weida_nats._handle import Handle
from weida_nats._stream import RefusalsBase, SubscriptionBase
from weida_nats._values import Message, Refusal, State, TlsConfig
from weida_nats._wait import call_sync

__all__ = ["Connection", "Refusals", "Subscription", "connect", "connect_sharing"]


class Subscription(SubscriptionBase):
    """One `SUB`; every method blocks until it finished."""

    def next_msg(self, timeout: float) -> Optional[Message]:
        """The next message, waiting at most `timeout` seconds for one.

        `None` once the subscription has ended (unsubscribed, its
        auto-unsubscribe count reached, refused, or its connection gone), and
        `weida_nats.RequestTimeout` when the window closed with the
        subscription still live. The two are different facts and a caller that
        retries needs to tell them apart, which is why the end is a value and
        the timeout is not.

        The timeout is mandatory for the reason a request's window is: a
        blocking drain that can hang forever is the failure this argument
        exists to prevent."""
        millis("timeout", timeout)
        return self._next(timeout)

    def try_next(self) -> Optional[Message]:
        """The next message if one is already queued, and `None` if not."""
        return self._try()

    def unsubscribe(self) -> None:
        """`UNSUB <sid>`: removes the subscription now. Messages the server
        had already written are still readable."""
        call_sync(self._unsubscribe_attempt(), None)

    def unsubscribe_after(self, max_msgs: int) -> None:
        """`UNSUB <sid> <max_msgs>`: removes the subscription once it has
        received `max_msgs` messages in total."""
        call_sync(self._unsubscribe_after_attempt(integer("max_msgs", max_msgs, 2**64 - 1)), None)

    def __repr__(self) -> str:
        return self._repr("weida_nats.sync")


class Refusals(RefusalsBase):
    """The refusals of one connection; every method blocks until it finished."""

    def next(self, timeout: float) -> Optional[Refusal]:
        """The next refusal, waiting at most `timeout` seconds: `None` once
        the connection has ended and every refusal was taken,
        `weida_nats.RequestTimeout` when the window closed first."""
        millis("timeout", timeout)
        return self._next(timeout)

    def try_next(self) -> Optional[Refusal]:
        """The next refusal if one is already queued, and `None` if not."""
        return self._try()

    def __repr__(self) -> str:
        return "<weida_nats.sync.Refusals>"


class Connection(ConnectionBase):
    """One connection to one server; every method blocks until its operation
    finished."""

    _subscription_class = Subscription
    _refusals_class = Refusals

    def lame_duck_notice(self) -> bool:
        """Waits for the server to enter Lame Duck Mode: `True` for the
        notice, `False` when the connection ended first. Unbounded, and finite
        all the same: a connection that never drains ends, and its end is the
        other answer."""
        return self._notified(self._lame_duck_notice_op().result())

    def closed(self) -> State:
        """Waits for the connection to stop being usable, and says why."""
        return self._ended(self._closed_op().result())

    def publish(self, subject: Any, payload: Any) -> None:
        """`PUB <subject> <#bytes>`. Queued for the driver, which is all Core
        NATS offers: there is no publish acknowledgement."""
        self._publish_op(subject, payload).result()

    def publish_with(self, subject: Any, *, reply_to: Any = None, headers: Any = None, payload: Any = None) -> None:
        """`PUB` or `HPUB`, with an optional reply subject and header block."""
        self._publish_with_op(subject, reply_to, headers, payload).result()

    def subscribe(self, subject: Any) -> Subscription:
        """`SUB <subject> <sid>`: one copy of every matching publication."""
        return self._subscription(self._subscribe_op(subject).result())

    def subscribe_with_queue_group(self, subject: Any, queue_group: Any) -> Subscription:
        """`SUB <subject> <queue group> <sid>`: one copy per publication
        between all members of the group."""
        return self._subscription(self._subscribe_with_queue_group_op(subject, queue_group).result())

    def request(self, subject: Any, payload: Any, timeout: float) -> Message:
        """Publishes a request and waits at most `timeout` seconds for one
        reply: the request-reply of the asyncio surface, unchanged, in
        synchronous form, with the same three outcomes and the same three
        classes, because it is the same call."""
        return self._message(self._request_op(subject, payload, timeout).result())

    def request_many(self, subject: Any, payload: Any, timeout: float, max_replies: int) -> List[Message]:
        """Publishes a request and collects every reply that arrives inside
        `timeout` seconds, up to `max_replies`."""
        return self._messages(self._request_many_op(subject, payload, timeout, max_replies).result())

    def flush(self) -> None:
        """`PING`, answered when the `PONG` comes back: the only way to learn
        that the server has read what was written before it."""
        self._flush_op().result()

    def close(self) -> None:
        """Ends the connection. Idempotent."""
        self._close_op().result()

    def __repr__(self) -> str:
        return self._repr("weida_nats.sync")


def _dial(core: Handle, host: str, port: int, tls: Optional[TlsConfig], options: dict) -> Connection:
    op, serving = start_connect(core, host, port, tls, options)
    try:
        outs = op.result(serving)
    finally:
        if serving is not None:
            serving.drop()
    return Connection(outs[0], core)


def connect(host: str, port: int, *, worker_threads: int = 1, tls: Optional[TlsConfig] = None, **options: Any) -> Connection:
    """`sync.connect("127.0.0.1", 4222)`: a connection that owns its reactor.

    The same keywords as `weida_nats.connect`, read by the same function, so
    the two surfaces cannot come to disagree about what an option means. A
    signer runs on the calling thread, inside this call."""
    return _dial(new_core(worker_threads), host, port, tls, options)


def connect_sharing(other: Connection, host: str, port: int, *, tls: Optional[TlsConfig] = None, **options: Any) -> Connection:
    """A second connection on `other`'s reactor: one thread pool, two
    connections."""
    return _dial(other._parent, host, port, tls, options)

