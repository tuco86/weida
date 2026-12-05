"""`weida_mqtt.sync`: MQTT for a Python program with no event loop.

```python
from weida_mqtt import sync
import weida_mqtt

context = sync.Context()
client, deliveries = context.connect("127.0.0.1:1883", weida_mqtt.ConnectOptions("sync-1"))
client.subscribe([weida_mqtt.Subscription("room/+", 1)])
client.publish(weida_mqtt.Message("room/12", b"21.5", qos=2))

# Where the asyncio surface has cancellation, this has a deadline.
delivery = deliveries.recv(timeout=5.0)
print(delivery.topic, delivery.payload)

client.disconnect()
```

It implements nothing: every operation is the one `weida_mqtt.asyncio` starts,
waited for by blocking the calling thread instead of awaiting, so the QoS state
machines, the session, the send quota, the topic aliases, the keep-alive timer
and every refusal are decided once, in the library, and the two surfaces cannot
disagree. The classes a caller *passes* are the same objects in both surfaces
(`Message`, `Subscription`, `ConnectOptions`, `Session`) and so are the ones it
gets back (`Delivery`, `Completion`); only the three handles differ, because
only they can: `Context`, `Client` and `Deliveries` block where their asyncio
counterparts return a coroutine.

The GIL is released while blocked, so one thread waiting in `recv` does not stop
another, and the usual shape of a synchronous MQTT program, one thread
publishing and one consuming, is two threads and not one. Ctrl-C ends a wait.
"""

import time
from typing import Iterator, List, Optional, Sequence, Tuple

from weida_mqtt._auth import Authenticator
from weida_mqtt._connection import ClientBase, ContextBase
from weida_mqtt._convert import millis
from weida_mqtt._errors import NotConnected
from weida_mqtt._events import Event, EventsBase
from weida_mqtt._session import Session
from weida_mqtt._values import Completion, ConnectOptions, Delivery, Message, Subscription

__all__ = ["Client", "Context", "Deliveries"]


class Client(ClientBase):
    """The application's end of one connection; every method blocks until
    its operation finished.

    `publish` has deliberately **no timeout argument**. A publish abandoned
    mid-exchange is still session state on both sides, so a deadline here
    would return control while the exchange continued, which the asyncio
    surface's cancellation does and is honest about, and which an argument
    named `timeout` would not be. A caller who wants that runs the publish on
    its own thread.
    """

    def publish(self, message: Message) -> Completion:
        """Publishes `message`, returning when the hop has certified what it
        is going to: QoS 0 at once, QoS 1 on the PUBACK, QoS 2 on the PUBCOMP
        or early on a PUBREC of 0x80 or above (see `Completion`). A spent
        send quota stalls this call rather than being exceeded
        ([MQTT-4.9.0-2])."""
        return self._completion(self._publish_op(message).result())

    def subscribe(self, subscriptions: Sequence[Subscription], *, subscription_id: Optional[int] = None) -> List[int]:
        """Subscribes, returning on the SUBACK with **one granted code per
        filter, in the order the filters were sent** ([MQTT-3.9.3-1]).

        A failure code for one filter leaves the others granted, so this does
        not raise when one filter is refused: the codes come back and the
        caller reads them. A code of 0x80 or above is a failure for that
        filter and 0, 1, 2 are the granted maximum QoS, which may be **less**
        than was asked for."""
        return self._unpack_codes(self._subscribe_op(subscriptions, subscription_id).result())

    def unsubscribe(self, filters: Sequence[str]) -> List[int]:
        """Unsubscribes, returning on the UNSUBACK with one code per filter.
        0x11 `No subscription existed` is a **success**: the end state the
        caller asked for holds either way."""
        return self._unpack_codes(self._unsubscribe_op(filters).result())

    def disconnect(self, reason_code: int = 0x00, *, session_expiry: Optional[float] = None) -> None:
        """Sends DISCONNECT and closes.

        `reason_code` 0x00 is a normal disconnection and tells the server to
        **discard** the Will without publishing it ([MQTT-3.14.4-3]); 0x04
        (`weida_mqtt.DISCONNECT_WITH_WILL_MESSAGE`) asks for it anyway.
        `session_expiry` revises the interval at close (3.14.2.2.2); 0 is
        what a client that is finished should say, so a session it will never
        return to is not orphaned."""
        self._disconnect_op(reason_code, session_expiry).result()

    def ping(self) -> None:
        """Sends PINGREQ now, whatever the keep-alive timer thinks."""
        self._ping_op().result()

    def reauthenticate(self) -> None:
        """Re-authenticates on the live connection ([MQTT-4.12.1-1]), asking
        the `authenticator` the connection was made with. Raises
        `Configuration` where this connection named no `Authentication
        Method`."""
        self._reauthenticate_op().result(self._serving)

    def __repr__(self) -> str:
        return f"sync.Client(client_id={self.client_id!r})"


class Deliveries(EventsBase):
    """The deliveries of one connection, blocking.

    It is also a plain Python iterator, so `for delivery in deliveries:` works
    and ends when the connection ends normally; a server DISCONNECT raises the
    class of its reason code, the distinction 5.0 exists to make.
    """

    def recv(self, *, timeout: Optional[float] = None) -> Delivery:
        """The next delivery, blocking until one arrives.

        `timeout` (seconds) is where the asyncio surface's cancellation goes:
        a coroutine that wants to stop waiting cancels its task, and a
        blocking caller has no task. The expiry raises `Timeout` and leaves
        the connection alone: nothing was consumed, and the next call waits
        again. Raises `NotConnected` once the connection ended and every
        delivery was taken.

        The completion of an exchange resumed from an earlier connection, and
        a stored message the library gave up on, are not deliveries; they are
        skipped here and `next_event` yields them."""
        if timeout is not None:
            millis("timeout", timeout)
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            event = self._next(remaining)
            if event is None:
                raise NotConnected("the connection ended and every delivery has been taken")
            kind, value = event
            if kind == "delivered":
                return value
            if kind == "disconnected":
                raise value

    def next_event(self, *, timeout: Optional[float] = None) -> Optional[Event]:
        """The next event of **any** kind, as a `(kind, value)` pair:
        `("delivered", Delivery)`, `("completed", (packet_id, Completion))`,
        or `("abandoned", (packet_id, cause))` for a message the session held
        from an earlier connection that no longer fits what the server
        accepts; and `None` once the connection task has finished and every
        event has been taken. The connection ending raises, as in `recv`: a
        server DISCONNECT carries a reason code and a caller that only saw
        `None` would have lost it."""
        if timeout is not None:
            millis("timeout", timeout)
        event = self._next(timeout)
        if event is not None and event[0] == "disconnected":
            raise event[1]
        return event

    def __iter__(self) -> Iterator[Delivery]:
        return self

    def __next__(self) -> Delivery:
        try:
            return self.recv()
        except NotConnected:
            # The connection task finished and every event has been taken:
            # the end of the stream, not a failure. Anything else, a server
            # DISCONNECT above all, is a failure a caller must see.
            raise StopIteration from None

    def __repr__(self) -> str:
        return "sync.Deliveries()"


class Context(ContextBase):
    """A context that owns its reactor; `connect` blocks until the CONNACK
    arrived (or `connect_timeout` ran out)."""

    _client_class = Client
    _events_class = Deliveries

    def connect(
        self,
        address: str,
        options: Optional[ConnectOptions] = None,
        *,
        authenticator: Optional[Authenticator] = None,
    ) -> Tuple[Client, Deliveries]:
        """Connects to `host:port` (or `[v6]:port`) and returns `(client,
        deliveries)`.

        The session is created here and dies with the client, so a connection
        made this way cannot be resumed: `connect_session` is the one that
        can. `authenticator` answers the server's AUTH rounds when `options`
        name an `authentication_method` (see `weida_mqtt.AuthRequest`); it
        runs on the calling thread, inside this call."""
        op, serving = self._start_connect(address, None, options, authenticator)
        return self._connected(op.result(serving), None, serving)

    def connect_session(
        self,
        address: str,
        session: Session,
        options: Optional[ConnectOptions] = None,
        *,
        authenticator: Optional[Authenticator] = None,
    ) -> Tuple[Client, Deliveries]:
        """Connects on a `Session` the caller holds, which is what makes a
        later reconnect a **resumption**: the unacknowledged QoS 1 and 2
        exchanges are the session's rather than the client's, so they
        survive the connection and are retransmitted on the next one, once,
        just after a CONNACK with `Session Present` 1 ([MQTT-4.4.0-1]). There
        is no retry timer."""
        op, serving = self._start_connect(address, session, options, authenticator)
        return self._connected(op.result(serving), session, serving)

    def __repr__(self) -> str:
        return "sync.Context()"
