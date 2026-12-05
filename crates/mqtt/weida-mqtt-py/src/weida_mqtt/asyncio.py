"""The asyncio surface: every call is a coroutine, driven on the reactor the
context owns; nothing blocks the event loop and nothing holds the GIL while
waiting.

```python
import asyncio
import weida_mqtt

async def main():
    context = weida_mqtt.Context()
    options = weida_mqtt.ConnectOptions("sensor-1")
    client, events = await context.connect("127.0.0.1:1883", options)

    granted = await client.subscribe([weida_mqtt.Subscription("room/+", 2)])
    assert granted == [2]                       # one code per filter

    done = await client.publish(weida_mqtt.Message("room/12", b"21.5", qos=2))
    assert done.kind == "complete"              # the PUBCOMP arrived

    async for delivery in events:
        print(delivery.topic, delivery.payload, delivery.qos)
        break

    await client.disconnect()

asyncio.run(main())
```

A cancelled task cancels the operation underneath, and for a publish that
means the *caller* stops waiting while the exchange, which is session state,
survives to be retransmitted on the next connection. A publish that was not
yet on the wire is withdrawn. That asymmetry is the protocol's and not this
package's. `weida_mqtt.Context`, `Client` and `Events` are the classes of this
module, so `weida_mqtt.asyncio` is also where to import them by their full
name.
"""

from typing import AsyncIterator, List, Optional, Sequence, Tuple

from weida_mqtt._auth import Authenticator
from weida_mqtt._connection import ClientBase, ContextBase
from weida_mqtt._errors import NotConnected
from weida_mqtt._events import Event, EventsBase
from weida_mqtt._session import Session
from weida_mqtt._values import Completion, ConnectOptions, Delivery, Message, Subscription

__all__ = ["Client", "Context", "Events"]


class Client(ClientBase):
    """The application's end of one connection; every method is a coroutine
    that resolves when its operation finished."""

    async def publish(self, message: Message) -> Completion:
        """Publishes `message`, resolving when the hop has certified what it
        is going to: QoS 0 at once, QoS 1 on the PUBACK, QoS 2 on the PUBCOMP
        or early on a PUBREC of 0x80 or above (see `Completion`: none of them
        certifies durability, and none reaches past this hop).

        **A spent send quota stalls this call rather than being exceeded**
        ([MQTT-4.9.0-2]): with the server's `Receive Maximum` spent, the
        coroutine waits here and the packet stays off the wire until an
        exchange completes. QoS 0 is never counted and never waits."""
        return self._completion(await self._publish_op(message).result_async())

    async def subscribe(
        self, subscriptions: Sequence[Subscription], *, subscription_id: Optional[int] = None
    ) -> List[int]:
        """Subscribes, resolving on the SUBACK with **one granted code per
        filter, in the order the filters were sent** ([MQTT-3.9.3-1]).

        A failure code for one filter leaves the others granted, so this does
        not raise when one filter is refused: the codes come back and the
        caller reads them. A code of 0x80 or above is a failure for that
        filter and 0, 1, 2 are the granted maximum QoS, which may be **less**
        than was asked for."""
        return self._unpack_codes(await self._subscribe_op(subscriptions, subscription_id).result_async())

    async def unsubscribe(self, filters: Sequence[str]) -> List[int]:
        """Unsubscribes, resolving on the UNSUBACK with one code per filter.
        0x11 `No subscription existed` is a **success**: the end state the
        caller asked for holds either way."""
        return self._unpack_codes(await self._unsubscribe_op(filters).result_async())

    async def disconnect(self, reason_code: int = 0x00, *, session_expiry: Optional[float] = None) -> None:
        """Sends DISCONNECT and closes.

        `reason_code` 0x00 is a normal disconnection and tells the server to
        **discard** the Will without publishing it ([MQTT-3.14.4-3]); 0x04
        (`weida_mqtt.DISCONNECT_WITH_WILL_MESSAGE`) asks for it anyway, which
        is the only way a client publishes its own. `session_expiry` revises
        the interval at close (3.14.2.2.2); 0 is what a client that is
        finished should say, so a session it will never return to is not
        orphaned."""
        await self._disconnect_op(reason_code, session_expiry).result_async()

    async def ping(self) -> None:
        """Sends PINGREQ now, whatever the keep-alive timer thinks."""
        await self._ping_op().result_async()

    async def reauthenticate(self) -> None:
        """Re-authenticates on the live connection ([MQTT-4.12.1-1]), asking
        the `authenticator` the connection was made with. Raises
        `Configuration` where this connection named no `Authentication
        Method`: there is nothing to re-authenticate with, and a server
        "MUST NOT send AUTH" to such a client."""
        await self._reauthenticate_op().result_async(self._serving)

    def __repr__(self) -> str:
        return f"Client(client_id={self.client_id!r}, session_present={self.session_present})"


class Events(EventsBase):
    """The stream of what arrived on one connection.

    `async for delivery in events:` yields deliveries and nothing else; the
    other events are reported differently, because they are not deliveries:

    - the connection ending normally ends the iteration, and the connection
      ending because the server said why raises the class of its reason code,
      which is the distinction 5.0 exists to make and 3.1.1 could not;
    - an exchange resumed from a previous connection completing has no handle
      left to resolve, and neither does a stored message the library had to
      give up on, so both are skipped by the **iterator** and yielded by
      `next_event`.

    A caller that wants all four uses `next_event`; a caller that wants
    messages uses the iterator, which is what most callers want. Cancelling a
    receive loses nothing: the next one gets the delivery.
    """

    def __aiter__(self) -> AsyncIterator[Delivery]:
        return self

    async def __anext__(self) -> Delivery:
        while True:
            event = await self._next_async()
            if event is None:
                raise StopAsyncIteration
            kind, value = event
            if kind == "delivered":
                return value
            if kind == "disconnected":
                if isinstance(value, NotConnected):
                    # An orderly end: the connection was closed by this client.
                    raise StopAsyncIteration
                raise value

    async def next_event(self) -> Optional[Event]:
        """The next event of **any** kind, as a `(kind, value)` pair:
        `("delivered", Delivery)`, `("completed", (packet_id, Completion))`,
        or `("abandoned", (packet_id, cause))` for a message the session held
        from an earlier connection that no longer fits what the server
        accepts; and `None` once the connection task has finished and every
        event has been taken.

        The connection ending raises, as in the iterator: a server DISCONNECT
        carries a reason code and a caller that only saw `None` would have
        lost it."""
        event = await self._next_async()
        if event is not None and event[0] == "disconnected":
            raise event[1]
        return event

    def __repr__(self) -> str:
        return "Events()"


class Context(ContextBase):
    """A context that owns its reactor; `connect` is a coroutine that
    resolves on the CONNACK."""

    _client_class = Client
    _events_class = Events

    async def connect(
        self,
        address: str,
        options: Optional[ConnectOptions] = None,
        *,
        authenticator: Optional[Authenticator] = None,
    ) -> Tuple[Client, Events]:
        """Connects to `host:port` (or `[v6]:port`) and returns `(client,
        events)`.

        The session is created here and dies with the client, so a connection
        made this way cannot be resumed: `connect_session` is the one that
        can. `authenticator` answers the server's AUTH rounds when `options`
        name an `authentication_method` (see `weida_mqtt.AuthRequest`); it may
        be a coroutine function, and runs on the loop while this call is
        awaited."""
        op, serving = self._start_connect(address, None, options, authenticator)
        return self._connected(await op.result_async(serving), None, serving)

    async def connect_session(
        self,
        address: str,
        session: Session,
        options: Optional[ConnectOptions] = None,
        *,
        authenticator: Optional[Authenticator] = None,
    ) -> Tuple[Client, Events]:
        """Connects on a `Session` the caller holds, which is what makes a
        later reconnect a **resumption**: the unacknowledged QoS 1 and 2
        exchanges are the session's rather than the client's, so they
        survive the connection and are retransmitted on the next one, once,
        just after a CONNACK with `Session Present` 1 ([MQTT-4.4.0-1]). There
        is no retry timer."""
        op, serving = self._start_connect(address, session, options, authenticator)
        return self._connected(await op.result_async(serving), session, serving)

    def __repr__(self) -> str:
        return "Context()"
