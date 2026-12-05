"""The asyncio surface: every call that waits is a coroutine, driven on the
reactor the connection owns; nothing blocks the event loop and nothing holds
the GIL while waiting.

```python
import asyncio
import weida_amqp

async def main():
    connection = await weida_amqp.connect("127.0.0.1", 5672, container_id="app")
    session = await connection.begin()

    sender = await session.attach("orders", "sender", "/queues/orders")
    outcome = await sender.send(b"an order")
    assert outcome.name == "accepted"          # what the receiver committed to
    assert not outcome.may_be_redelivered

    receiver = await session.attach("invoices", "receiver", "/queues/invoices")
    await receiver.grant_credit(10)            # nothing arrives before this
    async for delivery in receiver:
        print(delivery.body(), delivery.application_properties())
        await receiver.accept(delivery.delivery_id)
        break

    await connection.close()

asyncio.run(main())
```

A cancelled task cancels the operation underneath, and a cancelled receive
loses nothing: the delivery it took is the next receive's. `weida_amqp.connect`,
`Connection`, `Session` and `Link` are the names of this module, so
`weida_amqp.asyncio` is also where to import them by their full name.
"""

from typing import Any, AsyncIterator, List, Optional, Sequence, Tuple

from weida_amqp._connection import ConnectionBase, LinkBase, SessionBase, start_connect
from weida_amqp._values import Credit, Delivery, Negotiated, Outcome, Source, Target, TlsClient, Windows

__all__ = ["Connection", "Link", "Session", "connect"]


class Link(LinkBase):
    """One link; every call that waits is a coroutine that resolves when its
    operation finished. `async for delivery in link:` is the receive loop, and
    it ends when the link detaches."""

    # -- reads

    async def name(self) -> str:
        """The link's name, which is its identity between the two containers."""
        return self._name()

    async def role(self) -> str:
        """`sender` or `receiver`."""
        return self._role()

    async def output_handle(self) -> int:
        """Our handle: the number this end writes into every frame it sends."""
        return self._output_handle()

    async def input_handle(self) -> Optional[int]:
        """The peer's handle, or `None` before the answering `attach`. A
        different number in general, which is why the answer is correlated by
        name."""
        return await self._input_handle().wait()

    async def negotiated(self) -> Optional[Negotiated]:
        """What the answering `attach` said: the settle modes actually in
        force and the termini the peer actually created."""
        return await self._negotiated().wait()

    async def credit(self) -> Credit:
        """This link's credit: `delivery-count`, `link-credit`, `available`
        and `drain`."""
        return await self._credit().wait()

    async def state(self) -> str:
        """`attaching`, `attached`, `detaching` or `detached`."""
        return await self._state().wait()

    async def may_send(self) -> bool:
        """Whether a message could go out right now. Three conditions because
        the protocol has three: attached, link credit, and room in the
        session window. A generous grant with a full window sends nothing."""
        return await self._may_send().wait()

    async def unsettled(self) -> List[Tuple[int, bytes, Optional[str], Optional[str], bool]]:
        """The deliveries this end still holds state for, as `(delivery_id,
        delivery_tag, our_outcome, their_outcome, settled_here)`. Empty is
        the answer an application usually wants: nothing outstanding in
        either direction."""
        return await self._unsettled().wait()

    # -- credit

    async def grant_credit(self, credit: int) -> None:
        """A **receiver**: grants credit for `credit` more messages. Sets
        rather than adds: what goes on the wire is the absolute limit
        `delivery-count + link-credit`, so granting 10 twice grants 10."""
        await self._grant_credit_op(credit).result_async()

    async def drain(self) -> None:
        """A **receiver**: asks the sender to drain: consume the credit that
        is left and report. What turns "wait for a message" into "wait for a
        definite answer"."""
        await self._drain_op().result_async()

    async def stop(self) -> None:
        """A **receiver**: stops the link with `flow(link-credit=0,
        echo=true)`. The echo is the point: transfers already in flight may
        still arrive, and the echoed `flow` is the marker after which no
        further transfer will come."""
        await self._stop_op().result_async()

    async def replenish_session_window(self) -> None:
        """A **receiver**: grows the session's incoming window back and tells
        the peer (`Session.flow` for the link that holds the credit)."""
        await self._replenish_op().result_async()

    # -- sending

    async def send(self, body=None, **fields: Any) -> Optional[Outcome]:
        """A **sender**: sends one message and waits for its terminal state.

        Returns an `Outcome`, or `None` on a link whose `snd-settle-mode` is
        `settled`, where the sender forgets the delivery as it sends it and no
        answer is coming. `body` is bytes-like (one `data` section), or a
        `str` with `text=True` (an `amqp-value`), or a `Message`; the
        keywords are those of `Message`."""
        message = self._message(body, fields)
        id_, _, _, settled = self._sent(await self._send_op(message).result_async())
        if settled:
            return None
        return await self.settled(id_)

    async def send_nowait(self, body=None, **fields: Any) -> Tuple[int, bytes, int]:
        """A **sender**: sends one message without waiting for its outcome.
        Returns `(delivery_id, delivery_tag, frames)`, for a caller that
        wants many in flight and will wait for each with `settled`; the credit
        and the window still bound how many are in flight."""
        message = self._message(body, fields)
        id_, tag, frames, _ = self._sent(await self._send_op(message).result_async())
        return id_, tag, frames

    async def settled(self, delivery_id: int) -> Outcome:
        """Waits for one delivery's terminal state. Raises `Configuration`
        for a delivery this end is not holding (settled on send, already
        settled, or never sent from here), because waiting for an answer that
        cannot arrive is the one thing a request API must not let a caller
        do."""
        restored = self._restored.pop(delivery_id, None)
        if restored is not None:
            return restored
        op = self._settled_op(delivery_id)
        (ptr,) = await op.result_async(self._salvage_outcome(delivery_id))
        return Outcome._take(ptr)

    # -- receiving

    async def next_delivery(self) -> Optional[Delivery]:
        """The next delivery, or `None` once the link has detached.
        Cancelling the wait loses nothing: the next call gets the delivery."""
        return await self._next_async()

    def __aiter__(self) -> AsyncIterator[Delivery]:
        return self

    async def __anext__(self) -> Delivery:
        delivery = await self._next_async()
        if delivery is None:
            # A detached link delivers nothing further, which for an `async
            # for` is the end rather than a failure.
            raise StopAsyncIteration
        return delivery

    # -- settling

    async def accept(self, delivery_id: int) -> None:
        """A **receiver**: accepts a delivery. What it commits to: the message
        was processed and the sender may retire it."""
        await self._accept_op(delivery_id).result_async()

    async def reject(
        self, delivery_id: int, condition: Optional[str] = None, description: Optional[str] = None
    ) -> None:
        """A **receiver**: rejects a delivery as invalid and unprocessable.
        Not redelivered by this node, and it increments `delivery-count`,
        which is what a redelivery limit counts."""
        await self._reject_op(delivery_id, condition, description).result_async()

    async def release(self, delivery_id: int) -> None:
        """A **receiver**: releases a delivery, unchanged and available
        again. `delivery-count` is **not** incremented."""
        await self._release_op(delivery_id).result_async()

    async def modify(
        self,
        delivery_id: int,
        *,
        delivery_failed: Optional[bool] = None,
        undeliverable_here: Optional[bool] = None,
    ) -> None:
        """A **receiver**: makes a delivery available again, with a note. Both
        flags are tri-state because the specification gives them no defaults:
        `None` leaves the node's own policy in charge, which is not `False`."""
        await self._modify_op(delivery_id, delivery_failed, undeliverable_here).result_async()

    async def settle_range(
        self,
        first: int,
        last: int,
        outcome: str,
        *,
        condition: Optional[str] = None,
        description: Optional[str] = None,
        delivery_failed: Optional[bool] = None,
        undeliverable_here: Optional[bool] = None,
        message_annotations: Optional[dict] = None,
    ) -> None:
        """Settles every delivery this end holds in `first..=last` with
        **one** `disposition`. One frame for a batch is the point of the
        range. Deliveries in it that this end no longer holds are simply not
        there, which is idempotence rather than an error."""
        await self._settle_op(
            first, last, outcome, condition, description, delivery_failed, undeliverable_here, message_annotations
        ).result_async()

    async def detach(
        self, *, closed: bool = True, condition: Optional[str] = None, description: Optional[str] = None
    ) -> None:
        """Detaches the link, destroying the endpoint at both ends
        (`closed=False` keeps the terminus). Idempotent."""
        await self._detach_op(closed, condition, description).result_async()

    def __repr__(self) -> str:
        return "<Link>"


class Session(SessionBase):
    """One session: the two channel numberings and the window links ride on.
    It carries the **frame** half of AMQP's flow control, and every link on it
    competes for that window, so a caller that wants two independent windows
    begins two sessions."""

    _link_class = Link

    async def outgoing_channel(self) -> int:
        """The channel this session writes into every frame it sends."""
        return self._outgoing_channel()

    async def incoming_channel(self) -> Optional[int]:
        """The channel the peer writes into every frame it sends: a different
        number in general."""
        return await self._incoming_channel().wait()

    async def windows(self) -> Windows:
        """The six flow-control variables."""
        return await self._windows().wait()

    async def state(self) -> str:
        """`begun`, `beginning`, `ending`, `discarding` or `ended`."""
        return await self._state().wait()

    async def may_send(self) -> bool:
        """Whether the session window has room for a frame."""
        return await self._may_send().wait()

    async def attach(
        self,
        name: str,
        role: str,
        address: Optional[str] = None,
        *,
        snd_settle_mode: Optional[str] = None,
        rcv_settle_mode: Optional[str] = None,
        max_message_size: Optional[int] = None,
        dynamic: bool = False,
        source: Optional[Source] = None,
        target: Optional[Target] = None,
    ) -> Link:
        """Attaches a link, returning once the answering `attach` has arrived.

        Until then nothing is known about what the peer actually created, so a
        link handed over earlier would be one whose configuration the caller
        could not read. `address` names the terminus of this end (a sender's
        target, a receiver's source); `source` and `target` give whole
        termini (durability, filters, ...) and take its place."""
        op = self._attach_op(
            name, role, address, snd_settle_mode, rcv_settle_mode, max_message_size, dynamic, source, target
        )
        return self._link(await op.result_async())

    async def flow(self, *, echo: bool = False) -> None:
        """Replenishes this session's incoming window and tells the peer. The
        window shrinks as `transfer` frames arrive and grows again only when
        the receiver says so; this is the saying so."""
        await self._flow_op(echo).result_async()

    async def end(self, *, condition: Optional[str] = None, description: Optional[str] = None) -> None:
        """Ends the session. Idempotent."""
        await self._end_op(condition, description).result_async()


class Connection(ConnectionBase):
    """One connection."""

    _session_class = Session

    async def begin(
        self,
        *,
        incoming_window: Optional[int] = None,
        outgoing_window: Optional[int] = None,
        handle_max: Optional[int] = None,
        offered_capabilities: Optional[Sequence[str]] = None,
        desired_capabilities: Optional[Sequence[str]] = None,
    ) -> Session:
        """Begins a session, returning once the answering `begin` has
        arrived."""
        op = self._begin_op(incoming_window, outgoing_window, handle_max, offered_capabilities, desired_capabilities)
        return self._session(await op.result_async())

    async def close(self, *, condition: Optional[str] = None, description: Optional[str] = None) -> None:
        """Closes the connection: `close` is the last frame ever written, and
        everything already handed to the driver goes out before it.
        Idempotent."""
        await self._close_op(condition, description).result_async()

    async def closed(self) -> str:
        """Waits for the connection to leave `open`, and reports why:
        `closed`, `closed: <condition>` or `failed: <reason>`. What an
        application does instead of a reconnect loop this package does not
        have: the reason is here, and redialling is the caller's."""
        return self._closed_text(await self._closed_op().result_async())


async def connect(
    host: str,
    port: int,
    *,
    container_id: str = "weida-amqp-py",
    hostname: Optional[str] = None,
    max_frame_size: Optional[int] = None,
    channel_max: Optional[int] = None,
    idle_time_out: Optional[float] = None,
    sasl_user: Optional[str] = None,
    sasl_password: Optional[str] = None,
    sasl_anonymous: bool = False,
    sasl_external: Any = None,
    handshake_timeout: Optional[float] = None,
    worker_threads: int = 1,
    tls: Optional[TlsClient] = None,
    tls_mode: Optional[str] = None,
    tls_server_name: Optional[str] = None,
    offered_capabilities: Optional[Sequence[str]] = None,
    desired_capabilities: Optional[Sequence[str]] = None,
    close_budget: Optional[float] = None,
    write_timeout: Optional[float] = None,
    max_resolved_addresses: Optional[int] = None,
) -> Connection:
    """Opens a connection: the header exchange, the TLS and SASL dialogs if
    they were asked for, and `open` on channel 0.

    Every value is refused where it is configured rather than corrected:
    `max_frame_size=511` is `Configuration` naming `MIN-MAX-FRAME-SIZE`, and
    two SASL mechanisms at once say so, before a socket is opened. Durations
    are seconds. `idle_time_out=None` leaves the library's default and `0`
    advertises none. `sasl_external` is `True` or an authorization identity.
    `tls` (a `TlsClient`) turns TLS on, `tls_mode` is `"direct"` (`amqps`, the
    default with `tls`) or `"layered"` (TLS negotiated in-band).
    `worker_threads` sizes the reactor this connection owns: one is enough for
    a client, the driver is a single task and the work is I/O."""
    op, context = start_connect(
        host,
        port,
        container_id=container_id,
        hostname=hostname,
        max_frame_size=max_frame_size,
        channel_max=channel_max,
        idle_time_out=idle_time_out,
        sasl_user=sasl_user,
        sasl_password=sasl_password,
        sasl_anonymous=sasl_anonymous,
        sasl_external=sasl_external,
        handshake_timeout=handshake_timeout,
        worker_threads=worker_threads,
        tls=tls,
        tls_mode=tls_mode,
        tls_server_name=tls_server_name,
        offered_capabilities=offered_capabilities,
        desired_capabilities=desired_capabilities,
        close_budget=close_budget,
        write_timeout=write_timeout,
        max_resolved_addresses=max_resolved_addresses,
    )
    (ptr,) = await op.result_async()
    return Connection(ptr, context)
