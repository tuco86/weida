"""`weida_amqp.sync`: AMQP 1.0 for a Python program with no event loop.

```python
from weida_amqp import sync

connection = sync.connect("127.0.0.1", 5672, container_id="app")
session = connection.begin()
sender = session.attach("orders", "sender", "/queues/orders")
outcome = sender.send(b"an order")          # blocks until the peer answers
assert outcome.name == "accepted"
connection.close()
```

It implements nothing: every operation is the one `weida_amqp.asyncio`
starts, waited for by blocking the calling thread instead of awaiting, so the
handshake, both credit schemes, the settle modes, the unsettled map and the
reassembly are decided once, in the library, and the two surfaces cannot
disagree. The classes a caller *passes* and *gets back* (`Message`, `Source`,
`Target`, `TlsClient`, `Delivery`, `Outcome`, `Credit`, `Windows`,
`Negotiated`) and the exception family are the same objects in both surfaces;
only the three handles differ, because only they can: `Connection`, `Session`
and `Link` block where their asyncio counterparts return a coroutine.

The GIL is released while blocked, so one thread waiting in `next_delivery`
does not stop another, and the usual shape of a synchronous program, one
thread per link, is several threads and not one. Ctrl-C ends a wait and loses
nothing.
"""

from typing import Any, Iterator, List, Optional, Sequence, Tuple

from weida_amqp._connection import ConnectionBase, LinkBase, SessionBase, start_connect
from weida_amqp._convert import millis
from weida_amqp._errors import Timeout
from weida_amqp._values import Credit, Delivery, Negotiated, Outcome, Source, Target, TlsClient, Windows

__all__ = ["Connection", "Link", "Session", "connect"]


class Link(LinkBase):
    """One link; every call blocks until its operation finished."""

    # -- reads

    def name(self) -> str:
        """The link's name, which is its identity between the two containers."""
        return self._name()

    def role(self) -> str:
        """`sender` or `receiver`."""
        return self._role()

    def output_handle(self) -> int:
        """Our handle: the number this end writes into every frame it sends."""
        return self._output_handle()

    def input_handle(self) -> Optional[int]:
        """The peer's handle, or `None` before the answering `attach`."""
        return self._input_handle().sync()

    def negotiated(self) -> Optional[Negotiated]:
        """What the answering `attach` said: the settle modes actually in
        force and the termini the peer actually created."""
        return self._negotiated().sync()

    def credit(self) -> Credit:
        """This link's credit: `delivery-count`, `link-credit`, `available`
        and `drain`."""
        return self._credit().sync()

    def state(self) -> str:
        """`attaching`, `attached`, `detaching` or `detached`."""
        return self._state().sync()

    def may_send(self) -> bool:
        """Whether a message could go out right now."""
        return self._may_send().sync()

    def unsettled(self) -> List[Tuple[int, bytes, Optional[str], Optional[str], bool]]:
        """The deliveries this end still holds state for, as `(delivery_id,
        delivery_tag, our_outcome, their_outcome, settled_here)`."""
        return self._unsettled().sync()

    # -- credit

    def grant_credit(self, credit: int) -> None:
        """A **receiver**: grants credit for `credit` more messages. Sets
        rather than adds."""
        self._grant_credit_op(credit).result()

    def drain(self) -> None:
        """A **receiver**: asks the sender to drain: consume the credit that
        is left and report."""
        self._drain_op().result()

    def stop(self) -> None:
        """A **receiver**: stops the link with `flow(link-credit=0,
        echo=true)`."""
        self._stop_op().result()

    def replenish_session_window(self) -> None:
        """A **receiver**: grows the session's incoming window back and tells
        the peer."""
        self._replenish_op().result()

    # -- sending

    def send(self, body=None, **fields: Any) -> Optional[Outcome]:
        """A **sender**: sends one message and blocks until the peer's
        `disposition` settles it, returning the `Outcome`, or `None` on a
        `settled`-mode link where no answer is coming. The synchronous form of
        `await send`: the same call with the same meaning."""
        message = self._message(body, fields)
        id_, _, _, settled = self._sent(self._send_op(message).result())
        if settled:
            return None
        return self.settled(id_)

    def send_nowait(self, body=None, **fields: Any) -> Tuple[int, bytes, int]:
        """A **sender**: sends one message without waiting for its outcome.
        Returns `(delivery_id, delivery_tag, frames)`."""
        message = self._message(body, fields)
        id_, tag, frames, _ = self._sent(self._send_op(message).result())
        return id_, tag, frames

    def settled(self, delivery_id: int) -> Outcome:
        """Blocks until one delivery's terminal state. Raises `Configuration`
        for a delivery this end is not holding."""
        (ptr,) = self._settled_op(delivery_id).result()
        return Outcome._take(ptr)

    # -- receiving

    def next_delivery(self, timeout: Optional[float] = None) -> Optional[Delivery]:
        """The next delivery, waiting at most `timeout` seconds (`None` waits
        until the link detaches).

        `timeout` is where the asyncio surface's cancellation goes: a
        coroutine that wants to stop waiting cancels its task, and a blocking
        caller has no task. An expiry returns `None` and leaves the link
        usable, because AMQP has no receive deadline and inventing one in the
        library would be inventing protocol behaviour; so does a link that
        has detached. The wait is interrupted by Ctrl-C without losing
        anything."""
        if timeout is not None:
            millis("timeout", timeout)
        try:
            return self._next(timeout)
        except Timeout:
            return None

    def __iter__(self) -> Iterator[Delivery]:
        return self

    def __next__(self) -> Delivery:
        delivery = self._next(None)
        if delivery is None:
            raise StopIteration
        return delivery

    # -- settling

    def accept(self, delivery_id: int) -> None:
        """A **receiver**: accepts a delivery."""
        self._accept_op(delivery_id).result()

    def reject(self, delivery_id: int, condition: Optional[str] = None, description: Optional[str] = None) -> None:
        """A **receiver**: rejects a delivery as invalid and unprocessable."""
        self._reject_op(delivery_id, condition, description).result()

    def release(self, delivery_id: int) -> None:
        """A **receiver**: releases a delivery: available again, and not
        counted."""
        self._release_op(delivery_id).result()

    def modify(
        self,
        delivery_id: int,
        *,
        delivery_failed: Optional[bool] = None,
        undeliverable_here: Optional[bool] = None,
    ) -> None:
        """A **receiver**: makes a delivery available again, with a note."""
        self._modify_op(delivery_id, delivery_failed, undeliverable_here).result()

    def settle_range(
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
        """Settles a range with **one** `disposition`."""
        self._settle_op(
            first, last, outcome, condition, description, delivery_failed, undeliverable_here, message_annotations
        ).result()

    def detach(
        self, *, closed: bool = True, condition: Optional[str] = None, description: Optional[str] = None
    ) -> None:
        """Detaches the link. Idempotent."""
        self._detach_op(closed, condition, description).result()

    def __repr__(self) -> str:
        return "<sync.Link>"


class Session(SessionBase):
    """One session."""

    _link_class = Link

    def outgoing_channel(self) -> int:
        """The channel this session writes into every frame it sends."""
        return self._outgoing_channel()

    def incoming_channel(self) -> Optional[int]:
        """The channel the peer writes into every frame it sends."""
        return self._incoming_channel().sync()

    def windows(self) -> Windows:
        """The six flow-control variables."""
        return self._windows().sync()

    def state(self) -> str:
        """`begun`, `beginning`, `ending`, `discarding` or `ended`."""
        return self._state().sync()

    def may_send(self) -> bool:
        """Whether the session window has room for a frame."""
        return self._may_send().sync()

    def attach(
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
        """Attaches a link and waits for the answering `attach`."""
        op = self._attach_op(
            name, role, address, snd_settle_mode, rcv_settle_mode, max_message_size, dynamic, source, target
        )
        return self._link(op.result())

    def flow(self, *, echo: bool = False) -> None:
        """Replenishes the incoming window and tells the peer."""
        self._flow_op(echo).result()

    def end(self, *, condition: Optional[str] = None, description: Optional[str] = None) -> None:
        """Ends the session. Idempotent."""
        self._end_op(condition, description).result()

    def __repr__(self) -> str:
        return "<sync.Session>"


class Connection(ConnectionBase):
    """One connection."""

    _session_class = Session

    def begin(
        self,
        *,
        incoming_window: Optional[int] = None,
        outgoing_window: Optional[int] = None,
        handle_max: Optional[int] = None,
        offered_capabilities: Optional[Sequence[str]] = None,
        desired_capabilities: Optional[Sequence[str]] = None,
    ) -> Session:
        """Begins a session and waits for the answering `begin`."""
        op = self._begin_op(incoming_window, outgoing_window, handle_max, offered_capabilities, desired_capabilities)
        return self._session(op.result())

    def close(self, *, condition: Optional[str] = None, description: Optional[str] = None) -> None:
        """Closes the connection. Idempotent."""
        self._close_op(condition, description).result()

    def closed(self) -> str:
        """Blocks until the connection leaves `open`, and reports why:
        `closed`, `closed: <condition>` or `failed: <reason>`."""
        return self._closed_text(self._closed_op().result())

    def __repr__(self) -> str:
        if self._pointer_closed:
            return "<sync.Connection dropped>"
        return f"<sync.Connection {self.state()}>"


def connect(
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
    """`weida_amqp.connect`, blocking. The reactor is the connection's and the
    caller never sees it, so no asyncio loop exists in such a process and
    none is needed."""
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
    (ptr,) = op.result()
    return Connection(ptr, context)
