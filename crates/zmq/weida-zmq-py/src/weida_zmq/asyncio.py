"""The asyncio surface: every call is a coroutine, driven on the reactor the
context owns; nothing blocks the event loop and nothing holds the GIL while
waiting.

```python
import asyncio
import weida_zmq

async def main():
    context = weida_zmq.Context()
    server = weida_zmq.RepSocket(context)
    client = weida_zmq.ReqSocket(context)
    endpoint = await server.bind("tcp://127.0.0.1:0")   # the chosen port
    await client.connect(endpoint)

    await client.send(b"Hello")
    assert await server.recv() == [b"Hello"]
    await server.send(b"World")
    assert await client.recv() == [b"World"]

    await context.shutdown()

asyncio.run(main())
```

A cancelled task cancels the operation underneath rather than leaving it
running: a receive leaves the message queued, and a send that had not left is
not sent.

# Why every awaiting call is a coroutine

Even the calls the library answers synchronously (`connect`, `unbind`,
`last_endpoint`, `close`) are awaited here. They need the socket, the socket
may be held by a send that waits for room, and a *synchronous* Python method
that waited for it would block the event-loop thread itself, the one thing an
asyncio library must never do. The two `_nowait` methods are the exception,
and they are exempt because they never wait for anything: they report
`EAGAIN` instead of queueing, because they were told not to wait.

`weida_zmq.asyncio` is also where to import these classes by their full name:
`weida_zmq.Context`, `weida_zmq.ReqSocket` and the rest are the classes of this
module.
"""

import asyncio
import threading
from typing import Callable, Optional

from weida_zmq._context import ContextBase
from weida_zmq._convert import binary, byte_args, c_string, timeout as checked_timeout
from weida_zmq._devices import start as start_device
from weida_zmq._devices import statistics
from weida_zmq._errors import AGAIN, ENOTSOCK, check, is_busy
from weida_zmq._handle import Handle
from weida_zmq._monitor import SERVE_PAIR, MonitorBase, decode
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Op, Spec, expired
from weida_zmq._sockets import HALVES, SOCKETS, Port, SocketBase, SocketShape, endpoint_text, peers_of
from weida_zmq._values import Discarded, MonitorEvent, Multipart, ProxyStatistics, Published, Sent, from_c, to_c
from weida_zmq._wait import SLICE_MS, proactor

__all__ = ["Context", "Monitor", "proxy", "proxy_steerable"]


async def _in_thread(loop: asyncio.AbstractEventLoop, attempt) -> None:
    """The wait of a loop that cannot watch a descriptor (the Windows
    Proactor loop): short tries in an executor thread, which a cancel ends
    within one slice. A cancel waits for the thread to end, not for the
    executor's future (which a cancel completes at once), so a take that
    finished meanwhile is in the caller's `out` when it looks."""
    stop = threading.Event()
    ended: "asyncio.Future[None]" = loop.create_future()

    def settle(failure: Optional[BaseException]) -> None:
        if not ended.done():
            if failure is None:
                ended.set_result(None)
            else:
                ended.set_exception(failure)

    def run() -> None:
        failure = None
        try:
            while not stop.is_set():
                rc = attempt(SLICE_MS)
                if rc != AGAIN:
                    check(rc)
                    break
        except BaseException as raised:  # noqa: BLE001 - handed to the awaiting task
            failure = raised
        try:
            loop.call_soon_threadsafe(settle, failure)
        except RuntimeError:
            pass  # the loop closed: nobody is awaiting

    loop.run_in_executor(None, run)
    try:
        await asyncio.shield(ended)
    except asyncio.CancelledError:
        stop.set()
        try:
            await ended
        except Exception:  # noqa: BLE001 - the wait failed as it was cancelled; the cancel wins
            pass
        raise


async def _waiting(handle: Handle, attempt, limit: Optional[float]) -> None:
    """Awaits `attempt` through `handle`'s descriptor, for at most `limit`
    seconds (`None` waits as long as the library's own timeouts allow)."""
    loop = asyncio.get_running_loop()
    if proactor(loop):
        waiting = _in_thread(loop, attempt)
    else:
        waiting = handle._waiters().wait(attempt)
    if limit is None:
        await waiting
        return
    try:
        await asyncio.wait_for(waiting, limit)
    except asyncio.TimeoutError:
        raise expired() from None


class _Awaiting:
    """What every port of this surface does with a C call that may find the
    socket held by an op in flight: call again once it is released."""

    async def _ready(self, call: Callable[[], int]) -> int:
        delay = 0.0
        while True:
            rc = call()
            if not is_busy(rc):
                return check(rc)
            await asyncio.sleep(delay)
            delay = min(max(delay * 2, 0.0005), 0.01)

    async def _start(self, spec: Spec, *args) -> Op:
        out = ffi.new(spec.type + " **")
        await self._ready(lambda: spec.start(*args, out))
        return Op(spec, out[0])

    async def _take_async(self, limit: Optional[float]) -> Multipart:
        kept = self._kept_message()
        if kept is not None:
            return kept
        out, attempt = self._recv_attempt()
        try:
            await _waiting(self, attempt, limit)
        except BaseException:
            # The take may have finished in the instant of the cancel.
            self._keep(out[0])
            raise
        return from_c(out[0])


class _Recv:
    async def recv(self, *, timeout: Optional[float] = None) -> Multipart:
        """Receives the next message, whole.

        Bounded by `ZMQ_RCVTIMEO`, or by `timeout` seconds when one is
        given; either way the expiry is `EAGAIN`. A cancelled task leaves the
        socket usable and the message unread."""
        return await self._take_async(checked_timeout(timeout))

    def recv_nowait(self) -> Multipart:
        """`ZMQ_DONTWAIT`: the message if one is queued, `EAGAIN` if not."""
        return self._take_now()


class _Transmit:
    async def send(self, message, *, timeout: Optional[float] = None) -> None:
        """Sends a message: a `Multipart`, one `bytes` frame, or an iterable of
        frames. All frames or none.

        This socket type blocks rather than discarding, bounded by
        `ZMQ_SNDTIMEO` or by `timeout` seconds when one is given; the expiry
        is `EAGAIN` and the message is still the caller's."""
        limit = checked_timeout(timeout)
        handle = to_c(message)
        op = await self._start(self._spec("send"), self._p(), handle)
        await op.result_async(limit)

    def send_nowait(self, message) -> None:
        """`ZMQ_DONTWAIT`: queues the message or reports `EAGAIN`."""
        check(self._fn("try_send")(self._p(), to_c(message)))


class _Report:
    async def send(self, message) -> Sent:
        """Sends a message and reports what became of it.

        This socket type's mute action is *drop*, so a full queue is a `Sent`
        saying `dropped` rather than an exception or a wait: libzmq returns
        success for both and this does not."""
        handle = to_c(message)
        op = await self._start(self._spec("send", ("int *",)), self._p(), handle)
        (sent,) = await op.result_async()
        return Sent(sent == lib.WEIDA_ZMQ_SENT_QUEUED)


class _ReportNow:
    def send_nowait(self, message) -> Sent:
        """`ZMQ_DONTWAIT`, with the same report. A REP socket has no such
        form: its reply is delivered to the peer that asked or discarded
        because that peer is gone, so it never waits for room."""
        sent = ffi.new("int *")
        check(self._fn("try_send")(self._p(), to_c(message), sent))
        return Sent(sent[0] == lib.WEIDA_ZMQ_SENT_QUEUED)


class _Publish:
    async def send(self, message) -> Published:
        """Publishes a message to every subscriber whose subscription matches
        its first frame.

        A publisher never blocks: the answer is a `Published` counting the
        subscribers that took a copy and the ones whose queue was full, which
        is the only place that number exists."""
        handle, out = to_c(message), ffi.new("weida_zmq_published *")
        await self._ready(lambda: self._fn(self._publishes_as)(self._p(), handle, out))
        return Published._of(out[0])

    def send_nowait(self, message) -> Published:
        """The same thing without the coroutine, since a publish never waits.
        `EAGAIN` only if a send holds the socket."""
        out = ffi.new("weida_zmq_published *")
        check(self._fn(self._publishes_as)(self._p(), to_c(message), out))
        return Published._of(out[0])


class _Subscribe:
    async def subscribe(self, prefix) -> None:
        """Subscribes to a prefix. An empty prefix matches everything.

        Subscriptions are additive and **not** idempotent, which is
        29/PUBSUB's rule: two subscriptions to one prefix need two
        cancellations."""
        data, length = byte_args(binary("prefix", prefix))
        await self._ready(lambda: self._fn("subscribe")(self._p(), data, length))

    async def unsubscribe(self, prefix) -> None:
        """Cancels one subscription to a prefix."""
        data, length = byte_args(binary("prefix", prefix))
        await self._ready(lambda: self._fn("unsubscribe")(self._p(), data, length))


class _Split:
    async def split(self):
        """Splits the socket into a sending half and a receiving half, usable
        **at the same time** from two coroutines.

        This socket type's two directions are independent, so a task parked
        in the receiving half's `recv` does not hold up the sending half's
        `send`. The connections stay while either half lives.

        **This object is retired by the call**: every later method on it
        raises `ENOTSOCK` naming the split, because the socket now lives in
        its halves."""
        pointer = self._p()
        send, receive = ffi.new(f"weida_zmq_{self._halves[0]} **"), ffi.new(f"weida_zmq_{self._halves[1]} **")
        split = self._fn("split")
        loop = asyncio.get_running_loop()
        try:
            # It waits for an op in flight, so not on the loop's thread.
            await loop.run_in_executor(None, lambda: check(split(pointer, send, receive)))
        finally:
            self._consumed(
                "this socket was split into a sending and a receiving half; use the halves split() returned"
            )
        return _HALF_CLASSES[self._half_names[0]](send[0]), _HALF_CLASSES[self._half_names[1]](receive[0])


_MIXINS = {
    "recv": _Recv,
    "transmit": _Transmit,
    "report": _Report,
    "report_now": _ReportNow,
    "publish": _Publish,
    "subscribe": _Subscribe,
    "split": _Split,
}


def _class(shape, base, module="weida_zmq", **namespace):
    mixins = tuple(_MIXINS[flag] for flag in shape.flags)
    members = {
        "__doc__": shape.doc,
        "__module__": module,
        "__qualname__": shape.name,
        "_stem": shape.stem,
        "_publishes_as": shape.publishes_as,
        **namespace,
    }
    if "recv" in shape.flags:
        members["_fd_of"] = getattr(lib, f"weida_zmq_{shape.stem}_fd")
    return type(shape.name, mixins + (base,), members)


class _Half(Port, _Awaiting):
    """A half of a split socket: one direction of its connections."""


_HALF_CLASSES = {shape.name: _class(shape, _Half) for shape in HALVES}


class _Socket(SocketBase, _Awaiting):
    """A socket: the endpoint surface every socket type has."""

    async def bind(self, endpoint: str) -> str:
        """Binds an endpoint and returns the one actually bound.

        `tcp://127.0.0.1:0` comes back with the port the kernel chose, which
        is the only way to learn a wildcard port: libzmq's `ZMQ_LAST_ENDPOINT`."""
        spec = self._spec("bind", ("weida_zmq_endpoint **",))
        op = await self._start(spec, self._p(), c_string("endpoint", endpoint))
        (bound,) = await op.result_async()
        return endpoint_text(bound)

    async def connect(self, endpoint: str) -> None:
        """Connects an endpoint. Returns as soon as the peer exists, like
        `zmq_connect`: the queue is there and the dialling happens behind
        it."""
        name = c_string("endpoint", endpoint)
        await self._ready(lambda: self._fn("connect")(self._p(), name))

    async def unbind(self, endpoint: str) -> None:
        """Stops accepting on an endpoint. Peers already accepted there keep
        their connections."""
        name = c_string("endpoint", endpoint)
        await self._ready(lambda: self._fn("unbind")(self._p(), name))

    async def disconnect(self, endpoint: str) -> Discarded:
        """Disconnects an endpoint and reports what its queues held."""
        name, out = c_string("endpoint", endpoint), ffi.new("weida_zmq_discarded *")
        await self._ready(lambda: self._fn("disconnect")(self._p(), name, out))
        return Discarded(out.outgoing, out.incoming)

    async def last_endpoint(self) -> Optional[str]:
        """`ZMQ_LAST_ENDPOINT`: the last endpoint bound or connected, or
        `None` when there has been neither."""
        out = ffi.new("weida_zmq_endpoint **")
        found = await self._ready(lambda: self._fn("last_endpoint")(self._p(), out))
        return endpoint_text(out[0]) if found == 1 else None

    async def peer_count(self) -> int:
        """Peers this socket may send to right now."""
        out = ffi.new("uint64_t *")
        await self._ready(lambda: self._fn("peer_count")(self._p(), out))
        return out[0]

    async def peers(self) -> list:
        """Every connection this socket has, connected or not, as a
        snapshot: what the peer announced, what a ZAP handler said about it,
        and what the kernel says about a local one."""
        out = ffi.new("weida_zmq_peers **")
        await self._ready(lambda: self._fn("connections")(self._p(), out))
        return peers_of(out[0])

    async def monitor(self, events: Optional[int] = None) -> "Monitor":
        """`zmq_socket_monitor`: this socket's connection lifecycle as an
        async iterator of typed events, replacing any monitor installed
        before.

        `events` is libzmq's bit mask of `ZMQ_EVENT_*`; every event by
        default."""
        mask = lib.WEIDA_ZMQ_EVENTS_ALL if events is None else events
        if isinstance(mask, bool) or not isinstance(mask, int) or not 0 <= mask <= 0xFFFF:
            raise ValueError("events is a mask of ZMQ_EVENT_* bits, 0 to 65535")
        out = ffi.new("weida_zmq_monitor **")
        await self._ready(lambda: self._fn("monitor")(self._p(), mask, out))
        return Monitor(out[0])

    async def close(self) -> None:
        """`zmq_close`: stops accepting and dialling, and destroys every
        queue. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when
        Python collects the object (or `drop()` releases it)."""
        await self._ready(lambda: self._fn("close")(self._p()))


def _socket(shape: SocketShape):
    halves = {}
    if shape.halves is not None:
        stems = {half.name: half.stem for half in HALVES}
        halves = {"_halves": tuple(stems[name] for name in shape.halves), "_half_names": shape.halves}
    return _class(shape, _Socket, _kind=shape.kind, _shape=shape, **halves)


_CLASSES = {shape.name: _socket(shape) for shape in SOCKETS}
globals().update(_CLASSES)
globals().update(_HALF_CLASSES)
__all__ += [shape.name for shape in SOCKETS] + [shape.name for shape in HALVES]


class Context(ContextBase):
    """A context that owns its reactor: the `inproc://` namespace, the socket
    ceiling and the threads every socket made on it runs on.

    Every call that waits is a coroutine; `Context.shutdown` is one."""

    async def shutdown(self) -> int:
        """`zmq_ctx_term`, with a bound: admits no further socket, then waits
        at most `close_budget` for the open ones to be closed.

        Returns how many sockets were still open when the budget ran out: a
        number to log or retry against, not an exception, because a peer
        that will not go away is not this call's failure. May be called
        again, to count again."""
        (outstanding,) = await self._shutdown_op().result_async()
        return int(outstanding)


class Monitor(MonitorBase):
    """A socket's connection lifecycle: an async iterator of typed events."""

    def __aiter__(self) -> "Monitor":
        return self

    async def __anext__(self) -> MonitorEvent:
        return await self.recv()

    async def recv(self) -> MonitorEvent:
        """The next event, waiting for one.

        `EAGAIN` when events were dropped because the application did not
        read them (the monitor holds `MONITOR_CAPACITY` of them); the stream
        continues after that. `StopAsyncIteration` when the monitored socket
        is gone, which is the end of the stream and not a failure."""
        kept = self._kept_event()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        try:
            await _waiting(self, attempt, None)
        except ENOTSOCK:
            raise StopAsyncIteration from None
        except BaseException:
            self._keep(out[0])
            raise
        return decode(out[0])

    def recv_nowait(self) -> MonitorEvent:
        """`ZMQ_DONTWAIT`: the next event if one is queued."""
        return self._take_now()

    async def serve_pair(self, pair) -> None:
        """Renders the same events onto a PAIR socket in libzmq's two-frame
        `inproc://` form, which is what the zguide's Espresso recipe reads.

        Runs until the monitored socket is gone, and returns then. The events
        it writes are the ones published from this call onwards. Cancelling
        the task gives the PAIR socket back."""
        if not isinstance(pair, _Socket) or pair._kind != "PAIR":
            raise TypeError("serve_pair takes a PairSocket")
        op = Op.start(SERVE_PAIR, self._p(), pair._p())
        await op.result_async()


async def proxy(frontend, backend, capture=None) -> ProxyStatistics:
    """`zmq_proxy`: forwards between `frontend` and `backend`, both directions,
    one message at a time.

    Runs until the sockets go away, which is a device's normal ending: a
    proxy is a program's main loop, and a caller that wants to stop it on
    purpose wants `proxy_steerable` or an `asyncio.Task` it can cancel (which
    gives the sockets back). Returns the counters it accumulated.

    Every message crossing in either direction is copied to `capture` when
    one is given, which is the zguide's Espresso recipe: a proxy is where a
    trace belongs, because it is the one place both directions pass
    through."""
    # `ends` stays alive until the op is waited for: the op runs over them.
    op, ends = start_device(frontend, backend, capture)
    return statistics(await op.result_async())


async def proxy_steerable(frontend, backend, control, capture=None) -> ProxyStatistics:
    """`zmq_proxy_steerable`: the same proxy with libzmq's control socket.

    `CONTROL_PAUSE` stops reading either side, `CONTROL_RESUME` starts again,
    `CONTROL_STATISTICS` replies with the eight counters on the control
    socket, and `CONTROL_TERMINATE` ends the proxy and returns them."""
    op, ends = start_device(frontend, backend, capture, control)
    return statistics(await op.result_async())
