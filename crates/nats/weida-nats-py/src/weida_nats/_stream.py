"""What a connection streams, for both surfaces: a subscription's messages
and the refusals of the connection.

Both are try handles (R3a): `weida_nats_subscription_next` and
`weida_nats_refusals_next` take the next item within a timeout, and a try
that gives up leaves the take in flight, so nothing it received is lost to the
library. What Python can still lose is a take that finished in the instant
its waiter was cancelled; those items are kept in `_kept` and handed out
first by the next call, so a cancelled receive gives the delivery back.
"""

import asyncio
import collections
import threading
from typing import Any, Callable, Deque, Optional

from weida_nats._convert import raw
from weida_nats._errors import AGAIN, check
from weida_nats._handle import Handle
from weida_nats._native import ffi, lib
from weida_nats._values import Message, Refusal
from weida_nats._wait import SLICE_MS, call_sync, proactor


class StreamBase(Handle):
    """A try handle of items, with the waits both surfaces build on. A class
    names its take (`_take_fn`), the C type of its out-parameter, what releases
    an item and how an item is copied out (which drops it)."""

    _take_fn: Callable
    _item_type: str
    _release: Callable
    _decode: Callable

    def __init__(self, ptr, drop: Callable, parent: object = None) -> None:
        super().__init__(ptr, drop, parent)
        self._kept: Deque[Any] = collections.deque()
        # The coroutines inside a receive, for `try_next`'s refusal to answer
        # "nothing" about a stream somebody else is reading.
        self._readers = 0

    def _keep(self, ptr) -> None:
        """Keeps an item that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append(ffi.gc(ptr, type(self)._release))

    def _kept_item(self):
        try:
            ptr = self._kept.popleft()
        except IndexError:
            return None
        ffi.gc(ptr, None)
        return type(self)._decode(ptr)

    def _attempt(self):
        out = ffi.new(self._item_type)
        ptr, take = self._p(), type(self)._take_fn
        return out, (lambda ms: take(ptr, ms, out))

    def _next(self, timeout: Optional[float]):
        """The next item, blocking for at most `timeout` seconds (`None` waits
        forever); `None` once the stream has ended and every item was taken.
        Raises `RequestTimeout` when none came."""
        kept = self._kept_item()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        call_sync(attempt, timeout)
        return None if out[0] == ffi.NULL else type(self)._decode(out[0])

    def _try(self):
        """The next item if one is queued, and `None` if not (or if the stream
        ended). Raises `BlockingIOError`, Python's own `EAGAIN`, where another
        coroutine is reading: "no item" and "somebody else is reading" are
        different facts."""
        if self._readers:
            raise BlockingIOError("another coroutine is reading this stream, and this call was told not to wait")
        kept = self._kept_item()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        rc = attempt(0)
        if rc == AGAIN:
            return None
        check(rc)
        return None if out[0] == ffi.NULL else type(self)._decode(out[0])

    async def _wait_async(self, attempt) -> None:
        """`attempt` on the running loop, through this handle's descriptor."""
        loop = asyncio.get_running_loop()
        if proactor(loop):
            await _in_thread(loop, attempt)
        else:
            await self._waiters().wait(attempt)

    async def _next_async(self):
        """`_next` on the running loop. Cancelling it loses nothing."""
        kept = self._kept_item()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        self._readers += 1
        try:
            await self._wait_async(attempt)
        except BaseException:
            # The take may have finished in the instant of the cancel.
            self._keep(out[0])
            raise
        finally:
            self._readers -= 1
        return None if out[0] == ffi.NULL else type(self)._decode(out[0])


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


class SubscriptionBase(StreamBase):
    """One `SUB`: the messages the server delivers to it, and the accessors of
    what it asked for. Dropping the object unsubscribes, as dropping the
    library's `Subscription` does."""

    _fd_of = lib.weida_nats_subscription_fd
    _take_fn = lib.weida_nats_subscription_next
    _item_type = "weida_nats_message **"
    _release = staticmethod(lib.weida_nats_message_drop)
    _decode = staticmethod(Message._take)

    def __init__(self, ptr, connection: object) -> None:
        super().__init__(ptr, lib.weida_nats_subscription_drop, connection)
        # Kept here: these three never change, and the connection holding the
        # reactor alive is the subscription's parent (a program that keeps a
        # subscription and drops the connection object still has its messages).
        sid = ffi.new("uint64_t *")
        check(lib.weida_nats_subscription_sid(ptr, sid))
        self._sid = sid[0]
        self._subject = raw(lib.weida_nats_subscription_subject, ptr) or b""
        self._queue_group = raw(lib.weida_nats_subscription_queue_group, ptr)

    def subject(self) -> bytes:
        """The subject or pattern this subscription asked for, as octets."""
        return self._subject

    def queue_group(self) -> Optional[bytes]:
        """The queue group this subscription joined, where it joined one."""
        return self._queue_group

    def sid(self) -> int:
        """The `sid` this client chose, which every `MSG` for this
        subscription carries."""
        return self._sid

    def dropped(self) -> int:
        """How many copies were dropped because the queue for this
        subscription (`subscription_queue` messages, or `max_queued_bytes`
        over the connection) was full: Core NATS is at-most-once, and
        blocking would stall every other subscription. Exact when no receive
        is in flight; while one is, the value as of the last one that began
        or finished."""
        out = ffi.new("uint64_t *")
        check(lib.weida_nats_subscription_dropped(self._p(), out))
        return out[0]

    def refusal(self) -> Optional[Refusal]:
        """The refusal that ended this subscription (the server's `-ERR`), or
        `None` where it did not end that way."""
        out = ffi.new("weida_nats_refusal **")
        if check(lib.weida_nats_subscription_refusal(self._p(), out)) == 0:
            return None
        return Refusal._take(out[0])

    def _unsubscribe_attempt(self):
        ptr = self._p()
        return lambda ms: lib.weida_nats_subscription_unsubscribe(ptr, ms)

    def _unsubscribe_after_attempt(self, max_msgs: int):
        ptr = self._p()
        return lambda ms: lib.weida_nats_subscription_unsubscribe_after(ptr, max_msgs, ms)

    def _repr(self, module: str) -> str:
        group = ""
        if self._queue_group is not None:
            group = f" queue_group={self._queue_group.decode('utf-8', 'replace')!r}"
        return f"<{module}.Subscription {self._subject.decode('utf-8', 'replace')!r} sid={self._sid}{group}>"


class RefusalsBase(StreamBase):
    """The refusals the server sent from the moment of the call that made
    this reader on: an `-ERR` that leaves the connection alone. `refusal_queue`
    bounds what is kept; `lost()` counts what the reader fell too far behind
    to have kept."""

    _fd_of = lib.weida_nats_refusals_fd
    _take_fn = lib.weida_nats_refusals_next
    _item_type = "weida_nats_refusal **"
    _release = staticmethod(lib.weida_nats_refusal_drop)
    _decode = staticmethod(Refusal._take)

    def __init__(self, ptr, connection: object) -> None:
        super().__init__(ptr, lib.weida_nats_refusals_drop, connection)

    def lost(self) -> int:
        """How many refusals were not kept because the reader was too far
        behind (`refusal_queue`)."""
        out = ffi.new("uint64_t *")
        check(lib.weida_nats_refusals_lost(self._p(), out))
        return out[0]

