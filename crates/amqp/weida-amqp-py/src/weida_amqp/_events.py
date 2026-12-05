"""The stream of deliveries of one link, for both surfaces.

A link is a try handle (R3a): `weida_amqp_link_next_delivery` takes the next
delivery within a timeout, and a try that gives up leaves the take in flight,
so nothing it received is lost to the library. What Python can still lose is a
take that finished in the instant its waiter was cancelled; those deliveries
are kept in `_kept` and handed out first by the next call, so a cancelled
receive gives the delivery back.
"""

import asyncio
import collections
from typing import Any, Deque, Optional

from weida_amqp._handle import Handle
from weida_amqp._native import ffi, lib
from weida_amqp._values import Delivery
from weida_amqp._wait import call_sync, in_thread, proactor


class DeliveryStream(Handle):
    """A link handle with the waits both surfaces build on."""

    _fd_of = lib.weida_amqp_link_events_fd

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_amqp_link_drop, parent)
        self._kept: Deque[Any] = collections.deque()

    def _keep(self, ptr) -> None:
        """Keeps a delivery that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append(ffi.gc(ptr, lib.weida_amqp_delivery_drop))

    def _kept_delivery(self) -> Optional[Delivery]:
        try:
            ptr = self._kept.popleft()
        except IndexError:
            return None
        ffi.gc(ptr, None)
        return Delivery._take(ptr)

    def _delivery_attempt(self):
        out = ffi.new("weida_amqp_delivery **")
        ptr = self._p()
        return out, (lambda ms: lib.weida_amqp_link_next_delivery(ptr, ms, out))

    def _next(self, timeout: Optional[float]) -> Optional[Delivery]:
        """The next delivery, blocking for at most `timeout` seconds (`None`
        waits forever); `None` once the link has detached and every delivery
        was taken. Raises `Timeout` when none came."""
        kept = self._kept_delivery()
        if kept is not None:
            return kept
        out, attempt = self._delivery_attempt()
        call_sync(attempt, timeout)
        return None if out[0] == ffi.NULL else Delivery._take(out[0])

    async def _next_async(self) -> Optional[Delivery]:
        """`_next` on the running loop, through the link's descriptor.
        Cancelling it loses nothing."""
        kept = self._kept_delivery()
        if kept is not None:
            return kept
        out, attempt = self._delivery_attempt()
        loop = asyncio.get_running_loop()
        try:
            if proactor(loop):
                await in_thread(loop, attempt)
            else:
                await self._waiters().wait(attempt)
        except BaseException:
            # The take may have finished in the instant of the cancel.
            self._keep(out[0])
            raise
        return None if out[0] == ffi.NULL else Delivery._take(out[0])
