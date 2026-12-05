"""A try handle (R3a) for both surfaces: the stream of chunks of a body and
the stream of exchanges a server accepts.

A try (`weida_http_body_reader_chunk`, `weida_http_server_accept`) takes the
next item within a timeout, and a try that gives up leaves the take in flight,
so nothing it received is lost to the library. What Python can still lose is
a take that finished in the instant its waiter was cancelled; those items are
kept in `_kept` and handed out first by the next call, so a cancelled receive
gives the item back.
"""

import asyncio
import collections
from typing import Any, Callable, Deque, Optional

from weida_http._handle import Handle
from weida_http._native import ffi
from weida_http._wait import call_sync, in_thread, proactor


class Tries(Handle):
    """A handle that is a try handle. A subclass names the C try
    (`_take_fn(ptr, timeout_ms, out)`), the type of its out-parameter and how
    the item behind the pointer becomes a Python value (`_decode`, which
    takes ownership of the pointer)."""

    _take_fn: Callable
    _out_type: str

    def __init__(self, ptr, drop: Callable, parent: object = None) -> None:
        super().__init__(ptr, drop, parent)
        self._kept: Deque[Any] = collections.deque()

    def _decode(self, ptr) -> Any:
        """The Python value of the item `ptr` points to; releases `ptr`."""
        raise NotImplementedError

    def _keep(self, ptr) -> None:
        """Keeps an item that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append(self._decode(ptr))

    def _attempt(self):
        out = ffi.new(self._out_type + " *")
        ptr = self._p()
        take = type(self)._take_fn
        return out, (lambda ms: take(ptr, ms, out))

    def _next(self, timeout: Optional[float]) -> Optional[Any]:
        """The next item, blocking for at most `timeout` seconds (`None`
        waits forever); `None` where the stream ended in an orderly way.
        Raises `Timeout` when none came, which leaves the take in flight."""
        if self._kept:
            return self._kept.popleft()
        out, attempt = self._attempt()
        call_sync(attempt, timeout)
        return None if out[0] == ffi.NULL else self._decode(out[0])

    async def _next_async(self) -> Optional[Any]:
        """`_next` on the running loop, through the handle's descriptor.
        Cancelling it loses nothing."""
        if self._kept:
            return self._kept.popleft()
        out, attempt = self._attempt()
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
        return None if out[0] == ffi.NULL else self._decode(out[0])
