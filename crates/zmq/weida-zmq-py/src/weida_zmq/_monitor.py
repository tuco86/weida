"""`zmq_socket_monitor`, twice over: an async iterator and the `inproc` PAIR.

One publisher, two renderings, and the octets decided in exactly one place,
the library. `async for event in socket.monitor():` hands the application
typed events, so a Python program that wants to know about a reconnect does
not have to decode a two-frame message first; `await monitor.serve_pair(pair)`
writes the same events onto a PAIR socket in libzmq's two-frame form, which is
what the zguide's Espresso recipe reads and what a port from C expects.

A monitor ends when its socket is gone, which the library reports as
`ENOTSOCK`. For an `async for` that is not an error, it is the end of the
iteration, so exactly that one errno becomes `StopAsyncIteration`, and
nothing else does: a lagging monitor (`EAGAIN`, events dropped) still arrives
as the exception it is.
"""

import collections
from typing import Deque

from weida_zmq._convert import text
from weida_zmq._errors import check, telling_the_library_apart
from weida_zmq._handle import Handle
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Spec
from weida_zmq._values import MonitorEvent
from weida_zmq._wait import held

SERVE_PAIR = Spec("weida_zmq_monitor_serve_pair_op", "weida_zmq_monitor_serve_pair")


def decode(ptr) -> MonitorEvent:
    """Copies an event handle out and drops it."""
    try:
        return MonitorEvent(
            lib.weida_zmq_monitor_event_id(ptr),
            text(lib.weida_zmq_monitor_event_endpoint, ptr) or "",
            text(lib.weida_zmq_monitor_event_reason, ptr) or "",
            lib.weida_zmq_monitor_event_value(ptr),
        )
    finally:
        lib.weida_zmq_monitor_event_drop(ptr)


class MonitorBase(Handle):
    """A socket's connection lifecycle, as typed events."""

    _fd_of = lib.weida_zmq_monitor_fd

    def __init__(self, ptr) -> None:
        super().__init__(ptr, lib.weida_zmq_monitor_drop)
        # An event taken in the instant its waiter was cancelled (R3a).
        self._kept: Deque = collections.deque()

    def _attempt(self):
        out = ffi.new("weida_zmq_monitor_event **")
        return out, telling_the_library_apart(lambda ms: held(lib.weida_zmq_monitor_recv, self, ms, out))

    def _keep(self, ptr) -> None:
        if ptr != ffi.NULL:
            self._kept.append(ffi.gc(ptr, lib.weida_zmq_monitor_event_drop))

    def _kept_event(self):
        try:
            ptr = self._kept.popleft()
        except IndexError:
            return None
        ffi.gc(ptr, None)
        return decode(ptr)

    def _take_now(self) -> MonitorEvent:
        """`ZMQ_DONTWAIT`: the next event if one is queued."""
        kept = self._kept_event()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        check(attempt(0))
        return decode(out[0])

    def __repr__(self) -> str:
        return "<weida_zmq.Monitor>"
