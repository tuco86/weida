"""The stream of what arrived on one connection, for both surfaces.

`Events` is a try handle (R3a): `weida_mqtt_events_next` takes the next event
within a timeout, and a try that gives up leaves the take in flight, so
nothing it received is lost to the library. What Python can still lose is a
take that finished in the instant its waiter was cancelled; those events are
kept in `_kept` and handed out first by the next call, so a cancelled receive
gives the delivery back.
"""

import asyncio
import collections
import threading
from typing import Any, Deque, Optional, Tuple

from weida_mqtt._convert import text
from weida_mqtt._errors import AGAIN, Configuration, build, check
from weida_mqtt._handle import Handle
from weida_mqtt._native import ffi, lib
from weida_mqtt._values import Completion, Delivery
from weida_mqtt._wait import _SLICE_MS, _proactor, call_sync

# `(kind, value)`: `("delivered", Delivery)`, `("completed", (packet_id,
# Completion))`, `("abandoned", (packet_id, cause))` or `("disconnected",
# MqttError)`.
Event = Tuple[str, Any]


def decode(ptr) -> Event:
    """Copies an event handle out and drops it."""
    try:
        kind = lib.weida_mqtt_event_kind(ptr)
        if kind == lib.WEIDA_MQTT_EVENT_DELIVERED:
            out = ffi.new("weida_mqtt_delivery **")
            check(lib.weida_mqtt_event_take_delivery(ptr, out))
            return "delivered", Delivery._take(out[0])
        if kind == lib.WEIDA_MQTT_EVENT_COMPLETED:
            packet_id = ffi.new("uint16_t *")
            lib.weida_mqtt_event_packet_id(ptr, packet_id)
            completion_kind, reason = ffi.new("int *"), ffi.new("int *")
            lib.weida_mqtt_event_completion(ptr, completion_kind, reason)
            return "completed", (packet_id[0], Completion._of(completion_kind[0], reason[0]))
        message = text(lib.weida_mqtt_event_error_message, ptr) or ""
        if kind == lib.WEIDA_MQTT_EVENT_ABANDONED:
            packet_id = ffi.new("uint16_t *")
            lib.weida_mqtt_event_packet_id(ptr, packet_id)
            return "abandoned", (packet_id[0], message)
        if kind == lib.WEIDA_MQTT_EVENT_DISCONNECTED:
            reason = lib.weida_mqtt_event_error_reason(ptr)
            failure = build(
                lib.weida_mqtt_event_error_code(ptr) or lib.WEIDA_MQTT_ENOT_CONNECTED,
                None if reason < 0 else reason,
                message,
                None,
                lib.weida_mqtt_event_error_os_code(ptr),
            )
            return "disconnected", failure
        # A kind this library version added and this package does not know:
        # reported as such rather than mapped onto one of the above, because
        # guessing which is what a caller would then have to un-guess.
        raise Configuration(
            f"this package does not know the event kind {kind}; weida-mqtt (Python) is older than libweida_mqtt"
        )
    finally:
        lib.weida_mqtt_event_drop(ptr)


class EventsBase(Handle):
    """The events handle with the waits both surfaces build on."""

    _fd_of = lib.weida_mqtt_events_fd

    def __init__(self, ptr, parent: object = None) -> None:
        super().__init__(ptr, lib.weida_mqtt_events_drop, parent)
        self._kept: Deque[Any] = collections.deque()

    def _keep(self, ptr) -> None:
        """Keeps an event that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append(ffi.gc(ptr, lib.weida_mqtt_event_drop))

    def _kept_event(self) -> Optional[Event]:
        try:
            ptr = self._kept.popleft()
        except IndexError:
            return None
        ffi.gc(ptr, None)
        return decode(ptr)

    def _attempt(self):
        out = ffi.new("weida_mqtt_event **")
        ptr = self._p()
        return out, (lambda ms: lib.weida_mqtt_events_next(ptr, ms, out))

    def _next(self, timeout: Optional[float]) -> Optional[Event]:
        """The next event of any kind, blocking for at most `timeout`
        seconds (`None` waits forever); `None` once the connection task has
        finished and every event was taken. Raises `Timeout` when none came."""
        kept = self._kept_event()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        call_sync(attempt, timeout)
        return None if out[0] == ffi.NULL else decode(out[0])

    async def _next_async(self) -> Optional[Event]:
        """`_next` on the running loop, through the events' descriptor.
        Cancelling it loses nothing."""
        kept = self._kept_event()
        if kept is not None:
            return kept
        out, attempt = self._attempt()
        loop = asyncio.get_running_loop()
        try:
            if _proactor(loop):
                await _in_thread(loop, attempt)
            else:
                await self._waiters().wait(attempt)
        except BaseException:
            # The take may have finished in the instant of the cancel.
            self._keep(out[0])
            raise
        return None if out[0] == ffi.NULL else decode(out[0])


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
                rc = attempt(_SLICE_MS)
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
