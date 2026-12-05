"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the stem its C op functions share
(`weida_mqtt_<stem>_op_wait`, `_op_fd`, `_op_drop`), its start function and
the C types its wait writes.
"""

from typing import Callable, Optional, Tuple

from weida_mqtt._auth import Serving
from weida_mqtt._errors import check
from weida_mqtt._native import ffi, lib
from weida_mqtt._wait import Waiters, call_async, call_sync


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, stem: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = f"weida_mqtt_{stem}_op"
        self.start = getattr(lib, f"weida_mqtt_{start}")
        self.wait = getattr(lib, f"{self.type}_wait")
        self.fd = getattr(lib, f"{self.type}_fd")
        self.drop = getattr(lib, f"{self.type}_drop")
        self.outs = outs


CONNECT = Spec("client_connect", "client_connect_full", ("weida_mqtt_client **", "weida_mqtt_events **"))
PUBLISH = Spec("client_publish", "client_publish", ("int *", "int *"))
SUBSCRIBE = Spec("client_subscribe", "client_subscribe_with", ("weida_mqtt_reason_codes **",))
UNSUBSCRIBE = Spec("client_unsubscribe", "client_unsubscribe", ("weida_mqtt_reason_codes **",))
PING = Spec("client_ping", "client_ping")
DISCONNECT = Spec("client_disconnect", "client_disconnect_with")
REAUTHENTICATE = Spec("client_reauthenticate", "client_reauthenticate")


class Op:
    """One started op. Its result is taken once, by `result` or
    `result_async`, which drop the op; dropping an op that did not finish
    cancels it, and withdraws a publish that is not yet on the wire."""

    def __init__(self, spec: Spec, ptr) -> None:
        self._spec = spec
        self._ptr = ptr

    @classmethod
    def start(cls, spec: Spec, *args) -> "Op":
        """Calls `spec`'s start function, which takes the op's out-parameter
        last."""
        out = ffi.new(spec.type + " **")
        check(spec.start(*args, out))
        return cls(spec, out[0])

    def _attempt(self) -> Tuple[Callable[[int], int], tuple]:
        outs = tuple(ffi.new(ctype) for ctype in self._spec.outs)
        wait, ptr = self._spec.wait, self._ptr
        return (lambda ms: wait(ptr, ms, *outs)), outs

    def result(self, serving: Optional[Serving] = None) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter. `serving` answers the authentication
        requests that come while it waits. Ctrl-C ends the wait."""
        attempt, outs = self._attempt()
        try:
            if serving is None:
                call_sync(attempt, None)
            else:
                serving.call_sync(attempt, self._fd)
            return tuple(out[0] for out in outs)
        finally:
            self._drop()

    async def result_async(self, serving: Optional[Serving] = None) -> tuple:
        """`result` on the running loop, through the op's descriptor.
        Cancelling it drops the op."""
        attempt, outs = self._attempt()
        waiters = Waiters(self._fd)
        try:
            if serving is None:
                await call_async(waiters, attempt, self._drop)
            else:
                await serving.call_async(waiters, attempt, self._drop, self._fd)
            return tuple(out[0] for out in outs)
        finally:
            waiters.close()
            self._drop()

    def _fd(self) -> int:
        out = ffi.new("int64_t *")
        check(self._spec.fd(self._ptr, out))
        return out[0]

    def _drop(self) -> None:
        ptr, self._ptr = self._ptr, None
        if ptr is not None:
            self._spec.drop(ptr)
