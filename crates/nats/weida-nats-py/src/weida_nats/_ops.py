"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the stem its C op functions share
(`weida_nats_<stem>_op_wait`, `_op_fd`, `_op_drop`), its start function and
the C types its wait writes. The types that are handles are released when the
wait wrote one that nobody received (a task cancelled in the instant its
result arrived), so a cancelled `subscribe` does not leave a subscription
behind.
"""

from typing import Callable, Optional, Tuple

from weida_nats._errors import check
from weida_nats._native import ffi, lib
from weida_nats._nonce import Serving
from weida_nats._wait import Waiters, call_async, call_sync

# The C types a wait writes that are handles, and what releases each.
_RELEASE = {
    "weida_nats_connection **": "weida_nats_connection_drop",
    "weida_nats_subscription **": "weida_nats_subscription_drop",
    "weida_nats_message **": "weida_nats_message_drop",
    "weida_nats_replies **": "weida_nats_replies_drop",
    "weida_nats_state **": "weida_nats_state_drop",
}


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, stem: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = f"weida_nats_{stem}_op"
        self.start = getattr(lib, f"weida_nats_{start}")
        self.wait = getattr(lib, f"{self.type}_wait")
        self.fd = getattr(lib, f"{self.type}_fd")
        self.drop = getattr(lib, f"{self.type}_drop")
        self.outs = outs
        self.releases = tuple(getattr(lib, _RELEASE[out]) if out in _RELEASE else None for out in outs)


CONNECT = Spec("connection_connect", "connection_connect", ("weida_nats_connection **",))
CONNECT_TLS = Spec("connection_connect", "connection_connect_tls", ("weida_nats_connection **",))
PUBLISH = Spec("connection_publish", "connection_publish")
PUBLISH_WITH = Spec("connection_publish", "connection_publish_with")
SUBSCRIBE = Spec("connection_subscribe", "connection_subscribe", ("weida_nats_subscription **",))
SUBSCRIBE_WITH_QUEUE_GROUP = Spec(
    "connection_subscribe", "connection_subscribe_with_queue_group", ("weida_nats_subscription **",)
)
REQUEST = Spec("connection_request", "connection_request", ("weida_nats_message **",))
REQUEST_MANY = Spec("connection_request_many", "connection_request_many", ("weida_nats_replies **",))
FLUSH = Spec("connection_flush", "connection_flush")
CLOSE = Spec("connection_close", "connection_close")
LAME_DUCK_NOTICE = Spec("connection_lame_duck_notice", "connection_lame_duck_notice", ("int *",))
CLOSED = Spec("connection_closed", "connection_closed", ("weida_nats_state **",))


class Op:
    """One started op. Its result is taken once, by `result` or
    `result_async`, which drop the op; dropping an op that did not finish
    cancels it."""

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

    def _release(self, outs: tuple) -> None:
        """Releases the handles a wait wrote that no caller received."""
        for out, release in zip(outs, self._spec.releases):
            if release is not None and out[0] != ffi.NULL:
                release(out[0])
                out[0] = ffi.NULL

    def result(self, serving: Optional[Serving] = None) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter. `serving` answers the nonce requests that
        come while it waits. Ctrl-C ends the wait."""
        attempt, outs = self._attempt()
        try:
            if serving is None:
                call_sync(attempt, None)
            else:
                serving.call_sync(attempt, self._fd)
            return tuple(out[0] for out in outs)
        except BaseException:
            self._release(outs)
            raise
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
        except BaseException:
            self._release(outs)
            raise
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
