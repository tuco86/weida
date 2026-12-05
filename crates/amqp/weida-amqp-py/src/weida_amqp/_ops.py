"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the stem its C op functions share
(`weida_amqp_<stem>_op_wait`, `_op_fd`, `_op_drop`), its start function and
the C types its wait writes.
"""

from typing import Callable, Optional, Tuple

from weida_amqp._errors import check
from weida_amqp._native import ffi, lib
from weida_amqp._wait import Waiters, call_async, call_sync


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, stem: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = f"weida_amqp_{stem}_op"
        self.start = getattr(lib, f"weida_amqp_{start}")
        self.wait = getattr(lib, f"{self.type}_wait")
        self.fd = getattr(lib, f"{self.type}_fd")
        self.drop = getattr(lib, f"{self.type}_drop")
        self.outs = outs
        # What releases each handle the wait writes, for one nobody took.
        self.drops = tuple(getattr(lib, ctype.replace(" **", "") + "_drop") for ctype in outs)


CONNECT = Spec("connection_connect", "connection_connect", ("weida_amqp_connection **",))
BEGIN = Spec("connection_begin", "connection_begin", ("weida_amqp_session **",))
CLOSE = Spec("connection_close", "connection_close")
CLOSED = Spec("connection_closed", "connection_closed", ("weida_amqp_state **",))
ATTACH = Spec("session_attach", "session_attach", ("weida_amqp_link **",))
FLOW = Spec("session_flow", "session_flow")
END = Spec("session_end", "session_end")
GRANT_CREDIT = Spec("link_grant_credit", "link_grant_credit")
DRAIN = Spec("link_drain", "link_drain")
STOP = Spec("link_stop", "link_stop")
REPLENISH = Spec("link_replenish_session_window", "link_replenish_session_window")
ACCEPT = Spec("link_accept", "link_accept")
REJECT = Spec("link_reject", "link_reject")
RELEASE = Spec("link_release", "link_release")
MODIFY = Spec("link_modify", "link_modify")
SETTLE = Spec("link_settle", "link_settle")
SETTLED = Spec("link_settled", "link_settled", ("weida_amqp_outcome **",))
SEND = Spec("link_send", "link_send", ("weida_amqp_sent **",))
DETACH = Spec("link_detach", "link_detach")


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

    def result(self) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter. Ctrl-C ends the wait."""
        attempt, outs = self._attempt()
        try:
            call_sync(attempt, None)
            return tuple(out[0] for out in outs)
        finally:
            self._drop()

    async def result_async(self, salvage: Optional[Callable[[tuple], None]] = None) -> tuple:
        """`result` on the running loop, through the op's descriptor.
        Cancelling it drops the op.

        A wait that finished in the instant its task was cancelled wrote a
        handle nobody will take: it is handed to `salvage` where there is one,
        else released."""
        attempt, outs = self._attempt()
        waiters = Waiters(self._fd)
        try:
            await call_async(waiters, attempt, self._drop)
            return tuple(out[0] for out in outs)
        except BaseException:
            written = tuple(out[0] for out in outs)
            if salvage is not None and any(ptr != ffi.NULL for ptr in written):
                salvage(written)
            else:
                for ptr, drop in zip(written, self._spec.drops):
                    if ptr != ffi.NULL:
                        drop(ptr)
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
