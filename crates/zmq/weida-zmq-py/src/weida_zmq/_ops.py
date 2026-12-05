"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the C type of its op (`weida_zmq_<...>_op`),
its start function and the C types its wait writes.

Dropping an op that did not finish cancels it: a send that had not left is
not sent, a device ends and gives its sockets back.
"""

import asyncio
from typing import Callable, Optional, Tuple

from weida_zmq._errors import ZmqError, build, check, telling_the_library_apart
from weida_zmq._native import ffi, lib
from weida_zmq._wait import Waiters, call_async, call_sync


def expired(what: str = "the call's timeout ran out") -> ZmqError:
    """The `EAGAIN` of a caller's own wait giving up (R4), as opposed to the
    library's, which `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` raise."""
    return build(lib.WEIDA_ZMQ_EAGAIN, what, expired=True)


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, type_name: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = type_name
        self.start = getattr(lib, start)
        self.wait = getattr(lib, f"{type_name}_wait")
        self.fd = getattr(lib, f"{type_name}_fd")
        self.drop = getattr(lib, f"{type_name}_drop")
        self.outs = outs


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
        return telling_the_library_apart(lambda ms: wait(ptr, ms, *outs)), outs

    def result(self, timeout: Optional[float] = None) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter, or fails with `EAGAIN` after `timeout`
        seconds (the op is then dropped, which cancels it). Ctrl-C ends the
        wait."""
        attempt, outs = self._attempt()
        try:
            call_sync(attempt, timeout)
            return tuple(out[0] for out in outs)
        finally:
            self._drop()

    async def result_async(self, timeout: Optional[float] = None) -> tuple:
        """`result` on the running loop, through the op's descriptor.
        Cancelling it drops the op."""
        attempt, outs = self._attempt()
        waiters = Waiters(self._fd)
        try:
            waiting = call_async(waiters, attempt, self._drop)
            if timeout is None:
                await waiting
            else:
                try:
                    await asyncio.wait_for(waiting, timeout)
                except asyncio.TimeoutError:
                    raise expired() from None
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
