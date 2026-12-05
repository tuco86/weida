"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the stem its C op functions share
(`weida_nng_<stem>_op_wait`, `_op_fd`, `_op_drop`), its start function and
the C types its wait writes. The eleven socket types share their shapes, so a
spec is made by function for a type (`dial`, `listen`, `send`).
"""

import functools
from typing import Callable, Optional, Tuple

from weida_nng._errors import check
from weida_nng._native import ffi, lib
from weida_nng._wait import Waiters, call_async, call_sync


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, stem: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = f"weida_nng_{stem}_op"
        self.start = getattr(lib, f"weida_nng_{start}")
        self.wait = getattr(lib, f"{self.type}_wait")
        self.fd = getattr(lib, f"{self.type}_fd")
        self.drop = getattr(lib, f"{self.type}_drop")
        self.outs = outs


@functools.lru_cache(maxsize=None)
def dial(socket_type: str, with_options: bool) -> Spec:
    """A dial of the socket type `socket_type` (`"req"`, ...): its wait yields a
    dialler."""
    stem = f"{socket_type}_socket_dial"
    return Spec(stem, stem + ("_with" if with_options else ""), ("weida_nng_dialer **",))


@functools.lru_cache(maxsize=None)
def listen(socket_type: str, with_options: bool) -> Spec:
    """A listen: its wait yields a listener."""
    stem = f"{socket_type}_socket_listen"
    return Spec(stem, stem + ("_with" if with_options else ""), ("weida_nng_listener **",))


@functools.lru_cache(maxsize=None)
def send(socket_type: str) -> Spec:
    """The send of a socket (REQ, REP, PUSH, PAIR, SURVEYOR, RESPONDENT)."""
    stem = f"{socket_type}_socket_send"
    return Spec(stem, stem)


@functools.lru_cache(maxsize=None)
def context_send(context_type: str) -> Spec:
    """The send of a context (`"req"`, `"rep"`, `"surveyor"`, `"respondent"`)."""
    stem = f"{context_type}_ctx_send"
    return Spec(stem, stem)


SHUTDOWN = Spec("context_shutdown", "context_shutdown", ("size_t *",))
DEVICE = Spec("device", "device", ("uint64_t *", "uint64_t *"))
RAW_SEND = Spec("raw_socket_send", "raw_socket_send", ("uint32_t *",))
RAW_SEND_TO = Spec("raw_socket_send_to", "raw_socket_send_to")


class Op:
    """One started op. Its result is taken once, by `result` or
    `result_async`, which drop the op; dropping an op that did not finish
    cancels it, and withdraws a send that is not yet queued."""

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

    def result(self, serving=None) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter. `serving` (a pipe-event queue with a handler)
        answers the questions that come while it waits. Ctrl-C ends the wait."""
        attempt, outs = self._attempt()
        try:
            if serving is None:
                call_sync(attempt, None)
            else:
                serving.call_sync(attempt, self._fd)
            return tuple(out[0] for out in outs)
        finally:
            self._drop()

    async def result_async(self, serving=None) -> tuple:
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


def optional(serving) -> Optional[object]:
    """`serving` for an op, or `None` when it has no handler to run."""
    return serving if serving is not None and serving.serves else None
