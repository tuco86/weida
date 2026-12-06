"""The base of every object that owns one C handle."""

from typing import Callable, Optional

from weida_zmq._errors import ENOTSOCK, check, closed
from weida_zmq._native import ffi
from weida_zmq._wait import Owner, Waiters, held


class Handle(Owner):
    """One C handle (R5): released by the garbage collector or `drop()`, and
    refused with `Closed` once dropped, without calling C. Every C call takes
    it through `held`, so a drop on another thread waits for the calls in
    flight (`_wait.Owner`). `_parent` keeps whatever the handle was made from
    alive."""

    # The handle's readiness descriptor function (R11), for a class that has one.
    _fd_of: Optional[Callable] = None

    def __init__(self, ptr, drop: Callable, parent: object = None) -> None:
        Owner.__init__(self, ffi.gc(ptr, drop), ffi.release)
        self._parent = parent
        self._waiting: Optional[Waiters] = None
        # Why the handle is gone, where it was consumed rather than dropped.
        self._retired: Optional[str] = None

    def _refusal(self) -> BaseException:
        if self._retired is not None:
            return ENOTSOCK(self._retired)
        return closed()

    def fileno(self) -> int:
        """The readiness descriptor (R11)."""
        if self._fd_of is None:
            raise TypeError(f"{type(self).__name__} has no readiness descriptor")
        out = ffi.new("int64_t *")
        check(held(type(self)._fd_of, self, out))
        return out[0]

    def _waiters(self) -> Waiters:
        if self._waiting is None:
            self._waiting = Waiters(self.fileno)
        return self._waiting

    def _consume(self, reason: str):
        """The pointer, for the C call that takes the handle (R6): it is not
        this object's to release any more, and every later use says why."""
        if self._waiting is not None:
            self._waiting.close()
        ptr = self._take_pointer()
        self._retired = reason
        ffi.gc(ptr, None)
        return ptr

    def drop(self) -> None:
        """Releases the handle, with Rust's `Drop` effects (R1): every later
        call raises `Closed` and every wait on it ends with `Closed`. The C
        handle goes now, or once the calls other threads have in flight on it
        return."""
        if self._waiting is not None:
            self._waiting.close()
        self._drop_pointer()

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        self.drop()
