"""The base of every object that owns one C handle."""

from typing import Callable, Optional

from weida_nng._errors import Closed, check
from weida_nng._native import ffi
from weida_nng._wait import Waiters


class Handle:
    """One C handle (R5): released by the garbage collector or `drop()`, and
    refused with `Closed` once dropped, without calling C. `_parent` keeps
    whatever the handle was made from alive."""

    # The handle's readiness descriptor function (R11), for a class that has one.
    _fd_of: Optional[Callable] = None

    def __init__(self, ptr, drop: Callable, parent: object = None) -> None:
        self._ptr = ffi.gc(ptr, drop)
        self._parent = parent
        self._waiting: Optional[Waiters] = None

    def _p(self):
        if self._ptr is None:
            raise Closed("the object was dropped")
        return self._ptr

    def fileno(self) -> int:
        """The readiness descriptor (R11)."""
        if self._fd_of is None:
            raise TypeError(f"{type(self).__name__} has no readiness descriptor")
        out = ffi.new("int64_t *")
        check(type(self)._fd_of(self._p(), out))
        return out[0]

    def _waiters(self) -> Waiters:
        if self._waiting is None:
            self._waiting = Waiters(self.fileno)
        return self._waiting

    def _spent(self) -> None:
        """Forgets the C handle without dropping it: a call that consumed it
        (R6) left nothing for the finalizer to release."""
        if self._ptr is None:
            return
        if self._waiting is not None:
            self._waiting.close()
        ptr, self._ptr = self._ptr, None
        ffi.gc(ptr, None)

    def drop(self) -> None:
        """Releases the handle now, with Rust's `Drop` effects (R1): every
        wait on it ends with `Closed`."""
        if self._ptr is None:
            return
        if self._waiting is not None:
            self._waiting.close()
        ptr, self._ptr = self._ptr, None
        ffi.release(ptr)

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        self.drop()
