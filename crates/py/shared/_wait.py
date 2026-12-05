"""Waiting on the C ABI from Python: blocking with a timeout, and from an
asyncio loop through the readiness descriptors (docs/c/README.md R4, R11).

An *attempt* is a callable `attempt(timeout_ms) -> int` that calls one C try
or op wait with its out-parameters already bound.

Public beyond `call_sync`, `Waiters` and `call_async`, for a package whose
waits serve something besides one descriptor (a request queue, a take that a
cancel can lose): `WINDOWS` (whether this is Windows), `SLICE_MS` (the longest
an attempt waits there, so Python can run its signal handlers),
`run_signal_handlers()` (runs the pending handlers after an `EINTR`),
`proactor(loop)` (whether the loop cannot watch a descriptor),
`run_in_thread(function)` (awaits a blocking call in a thread of its own) and
`in_thread(loop, attempt)` (the try-handle wait of a Proactor loop). Nothing
in a package hands a blocking call to the loop's default executor.
"""

import asyncio
import collections
import math
import signal
import sys
import threading
import time
from typing import Callable, Deque, Optional, Tuple, TypeVar

from ._errors import AGAIN, INTERRUPTED, check

Attempt = Callable[[int], int]
T = TypeVar("T")

WINDOWS = sys.platform == "win32"
# Windows has no EINTR, so a blocked call never lets Python run its signal
# handlers; there each attempt waits at most this long.
SLICE_MS = 100


def run_signal_handlers() -> None:
    """Runs the Python handlers of the signals pending for this process now,
    when this is the main thread (`PyErr_CheckSignals`, which
    `pthread_sigmask` calls after changing nothing). CPython would run them
    before the next attempt anyway; PyPy does not when another thread was
    the one to notice the signal: it hands the signal to the main thread
    only after a later switch of the GIL, so the next attempt would block
    with a `KeyboardInterrupt` pending, until some other signal arrives."""
    signal.pthread_sigmask(signal.SIG_BLOCK, ())


def call_sync(attempt: Attempt, timeout: Optional[float]) -> int:
    """Runs `attempt` until it succeeds, fails, or `timeout` seconds pass
    (`None` waits forever). An `EINTR` runs the pending signal handlers and
    continues with the time that is left, so Ctrl-C raises
    `KeyboardInterrupt` here and loses nothing."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        if deadline is None:
            ms = -1
        else:
            ms = max(0, math.ceil((deadline - time.monotonic()) * 1000))
        if WINDOWS and (ms < 0 or ms > SLICE_MS):
            ms = SLICE_MS
        rc = attempt(ms)
        if rc == INTERRUPTED:
            run_signal_handlers()
            continue
        if (
            WINDOWS
            and rc == AGAIN
            and (deadline is None or time.monotonic() < deadline)
        ):
            continue
        return check(rc)


class Waiters:
    """The asyncio side of one readiness descriptor: one `add_reader`
    registration and a FIFO of waiting futures, each with its attempt."""

    def __init__(self, fileno: Callable[[], int]) -> None:
        self._fileno = fileno
        self._fd: Optional[int] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._queue: Deque[Tuple[asyncio.Future, Attempt]] = collections.deque()

    def _readable(self) -> None:
        while self._queue:
            future, attempt = self._queue[0]
            if future.done():
                self._queue.popleft()
                continue
            rc = attempt(0)
            if rc == AGAIN:
                # The descriptor stays unreadable until there is news.
                return
            self._queue.popleft()
            try:
                future.set_result(check(rc))
            except BaseException as e:  # noqa: BLE001 - handed to the waiter
                future.set_exception(e)
        self._unregister()

    def _unregister(self) -> None:
        if self._fd is not None and self._loop is not None:
            self._loop.remove_reader(self._fd)
        self._fd = None
        self._loop = None

    def close(self) -> None:
        """Before the handle is dropped: its descriptor goes away with it."""
        self._unregister()
        while self._queue:
            future, _ = self._queue.popleft()
            if not future.done():
                future.cancel()

    async def wait(self, attempt: Attempt) -> int:
        rc = attempt(0)
        if rc != AGAIN:
            return check(rc)
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        self._queue.append((future, attempt))
        if self._fd is None:
            fd = self._fileno()
            loop.add_reader(fd, self._readable)
            self._fd, self._loop = fd, loop
        try:
            return await future
        finally:
            if not future.done() or future.cancelled():
                try:
                    self._queue.remove((future, attempt))
                except ValueError:
                    pass
                if not self._queue:
                    self._unregister()


def proactor(loop: asyncio.AbstractEventLoop) -> bool:
    """Whether `loop` cannot watch a descriptor: `add_reader` raises
    `NotImplementedError` on the Windows Proactor loop."""
    loop_class = getattr(asyncio, "ProactorEventLoop", None)
    return loop_class is not None and isinstance(loop, loop_class)


async def run_in_thread(function: Callable[[], T]) -> T:
    """Awaits `function()` run in a thread of its own, and returns its result
    or raises what it raised. A cancel stops the awaiting only; the thread
    runs on until `function` returns.

    A thread of its own, never the loop's default executor: that has a few
    dozen workers, and every wait parked in it can be waiting for work that
    only another wait of the same process can do (a client's requests for
    the replies of a server in the same process), so a few dozen concurrent
    waits would hold every worker and none would finish. Use this for every
    blocking call a coroutine hands off."""
    loop = asyncio.get_running_loop()
    future: "asyncio.Future[T]" = loop.create_future()

    def deliver(result: Optional[T], failure: Optional[BaseException]) -> None:
        if future.done():
            return
        if failure is None:
            future.set_result(result)  # type: ignore[arg-type]
        else:
            future.set_exception(failure)

    def run() -> None:
        result, failure = None, None
        try:
            result = function()
        except BaseException as raised:  # noqa: BLE001 - handed to the awaiting task
            failure = raised
        try:
            loop.call_soon_threadsafe(deliver, result, failure)
        except RuntimeError:
            pass  # the loop closed: nobody is awaiting

    threading.Thread(target=run, name="weida-wait", daemon=True).start()
    return await future


async def call_async(
    waiters: Waiters, attempt: Attempt, on_cancel: Callable[[], None]
) -> int:
    """Awaits `attempt` through `waiters`. Where the loop cannot watch a
    descriptor (the Windows Proactor loop), an attempt that finishes at once
    is answered on the loop, and one that has to wait runs through
    `run_in_thread`, and a cancellation ends it through `on_cancel`, which
    drops the handle so that thread's wait returns `Closed`."""
    loop = asyncio.get_running_loop()
    if not proactor(loop):
        return await waiters.wait(attempt)
    rc = attempt(0)
    if rc != AGAIN:
        return check(rc)
    try:
        return await run_in_thread(lambda: call_sync(attempt, None))
    except asyncio.CancelledError:
        on_cancel()
        raise


async def in_thread(loop: asyncio.AbstractEventLoop, attempt: Attempt) -> None:
    """The wait of a try handle on a loop that cannot watch a descriptor (the
    Windows Proactor loop): short tries in a thread of its own, which a cancel
    ends within one slice. A cancel waits for the thread to end, not for the
    awaiting future (which a cancel completes at once), so a take that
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
                rc = attempt(SLICE_MS)
                if rc != AGAIN:
                    check(rc)
                    break
        except BaseException as raised:  # noqa: BLE001 - handed to the awaiting task
            failure = raised
        try:
            loop.call_soon_threadsafe(settle, failure)
        except RuntimeError:
            pass  # the loop closed: nobody is awaiting

    threading.Thread(target=run, name="weida-wait", daemon=True).start()
    try:
        await asyncio.shield(ended)
    except asyncio.CancelledError:
        stop.set()
        try:
            await ended
        except Exception:  # noqa: BLE001 - the wait failed as it was cancelled; the cancel wins
            pass
        raise
