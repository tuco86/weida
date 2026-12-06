"""Waiting on the C ABI from Python: blocking with a timeout, and from an
asyncio loop through the readiness descriptors (docs/c/README.md R4, R11),
and holding a C pointer for each call that uses it (R5).

An *attempt* is a callable `attempt(timeout_ms) -> int` that calls one C try
or op wait with its out-parameters already bound.

Every object that owns a C pointer is an `Owner`, and every C call that takes
one goes through `held(fn, *args)`, which passes each `Owner` among `args` as
its pointer and holds it until `fn` returns. A drop on another thread then
refuses every later call at once and calls the C `_drop` when the last call
in flight returns, never while a call may still be on its way into C (R5:
"Using a pointer after its `_drop` returned is undefined"). A blocking wait
therefore waits in C for at most `SLICE_MS` per try, on every platform: only
the C `_drop` wakes a wait inside C, and the drop waits for that try.

Public beyond `Owner`, `held`, `call_sync`, `Waiters` and `call_async`, for a
package whose waits serve something besides one descriptor (a request queue,
a take that a cancel can lose): `WINDOWS` (whether this is Windows),
`SLICE_MS` (the longest an attempt waits in C), `run_signal_handlers()` (runs
the pending handlers after an `EINTR`), `proactor(loop)` (whether the loop
cannot watch a descriptor), `run_in_thread(function)` (awaits a blocking call
in a thread of its own) and `in_thread(loop, attempt)` (the try-handle wait of
a Proactor loop). Nothing in a package hands a blocking call to the loop's
default executor.
"""

import asyncio
import collections
import math
import signal
import sys
import threading
import time
from typing import Any, Callable, Deque, Optional, Tuple, TypeVar

from ._errors import AGAIN, INTERRUPTED, check, closed

Attempt = Callable[[int], int]
T = TypeVar("T")

WINDOWS = sys.platform == "win32"
# The longest one attempt waits in C. A drop on another thread waits for the
# attempt in flight (`Owner`), and Windows has no EINTR, so a blocked call
# would never let Python run its signal handlers there.
SLICE_MS = 100

# The states of an `Owner`'s pointer.
_OPEN, _DROPPED, _TAKEN = 0, 1, 2


class Owner:
    """The owner of one C pointer (R5) and of the calls that hold it.

    `ptr` is the pointer and `drop(ptr)` ends it. Each call holds the pointer
    from before it reads it until it returns (`held`), counted under the
    owner's lock. `_drop_pointer` refuses every later call and calls `drop`
    now when no call holds the pointer, else when the last one returns: a
    call on another thread that has read the pointer and not yet taken its
    own reference inside C never meets a freed object. `_take_pointer` hands
    the pointer to a C function that consumes it (R6) once no call holds it.
    A refused call raises `_refusal()`, the package's `closed()` unless a
    subclass says otherwise."""

    def __init__(self, ptr, drop: Callable[[Any], Any]) -> None:
        self.__lock = threading.Lock()
        self.__ptr = ptr
        self.__drop = drop
        self.__calls = 0
        self.__state = _OPEN
        # Set when the last call returns while a take waits for it.
        self.__idle: Optional[threading.Event] = None

    def _refusal(self) -> BaseException:
        """What a call made after the drop or the take raises."""
        return closed()

    @property
    def _pointer_closed(self) -> bool:
        """Whether the pointer was dropped or taken: every call is refused."""
        return self.__state != _OPEN

    def _enter_call(self):
        """The pointer, held by one more call until `_leave_call`; the
        refusal once it was dropped or taken."""
        with self.__lock:
            if self.__state != _OPEN:
                raise self._refusal()
            self.__calls += 1
            return self.__ptr

    def _leave_call(self) -> None:
        """A call that held the pointer returned. The last one after a drop
        drops it; the last one before a take lets the take go on."""
        with self.__lock:
            self.__calls -= 1
            if self.__calls or self.__state == _OPEN:
                return
            if self.__state == _TAKEN:
                idle = self.__idle
                if idle is not None:
                    idle.set()
                return
            ptr, self.__ptr = self.__ptr, None
        if ptr is not None:
            self.__drop(ptr)

    def _drop_pointer(self) -> None:
        """Refuses every later call and drops the pointer once no call holds
        it: now, or when the last call in flight returns. Idempotent, and
        nothing after a take."""
        with self.__lock:
            if self.__state != _OPEN:
                return
            self.__state = _DROPPED
            if self.__calls:
                return
            ptr, self.__ptr = self.__ptr, None
        self.__drop(ptr)

    def _take_pointer(self):
        """The pointer, for a C function that consumes it (R6): every later
        call is refused, and this returns once no call holds it any more (a
        blocking wait returns within `SLICE_MS`). The owner forgets it; the
        caller hands it to C. Never called while this thread holds it."""
        with self.__lock:
            if self.__state != _OPEN:
                raise self._refusal()
            self.__state = _TAKEN
            idle = None
            if self.__calls:
                idle = self.__idle = threading.Event()
        if idle is not None:
            idle.wait()
        with self.__lock:
            ptr, self.__ptr = self.__ptr, None
        return ptr


def held(fn: Callable[..., T], *args) -> T:
    """`fn(*args)`, each `Owner` among `args` passed as its pointer and held
    until `fn` returns: the way every C call takes a pointer an `Owner` owns.
    Raises the owner's refusal, without calling `fn`, once it was dropped or
    taken."""
    return _held(fn, args, 0)


def _held(fn: Callable[..., T], args: tuple, start: int) -> T:
    for index in range(start, len(args)):
        owner = args[index]
        if isinstance(owner, Owner):
            ptr = owner._enter_call()
            try:
                return _held(fn, args[:index] + (ptr,) + args[index + 1 :], index + 1)
            finally:
                owner._leave_call()
    return fn(*args)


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
    (`None` waits forever), each attempt waiting at most `SLICE_MS`. An
    `EINTR` runs the pending signal handlers and continues with the time
    that is left, so Ctrl-C raises `KeyboardInterrupt` here and loses
    nothing."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        if deadline is None:
            ms = SLICE_MS
        else:
            ms = min(SLICE_MS, max(0, math.ceil((deadline - time.monotonic()) * 1000)))
        rc = attempt(ms)
        if rc == INTERRUPTED:
            run_signal_handlers()
            continue
        if rc == AGAIN and (deadline is None or time.monotonic() < deadline):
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
            try:
                rc = attempt(0)
                if rc == AGAIN:
                    # The descriptor stays unreadable until there is news.
                    return
                result = check(rc)
            except BaseException as e:  # noqa: BLE001 - handed to the waiter
                self._queue.popleft()
                future.set_exception(e)
                continue
            self._queue.popleft()
            future.set_result(result)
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
    drops the handle so that thread's wait ends with `Closed`. The cancel
    waits for that thread (one `SLICE_MS` try at most): its try in flight
    holds the handle, so only once it returned is the drop done (an op
    aborted) when the cancel is."""
    loop = asyncio.get_running_loop()
    if not proactor(loop):
        return await waiters.wait(attempt)
    rc = attempt(0)
    if rc != AGAIN:
        return check(rc)
    waiting = asyncio.ensure_future(run_in_thread(lambda: call_sync(attempt, None)))
    try:
        return await asyncio.shield(waiting)
    except asyncio.CancelledError:
        on_cancel()
        try:
            await waiting
        except Exception:  # noqa: BLE001 - the wait failed as it was cancelled; the cancel wins
            pass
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
