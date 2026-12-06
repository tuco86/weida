"""The calls that hold a C pointer and the drop that ends it
(`crates/py/shared/_wait.py`, `Owner` and `held`, copied into every package by
the build hook), over stand-in C functions that block until the test lets them
return: a drop on another thread never frees a pointer under a call in flight
(docs/c/README.md R5, B-404)."""

import threading

import pytest

from weida import Closed
from weida._errors import AGAIN
from weida._wait import SLICE_MS, Owner, call_sync, held

POINTER = "the C pointer"


class Dropped:
    """A stand-in `_drop` that records what it was given."""

    def __init__(self) -> None:
        self.pointers = []

    def __call__(self, ptr) -> None:
        self.pointers.append(ptr)


class Blocking:
    """A stand-in C function that signals it was entered and returns once the
    test releases it, recording the pointer and what was dropped meanwhile."""

    def __init__(self, dropped: Dropped) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.dropped = dropped
        self.seen = []

    def __call__(self, ptr) -> int:
        self.entered.set()
        self.release.wait()
        self.seen.append((ptr, list(self.dropped.pointers)))
        return 0


def in_thread(function):
    """Runs `function` on a thread; the result holds what it returned or
    raised."""
    result = {}

    def run():
        try:
            result["value"] = function()
        except BaseException as raised:  # noqa: BLE001 - asserted by the test
            result["raised"] = raised

    thread = threading.Thread(target=run)
    thread.start()
    return thread, result


def test_a_call_gets_the_pointer_and_a_drop_with_no_call_in_flight_drops_at_once():
    dropped = Dropped()
    owner = Owner(POINTER, dropped)
    assert held(lambda ptr, n: (ptr, n), owner, 7) == (POINTER, 7)
    owner._drop_pointer()
    assert dropped.pointers == [POINTER]
    owner._drop_pointer()
    assert dropped.pointers == [POINTER]


def test_a_drop_during_a_call_in_flight_drops_once_the_call_returned():
    dropped = Dropped()
    owner = Owner(POINTER, dropped)
    c_function = Blocking(dropped)
    thread, result = in_thread(lambda: held(c_function, owner))
    c_function.entered.wait()

    owner._drop_pointer()
    assert dropped.pointers == []
    c_function.release.set()
    thread.join()

    assert result == {"value": 0}
    assert c_function.seen == [(POINTER, [])]
    assert dropped.pointers == [POINTER]


def test_a_call_after_the_drop_is_refused_without_reaching_c():
    dropped = Dropped()
    owner = Owner(POINTER, dropped)
    c_function = Blocking(dropped)
    thread, _ = in_thread(lambda: held(c_function, owner))
    c_function.entered.wait()
    owner._drop_pointer()

    called = []
    with pytest.raises(Closed):
        held(called.append, owner)
    assert called == []
    c_function.release.set()
    thread.join()


def test_a_wait_parked_in_c_ends_with_closed_once_the_handle_is_dropped():
    dropped = Dropped()
    owner = Owner(POINTER, dropped)
    waits = []
    first = Blocking(dropped)

    def try_take(ptr, timeout_ms):
        waits.append(timeout_ms)
        if len(waits) == 1:
            first(ptr)
        return AGAIN

    thread, result = in_thread(lambda: call_sync(lambda ms: held(try_take, owner, ms), None))
    first.entered.wait()

    owner._drop_pointer()
    assert dropped.pointers == []
    first.release.set()
    thread.join()

    assert isinstance(result["raised"], Closed)
    assert first.seen == [(POINTER, [])]
    assert dropped.pointers == [POINTER]
    assert waits == [SLICE_MS]


def test_a_take_waits_for_the_calls_in_flight_and_drops_nothing():
    dropped = Dropped()
    owner = Owner(POINTER, dropped)
    taken = threading.Event()
    blocking = Blocking(dropped)

    def c_function(ptr):
        blocking(ptr)
        return taken.is_set()

    caller, called = in_thread(lambda: held(c_function, owner))
    blocking.entered.wait()

    def take():
        ptr = owner._take_pointer()
        taken.set()
        return ptr

    taker, took = in_thread(take)
    while not owner._pointer_closed:
        pass
    with pytest.raises(Closed):
        held(lambda ptr: ptr, owner)
    blocking.release.set()
    caller.join()
    taker.join()

    assert called == {"value": False}
    assert took == {"value": POINTER}
    owner._drop_pointer()
    assert dropped.pointers == []


def test_every_owner_among_the_arguments_is_held_for_the_call():
    first_dropped, second_dropped = Dropped(), Dropped()
    first, second = Owner("first", first_dropped), Owner("second", second_dropped)
    blocking = Blocking(second_dropped)

    def c_function(a, n, b):
        blocking(a)
        return a, n, b

    thread, result = in_thread(lambda: held(c_function, first, 1, second))
    blocking.entered.wait()

    first._drop_pointer()
    second._drop_pointer()
    assert first_dropped.pointers == [] and second_dropped.pointers == []
    blocking.release.set()
    thread.join()

    assert result == {"value": ("first", 1, "second")}
    assert blocking.seen == [("first", [])]
    assert first_dropped.pointers == ["first"] and second_dropped.pointers == ["second"]
