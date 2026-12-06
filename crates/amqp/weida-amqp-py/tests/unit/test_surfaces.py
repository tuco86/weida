"""The two surfaces: what they share, and what differs because it must."""

import importlib
import inspect

import pytest

import weida_amqp
from weida_amqp import sync


def test_no_event_loop_exists_in_this_process():
    """The condition every synchronous test runs under, stated once: a
    surface that secretly needed a loop would fail on its first connect, and
    this is the assertion that says there is none to need."""
    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


def test_sync_is_a_submodule_under_both_spellings():
    assert importlib.import_module("weida_amqp.sync") is sync
    assert weida_amqp.sync is sync
    assert sync.__name__ == "weida_amqp.sync"


def test_the_top_level_classes_are_the_asyncio_surface():
    import weida_amqp.asyncio as asynchronous

    assert weida_amqp.connect is asynchronous.connect
    assert weida_amqp.Connection is asynchronous.Connection
    assert weida_amqp.Session is asynchronous.Session
    assert weida_amqp.Link is asynchronous.Link


def test_only_the_three_handles_differ():
    assert sync.Connection is not weida_amqp.Connection
    assert sync.Session is not weida_amqp.Session
    assert sync.Link is not weida_amqp.Link
    assert sync.connect is not weida_amqp.connect
    # The value classes and the exceptions are the same objects in both: the
    # sync module defines none of its own.
    for name in ("Message", "Source", "Target", "TlsClient", "Delivery", "Outcome", "Credit", "AmqpError"):
        assert not hasattr(sync, name) or getattr(sync, name) is getattr(weida_amqp, name), name


@pytest.mark.parametrize(
    "cls, names",
    [
        ("Connection", ("begin", "close", "closed")),
        (
            "Session",
            ("attach", "flow", "end", "windows", "state", "may_send", "outgoing_channel", "incoming_channel"),
        ),
        (
            "Link",
            (
                "send", "send_nowait", "settled", "next_delivery", "grant_credit", "drain", "stop",
                "replenish_session_window", "accept", "reject", "release", "modify", "settle_range", "detach",
                "credit", "negotiated", "state", "may_send", "unsettled", "name", "role", "output_handle",
                "input_handle",
            ),
        ),
    ],
)  # fmt: skip
def test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not(cls, names):
    for name in names:
        assert inspect.iscoroutinefunction(getattr(getattr(weida_amqp, cls), name)), name
        assert not inspect.iscoroutinefunction(getattr(getattr(sync, cls), name)), name
    assert inspect.iscoroutinefunction(weida_amqp.connect)
    assert not inspect.iscoroutinefunction(sync.connect)


def _parameters(function):
    """What a function takes, not what it returns: the two surfaces return
    their own classes."""
    return [(p.name, p.kind, p.default, p.annotation) for p in inspect.signature(function).parameters.values()]


def test_the_two_surfaces_take_the_same_arguments():
    assert _parameters(weida_amqp.connect) == _parameters(sync.connect)
    for cls in ("Connection", "Session", "Link"):
        for name, member in inspect.getmembers(getattr(sync, cls), inspect.isfunction):
            if name.startswith("_") or name in ("next_delivery",):
                continue
            twin = getattr(getattr(weida_amqp, cls), name, None)
            assert twin is not None, f"{cls}.{name} has no asyncio twin"
            assert _parameters(member) == _parameters(twin), f"{cls}.{name}"


def test_next_delivery_takes_a_timeout_only_on_the_synchronous_surface():
    """Cancellation is the asyncio answer to a receive that has waited long
    enough, and a blocking call has no task to cancel."""
    assert list(inspect.signature(sync.Link.next_delivery).parameters) == ["self", "timeout"]
    assert list(inspect.signature(weida_amqp.Link.next_delivery).parameters) == ["self"]


def test_the_default_container_id_is_this_package_s():
    assert inspect.signature(sync.connect).parameters["container_id"].default == "weida-amqp-py"
    assert inspect.signature(sync.connect).parameters["worker_threads"].default == 1


def test_a_dropped_handle_refuses_what_is_asked_of_it():
    handle = weida_amqp._handle.Handle(weida_amqp._native.ffi.new("int *"), lambda ptr: None)
    handle.drop()
    with pytest.raises(weida_amqp.HandleClosed):
        weida_amqp._wait.held(lambda ptr: None, handle)
    handle.drop()  # twice is not an error
