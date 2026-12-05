"""The two surfaces: what they share, and what differs because it must."""

import importlib
import inspect

import pytest

import weida_mqtt
from weida_mqtt import sync


def test_no_event_loop_exists_in_this_process():
    """The condition every synchronous test runs under, stated once: a
    surface that secretly needed a loop would fail on its first connect, and
    this is the assertion that says there is none to need."""
    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


def test_sync_is_a_submodule_under_both_spellings():
    assert importlib.import_module("weida_mqtt.sync") is sync
    assert weida_mqtt.sync is sync
    assert sync.__name__ == "weida_mqtt.sync"


def test_the_top_level_classes_are_the_asyncio_surface():
    import weida_mqtt.asyncio as asynchronous

    assert weida_mqtt.Context is asynchronous.Context
    assert weida_mqtt.Client is asynchronous.Client
    assert weida_mqtt.Events is asynchronous.Events


def test_only_the_three_handles_differ():
    assert sync.Context is not weida_mqtt.Context
    assert sync.Client is not weida_mqtt.Client
    assert sync.Deliveries is not weida_mqtt.Events
    # The value classes and the exceptions are the same objects in both: the
    # sync module defines none of its own.
    for name in ("Message", "Subscription", "ConnectOptions", "Session", "Delivery", "Completion", "MqttError"):
        assert not hasattr(sync, name) or getattr(sync, name) is getattr(weida_mqtt, name), name


def test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not():
    for name in ("publish", "subscribe", "unsubscribe", "disconnect", "ping", "reauthenticate"):
        assert inspect.iscoroutinefunction(getattr(weida_mqtt.Client, name)), name
        assert not inspect.iscoroutinefunction(getattr(sync.Client, name)), name
    assert inspect.iscoroutinefunction(weida_mqtt.Context.connect)
    assert inspect.iscoroutinefunction(weida_mqtt.Context.connect_session)
    assert not inspect.iscoroutinefunction(sync.Context.connect)


def test_publish_has_no_timeout_argument_and_the_omission_is_deliberate():
    """A publish abandoned mid-exchange is still session state on both sides,
    so a deadline there would return control while the exchange continued;
    the asyncio surface's cancellation does that and is honest about it, and
    an argument named `timeout` would not be. Asserted, because "there is no
    such argument" is the kind of claim that rots."""
    assert list(inspect.signature(sync.Client.publish).parameters) == ["self", "message"]
    assert "timeout" in inspect.signature(sync.Deliveries.recv).parameters


class TestContext:
    def test_the_ambient_reactor_is_absent(self):
        # `libweida_mqtt` owns its reactor and has no constructor that joins
        # an ambient one, so this raises rather than quietly starting another.
        with pytest.raises(weida_mqtt.Runtime) as failed:
            weida_mqtt.Context.current()
        assert failed.value.cause

    def test_a_context_owns_a_reactor_and_shares_it(self):
        first = weida_mqtt.Context(worker_threads=1)
        second = weida_mqtt.Context.sharing(first)
        assert second._core is first._core
        assert repr(second) == "Context()"
        assert repr(sync.Context.sharing(sync.Context(worker_threads=1))) == "sync.Context()"

    def test_the_worker_threads_are_at_least_one(self):
        with pytest.raises(ValueError):
            weida_mqtt.Context(worker_threads=0)
        with pytest.raises(TypeError):
            weida_mqtt.Context(worker_threads=1.5)

    def test_a_connect_refuses_what_it_cannot_send_before_it_starts(self):
        context = sync.Context(worker_threads=1)
        with pytest.raises(TypeError):
            context.connect("127.0.0.1:1883", options="not options")
        with pytest.raises(TypeError):
            context.connect_session("127.0.0.1:1883", "not a session")
        with pytest.raises(TypeError):
            context.connect("127.0.0.1:1883", authenticator="not callable")
