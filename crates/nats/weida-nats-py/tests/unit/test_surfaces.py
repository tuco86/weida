"""The two surfaces: what they share, and what differs because it must."""

import importlib
import inspect

import pytest

import weida_nats
from weida_nats import sync


def test_no_event_loop_exists_in_this_process():
    """The condition every synchronous test runs under, stated once: a
    surface that secretly needed a loop would fail on its first connect, and
    this is the assertion that says there is none to need."""
    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


def test_sync_is_a_submodule_under_both_spellings():
    assert importlib.import_module("weida_nats.sync") is sync
    assert weida_nats.sync is sync
    assert sync.__name__ == "weida_nats.sync"


def test_the_top_level_classes_are_the_asyncio_surface():
    import weida_nats.asyncio as asynchronous

    assert weida_nats.Connection is asynchronous.Connection
    assert weida_nats.Subscription is asynchronous.Subscription
    assert weida_nats.Refusals is asynchronous.Refusals
    assert weida_nats.connect is asynchronous.connect


def test_only_the_handles_differ():
    assert sync.Connection is not weida_nats.Connection
    assert sync.Subscription is not weida_nats.Subscription
    assert sync.Refusals is not weida_nats.Refusals
    # The value classes and the exceptions are the same objects in both: the
    # sync module defines none of its own.
    for name in ("Message", "RemoteInfo", "State", "Refusal", "TlsConfig", "NatsError", "NoResponders"):
        assert not hasattr(sync, name) or getattr(sync, name) is getattr(weida_nats, name), name


def test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not():
    for name in (
        "publish",
        "publish_with",
        "subscribe",
        "subscribe_with_queue_group",
        "request",
        "request_many",
        "flush",
        "close",
        "closed",
        "lame_duck_notice",
    ):
        assert inspect.iscoroutinefunction(getattr(weida_nats.Connection, name)), name
        assert not inspect.iscoroutinefunction(getattr(sync.Connection, name)), name
    for name in ("next", "unsubscribe", "unsubscribe_after"):
        assert inspect.iscoroutinefunction(getattr(weida_nats.Subscription, name)), name
    assert inspect.iscoroutinefunction(weida_nats.connect)
    assert not inspect.iscoroutinefunction(sync.connect)
    assert inspect.iscoroutinefunction(weida_nats.Connection.connect_sharing)
    assert not hasattr(sync.Connection, "connect_sharing")
    assert callable(sync.connect_sharing)


def test_the_asyncio_subscription_is_an_async_iterator_and_the_sync_one_has_a_deadline():
    assert hasattr(weida_nats.Subscription, "__aiter__") and hasattr(weida_nats.Subscription, "__anext__")
    assert not hasattr(sync.Subscription, "__aiter__")
    assert not hasattr(weida_nats.Subscription, "next_msg")
    assert list(inspect.signature(sync.Subscription.next_msg).parameters) == ["self", "timeout"]


def test_a_request_has_a_window_and_no_default_for_it():
    """A request API that can hang is a bug, so the window is a required
    argument on both surfaces, and so is a blocking receive's."""
    for method in (weida_nats.Connection.request, sync.Connection.request):
        assert inspect.signature(method).parameters["timeout"].default is inspect.Parameter.empty
    for method in (weida_nats.Connection.request_many, sync.Connection.request_many):
        assert inspect.signature(method).parameters["timeout"].default is inspect.Parameter.empty
        assert inspect.signature(method).parameters["max_replies"].default is inspect.Parameter.empty
    assert inspect.signature(sync.Subscription.next_msg).parameters["timeout"].default is inspect.Parameter.empty
    assert inspect.signature(sync.Refusals.next).parameters["timeout"].default is inspect.Parameter.empty


def test_the_module_constants_are_the_librarys():
    assert weida_nats.NO_RESPONDERS == 503
    assert weida_nats.DEFAULT_PORT == 4222
    assert weida_nats.INBOX_PREFIX == "_INBOX."


class TestTheReactor:
    def test_the_ambient_reactor_is_absent(self):
        # `libweida_nats` owns its reactor and has no constructor that joins
        # an ambient one, so this raises rather than quietly starting another.
        coroutine = weida_nats.Connection.connect_current("127.0.0.1", 4222)
        with pytest.raises(weida_nats.Runtime) as failed:
            coroutine.send(None)
        assert "ambient" in failed.value.cause

    def test_a_context_needs_a_worker_thread(self):
        from weida_nats._connection import new_core

        with pytest.raises(weida_nats.Runtime):
            new_core(0)
        with pytest.raises(TypeError):
            new_core(1.5)

    def test_a_connect_refuses_what_it_cannot_send_before_it_starts(self):
        with pytest.raises(TypeError):
            sync.connect("127.0.0.1", 4222, tls="not terms")
        with pytest.raises(weida_nats.Configuration):
            sync.connect("127.0.0.1", 70000)
        with pytest.raises(TypeError):
            sync.connect("127.0.0.1", 4222, nkey_signer="not callable")
