"""The two surfaces: what they share, and what differs because it must."""

import importlib
import inspect

import pytest

import weida_nng
from weida_nng import sync

SOCKETS = [
    "ReqSocket",
    "RepSocket",
    "PushSocket",
    "PullSocket",
    "PubSocket",
    "SubSocket",
    "Pair0Socket",
    "Pair1Socket",
    "SurveyorSocket",
    "RespondentSocket",
    "BusSocket",
]
CONTEXTS = ["ReqContext", "ReplyContext", "SurveyContext"]


def test_no_event_loop_exists_in_this_process():
    """The condition every synchronous test runs under, stated once: a
    surface that secretly needed a loop would fail on its first call, and this
    is the assertion that says there is none to need."""
    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


def test_sync_is_a_submodule_under_both_spellings():
    assert importlib.import_module("weida_nng.sync") is sync
    assert weida_nng.sync is sync
    assert sync.__name__ == "weida_nng.sync"


def test_the_top_level_classes_are_the_asyncio_surface():
    import weida_nng.asyncio as asynchronous

    for name in ["Context", "PipeEvents", "RawSocket", *SOCKETS, *CONTEXTS]:
        assert getattr(weida_nng, name) is getattr(asynchronous, name), name
    assert weida_nng.device is asynchronous.device


def test_the_context_the_sockets_and_the_pipe_stream_differ_and_nothing_else():
    for name in ["Context", "PipeEvents", "RawSocket", *SOCKETS, *CONTEXTS]:
        assert getattr(sync, name) is not getattr(weida_nng, name), name
    assert sync.device is not weida_nng.device
    # The value classes and the exceptions are the same objects in both: the
    # sync module defines none of its own.
    for name in ("SocketOptions", "EndpointOptions", "Tls", "Message", "Broadcast", "NngError", "ETIMEDOUT", "PipeEvent"):
        assert not hasattr(sync, name) or getattr(sync, name) is getattr(weida_nng, name), name


def test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not():
    waiting = {
        "ReqSocket": ("dial", "listen", "send", "recv"),
        "RepSocket": ("dial", "listen", "send", "recv"),
        "PushSocket": ("dial", "listen", "send"),
        "PullSocket": ("dial", "listen", "recv"),
        "PubSocket": ("dial", "listen", "send"),
        "RawSocket": ("dial", "listen", "send", "send_to", "recv"),
    }
    for name, methods in waiting.items():
        for method in methods:
            assert inspect.iscoroutinefunction(getattr(getattr(weida_nng, name), method)), (name, method)
            assert not inspect.iscoroutinefunction(getattr(getattr(sync, name), method)), (name, method)
    assert inspect.iscoroutinefunction(weida_nng.Context.shutdown)
    assert not inspect.iscoroutinefunction(sync.Context.shutdown)
    assert inspect.iscoroutinefunction(weida_nng.device)
    assert not inspect.iscoroutinefunction(sync.device)
    assert inspect.iscoroutinefunction(weida_nng.ReqContext.send)
    assert not inspect.iscoroutinefunction(sync.ReqContext.send)


def test_what_never_waits_is_the_same_plain_method_on_both():
    for name in ("PushSocket", "PullSocket", "PubSocket", "SubSocket", "BusSocket", "Pair0Socket"):
        for method in ("dial_nowait", "close", "pipes", "pipe_events"):
            assert not inspect.iscoroutinefunction(getattr(getattr(weida_nng, name), method)), (name, method)
    assert not inspect.iscoroutinefunction(weida_nng.PubSocket.send_nowait)
    assert not inspect.iscoroutinefunction(weida_nng.PullSocket.recv_nowait)


def test_a_pub_has_no_recv_and_a_pull_has_no_send():
    """NNG's own direction table is an `AttributeError` at the call, not
    `NNG_ENOTSUP` on the wire."""
    for surface in (weida_nng, sync):
        assert not hasattr(surface.PubSocket, "recv")
        assert not hasattr(surface.PushSocket, "recv")
        assert not hasattr(surface.PullSocket, "send")
        assert not hasattr(surface.SubSocket, "send")


def test_only_the_four_protocols_that_have_them_open_contexts():
    for surface in (weida_nng, sync):
        for name in ("ReqSocket", "RepSocket", "SurveyorSocket", "RespondentSocket"):
            assert hasattr(getattr(surface, name), "context"), name
        for name in ("PushSocket", "PullSocket", "PubSocket", "SubSocket", "Pair0Socket", "Pair1Socket", "BusSocket"):
            assert not hasattr(getattr(surface, name), "context"), name


def test_only_sub_subscribes():
    for surface in (weida_nng, sync):
        assert hasattr(surface.SubSocket, "subscribe")
        assert not hasattr(surface.PullSocket, "subscribe")


class TestContext:
    def test_the_ambient_reactor_is_absent(self):
        # `libweida_nng` owns its reactor and has no constructor that joins
        # an ambient one, so this raises rather than quietly starting another.
        with pytest.raises(weida_nng.ESTATE) as failed:
            weida_nng.Context.current()
        assert failed.value.cause

    def test_sharing_a_reactor_is_refused_with_a_reason(self):
        context = weida_nng.Context(worker_threads=1)
        with pytest.raises(weida_nng.ENOTSUP) as failed:
            weida_nng.Context.sharing(context)
        assert "reactor" in failed.value.cause

    def test_a_context_reads_its_configuration_back(self):
        context = weida_nng.Context(max_sockets=7, worker_threads=2, close_budget=0.25)
        assert (context.max_sockets, context.worker_threads, context.close_budget) == (7, 2, 0.25)
        assert context.socket_count == 0 and context.closed is False
        assert repr(context) == "<weida_nng.Context sockets=0 max_sockets=7>"
        assert repr(sync.Context(worker_threads=1)).startswith("<weida_nng.sync.Context sockets=0")

    def test_the_defaults_are_the_librarys(self):
        context = weida_nng.Context(worker_threads=1)
        assert context.max_sockets == weida_nng.DEFAULT_MAX_SOCKETS
        assert context.close_budget == weida_nng.DEFAULT_CLOSE_BUDGET

    def test_owned_is_the_constructor_by_name(self):
        assert isinstance(weida_nng.Context.owned(worker_threads=1), weida_nng.Context)
        assert isinstance(sync.Context.owned(worker_threads=1), sync.Context)

    def test_the_worker_threads_are_an_int(self):
        with pytest.raises(TypeError):
            weida_nng.Context(worker_threads=1.5)
        with pytest.raises(ValueError):
            weida_nng.Context(max_sockets=-1)

    def test_a_socket_needs_a_context_and_its_options_need_to_be_options(self):
        context = sync.Context(worker_threads=1)
        with pytest.raises(TypeError):
            sync.PullSocket("not a context")
        with pytest.raises(TypeError):
            sync.PullSocket(context, options={"recv_timeout": 1.0})
