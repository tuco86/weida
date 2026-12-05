"""The two surfaces: what they share, and what differs because it must."""

import importlib
import inspect

import pytest

import weida_http
from weida_http import sync


def test_no_event_loop_exists_in_this_process():
    """The condition every synchronous test runs under, stated once: a
    surface that secretly needed a loop would fail on its first request, and
    this is the assertion that says there is none to need."""
    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


def test_sync_is_a_submodule_under_both_spellings():
    assert importlib.import_module("weida_http.sync") is sync
    assert weida_http.sync is sync
    assert sync.__name__ == "weida_http.sync"


def test_the_top_level_classes_are_the_asyncio_surface():
    import weida_http.asyncio as asynchronous

    for name in ("Client", "Server", "Response", "Exchange", "Body", "OpenRequest", "BodyWriter"):
        assert getattr(weida_http, name) is getattr(asynchronous, name), name


def test_only_the_handles_differ():
    for name in ("Client", "Server", "Response", "Exchange", "Body", "OpenRequest", "BodyWriter"):
        assert getattr(sync, name) is not getattr(weida_http, name), name
    # The value classes, the options, the context and the exceptions are the
    # same objects in both: the sync module defines none of its own.
    for name in ("Context", "Fields", "ClientOptions", "ServerOptions", "ClientTls", "ServerTls", "Limits", "Url", "Status", "Method", "Version", "Address", "HttpError", "Timeout"):
        assert not hasattr(sync, name) or getattr(sync, name) is getattr(weida_http, name), name


def test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not():
    waiting = {
        "Client": ("request", "open"),
        "OpenRequest": ("write", "finish"),
        "BodyWriter": ("write", "finish"),
        "Exchange": ("respond", "respond_stream", "read"),
        "Response": ("read",),
        "Body": ("read",),
        "Server": ("bind_tcp", "bind_tls", "bind_quic", "accept", "close"),
    }
    for cls, names in waiting.items():
        for name in names:
            assert inspect.iscoroutinefunction(getattr(getattr(weida_http, cls), name)), (cls, name)
            assert not inspect.iscoroutinefunction(getattr(getattr(sync, cls), name)), (cls, name)


def test_every_blocking_call_that_waits_for_the_peer_has_a_timeout_and_the_asyncio_one_has_none():
    """Where the asyncio surface has cancellation, the blocking one has a
    deadline; asserted, because "no such argument" is the kind of claim that
    rots."""
    for cls, names in {
        "Client": ("request", "open"),
        "OpenRequest": ("write", "finish"),
        "BodyWriter": ("write", "finish"),
        "Exchange": ("respond", "respond_stream", "read"),
        "Response": ("read",),
        "Body": ("read", "recv"),
        "Server": ("bind_tcp", "bind_tls", "bind_quic", "accept", "close"),
    }.items():
        for name in names:
            parameter = inspect.signature(getattr(getattr(sync, cls), name)).parameters["timeout"]
            assert parameter.kind is inspect.Parameter.KEYWORD_ONLY, (cls, name)
    assert "timeout" not in inspect.signature(weida_http.Client.request).parameters


class TestContext:
    def test_the_ambient_reactor_is_absent(self):
        with pytest.raises(weida_http.Runtime) as failed:
            weida_http.Context.current()
        assert failed.value.cause

    def test_a_context_owns_a_reactor_and_shares_it(self):
        first = weida_http.Context(worker_threads=1)
        second = weida_http.Context.sharing(first)
        assert second._core is first._core
        assert repr(second) == "Context()"

    def test_the_worker_threads_are_at_least_one(self):
        with pytest.raises(ValueError):
            weida_http.Context(worker_threads=0)
        with pytest.raises(TypeError):
            weida_http.Context(worker_threads=1.5)

    def test_a_client_and_a_server_can_share_one_context(self):
        context = weida_http.Context(worker_threads=1)
        client = sync.Client(context=context)
        server = sync.Server(context=context)
        assert client._parent is context and server._parent is context
        with pytest.raises(TypeError):
            sync.Client(context="not a context")

    def test_a_server_nobody_bound_closes_at_once(self):
        server = sync.Server(context=weida_http.Context(worker_threads=1))
        server.close()


class TestHandles:
    def test_a_dropped_handle_refuses_with_closed_and_dropping_twice_is_fine(self):
        server = sync.Server()
        server.drop()
        server.drop()
        with pytest.raises(weida_http.Closed):
            server.accept(timeout=0)
        with pytest.raises(weida_http.Closed):
            server.fileno()

    def test_a_handle_is_a_context_manager(self):
        with sync.Client() as client:
            pass
        with pytest.raises(weida_http.Closed):
            client.request("GET", "http://127.0.0.1:1/")

    def test_a_handle_with_no_descriptor_says_so(self):
        with pytest.raises(TypeError):
            sync.Client().fileno()

    def test_a_server_has_a_readiness_descriptor(self):
        assert isinstance(sync.Server().fileno(), int)
