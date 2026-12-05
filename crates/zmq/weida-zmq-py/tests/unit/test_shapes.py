"""Which operations each socket type has, on both surfaces: `zmq_socket(3)`'s
table as a type error at the call instead of `ENOTSUP` at the first send."""

import pytest

import weida_zmq
from weida_zmq import sync

# name: (receives, sends, how it sends, subscribes, splits into)
SHAPES = {
    "ReqSocket": (True, True, "transmit", False, None),
    "RepSocket": (True, True, "report", False, None),
    "DealerSocket": (True, True, "transmit", False, ("DealerSend", "DealerRecv")),
    "RouterSocket": (True, True, "report", False, ("RouterSend", "RouterRecv")),
    "PubSocket": (False, True, "publish", False, None),
    "SubSocket": (True, False, None, True, None),
    "XPubSocket": (True, True, "publish", True, ("XPubPublish", "XPubRecv")),
    "XSubSocket": (True, True, "publish", True, ("XSubSend", "XSubRecv")),
    "PushSocket": (False, True, "transmit", False, None),
    "PullSocket": (True, False, None, False, None),
    "PairSocket": (True, True, "transmit", False, ("PairSend", "PairRecv")),
}

HALVES = {
    "DealerSend": (False, True, "transmit", False),
    "DealerRecv": (True, False, None, False),
    "RouterSend": (False, True, "report", False),
    "RouterRecv": (True, False, None, False),
    "PairSend": (False, True, "transmit", False),
    "PairRecv": (True, False, None, False),
    "XPubPublish": (False, True, "publish", False),
    "XPubRecv": (True, False, None, True),
    "XSubSend": (False, True, "publish", True),
    "XSubRecv": (True, False, None, False),
}


def check(cls, receives, sends, how, subscribes):
    assert hasattr(cls, "recv") is receives, cls
    assert hasattr(cls, "recv_nowait") is receives, cls
    assert hasattr(cls, "send") is sends, cls
    # A REP's reply never waits for room, so it has no `_nowait` form.
    assert hasattr(cls, "send_nowait") is (sends and cls.__name__ not in ("RepSocket",)), cls
    assert hasattr(cls, "subscribe") is subscribes, cls
    assert hasattr(cls, "unsubscribe") is subscribes, cls


@pytest.mark.parametrize("name", sorted(SHAPES))
def test_a_socket_type_has_what_its_pattern_has(name):
    receives, sends, how, subscribes, halves = SHAPES[name]
    check(getattr(weida_zmq, name), receives, sends, how, subscribes)
    assert hasattr(getattr(weida_zmq, name), "split") is (halves is not None)
    for half in halves or ():
        assert hasattr(weida_zmq, half)


@pytest.mark.parametrize("name", sorted(SHAPES))
def test_the_synchronous_type_has_the_same_operations(name):
    receives, sends, how, subscribes, _ = SHAPES[name]
    check(getattr(sync, name), receives, sends, how, subscribes)
    assert not hasattr(getattr(sync, name), "split"), "halves are the asyncio surface's"
    assert not hasattr(getattr(sync, name), "monitor")


@pytest.mark.parametrize("name", sorted(HALVES))
def test_a_half_has_the_operations_of_its_direction_only(name):
    receives, sends, how, subscribes = HALVES[name]
    check(getattr(weida_zmq, name), receives, sends, how, subscribes)
    for endpoint_call in ("bind", "connect", "close", "monitor", "split"):
        assert not hasattr(getattr(weida_zmq, name), endpoint_call), "a half has no endpoint surface"


def test_the_asyncio_surface_is_the_package_and_the_asyncio_module():
    assert weida_zmq.asyncio.Context is weida_zmq.Context
    assert weida_zmq.asyncio.ReqSocket is weida_zmq.ReqSocket
    assert weida_zmq.sync.ReqSocket is not weida_zmq.ReqSocket
    assert weida_zmq.sync.Context is not weida_zmq.Context
    assert weida_zmq.ReqSocket.__module__ == "weida_zmq"
    assert weida_zmq.sync.ReqSocket.__module__ == "weida_zmq.sync"


def test_a_socket_says_what_it_is():
    context = weida_zmq.Context()
    pair = weida_zmq.PairSocket(context)
    assert repr(pair) == "<weida_zmq.PairSocket PAIR>"
    blocking = sync.Context()
    router = sync.RouterSocket(blocking)
    assert repr(router) == "<weida_zmq.sync.RouterSocket ROUTER>"
    assert repr(context).startswith("<weida_zmq.Context sockets=1 max_sockets=1023")
    assert repr(blocking).startswith("<weida_zmq.sync.Context sockets=1")


def test_the_synchronous_context_is_a_context_that_may_shut_down_too():
    context = sync.Context()
    assert context.socket_count == 0
    assert context.shutdown() == 0
    assert context.terminated
    # It stays readable after the shutdown, and a socket is refused.
    assert context.max_sockets == weida_zmq.DEFAULT_MAX_SOCKETS
    with pytest.raises(weida_zmq.ETERM):
        sync.PairSocket(context)
    assert context.shutdown() == 0


def test_a_dropped_object_is_refused_without_calling_the_library():
    context = weida_zmq.Context()
    socket = weida_zmq.PairSocket(context)
    socket.drop()
    socket.drop()  # twice is nothing
    with pytest.raises(weida_zmq.Closed):
        socket.recv_nowait()
    with pytest.raises(weida_zmq.Closed):
        socket.send_nowait(b"x")
    assert context.socket_count == 0


def test_a_socket_is_made_on_a_context_and_options_are_options():
    with pytest.raises(TypeError):
        weida_zmq.PairSocket(object())
    with pytest.raises(TypeError):
        weida_zmq.PairSocket(weida_zmq.Context(), {"ZMQ_SNDHWM": 1})
    with pytest.raises(TypeError):
        weida_zmq.proxy(weida_zmq.ReqSocket(weida_zmq.Context()), object()).send(None)


def test_current_and_sharing_are_the_constructors_the_abi_has():
    with pytest.raises(weida_zmq.EMTHREAD):
        weida_zmq.Context.current()
    owned = weida_zmq.Context(worker_threads=2)
    shared = weida_zmq.Context.sharing(owned, max_sockets=3)
    assert shared.worker_threads == 2 and shared.max_sockets == 3
    assert weida_zmq.Context.owned(max_sockets=5).max_sockets == 5
    with pytest.raises(TypeError):
        weida_zmq.Context.sharing(object())
