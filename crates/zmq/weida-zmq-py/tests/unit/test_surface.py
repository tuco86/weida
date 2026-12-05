"""The module, the context and the eleven socket types: what they promise
before any message crosses."""

import pytest

import weida_zmq

def run(coroutine):
    """Drives a coroutine that never waits: an event loop makes a socket pair,
    which the unit tier does not have, and a test that suspends is an
    integration test."""
    try:
        coroutine.send(None)
    except StopIteration as finished:
        return finished.value
    coroutine.close()
    raise AssertionError("the coroutine waited: this is an integration test")


ALL_SOCKET_TYPES = [
    ("ReqSocket", "REQ"),
    ("RepSocket", "REP"),
    ("DealerSocket", "DEALER"),
    ("RouterSocket", "ROUTER"),
    ("PubSocket", "PUB"),
    ("SubSocket", "SUB"),
    ("XPubSocket", "XPUB"),
    ("XSubSocket", "XSUB"),
    ("PushSocket", "PUSH"),
    ("PullSocket", "PULL"),
    ("PairSocket", "PAIR"),
]


def test_the_close_budget_is_finite_by_default():
    """One of the two defaults that deliberately differ from libzmq."""
    assert weida_zmq.Context().close_budget == 1.0


def test_a_refused_option_is_refused_where_it_is_configured():
    with pytest.raises(weida_zmq.EINVAL) as refused:
        weida_zmq.Context(max_sockets=0)
    assert refused.value.errno == "EINVAL"
    assert "ZMQ_MAX_SOCKETS" in refused.value.cause

    with pytest.raises(weida_zmq.EINVAL):
        weida_zmq.Context(close_budget=-1.0)


def test_the_socket_ceiling_is_the_contexts():
    context = weida_zmq.Context(max_sockets=1)
    first = weida_zmq.PairSocket(context)
    with pytest.raises(weida_zmq.EMFILE) as full:
        weida_zmq.PairSocket(context)
    assert full.value.errno == "EMFILE"
    assert isinstance(full.value, weida_zmq.ZmqError)
    assert first.socket_type == "PAIR"


def test_every_failure_is_its_own_class_under_one_base():
    async def refusals():
        context = weida_zmq.Context()
        socket = weida_zmq.DealerSocket(context)

        # A transport this library does not implement is named, not called a
        # typo.
        with pytest.raises(weida_zmq.EPROTONOSUPPORT) as unsupported:
            await socket.connect("udp://127.0.0.1:5555")
        assert unsupported.value.errno == "EPROTONOSUPPORT"
        assert isinstance(unsupported.value, weida_zmq.ZmqError)

        # An endpoint that was never bound.
        with pytest.raises(weida_zmq.ENOENT):
            await socket.unbind("inproc://never-bound")

        # A malformed endpoint.
        with pytest.raises(weida_zmq.EINVAL):
            await socket.connect("tcp://")

        # The classes are distinct, which is the whole point of having one per
        # errno rather than one for all of them.
        assert weida_zmq.EAGAIN is not weida_zmq.ETERM
        assert issubclass(weida_zmq.EAGAIN, weida_zmq.ZmqError)
        assert issubclass(weida_zmq.ZmqError, Exception)

    run(refusals())


def test_a_str_is_not_a_payload():
    async def refuse():
        context = weida_zmq.Context()
        socket = weida_zmq.ReqSocket(context)
        with pytest.raises(TypeError):
            await socket.send("a str is not bytes")

    run(refuse())


def test_the_module_names_what_it_exports():
    exported = set(weida_zmq.__all__)
    for name, _ in ALL_SOCKET_TYPES:
        assert name in exported
        assert hasattr(weida_zmq, name)
    assert {"Context", "ZmqError", "EAGAIN", "ETERM"} <= exported
    for name in exported:
        assert hasattr(weida_zmq, name), name
