"""The module, the context and the eleven socket types, from Python.

The first test here is an asyncio REQ/REP round trip between two
sockets of this module, over each of the three transports the library
implements. The rest assert what the module promises beside it — the three
context constructors, the endpoint surface of all eleven socket types, and
failures arriving as exception classes that carry libzmq's errno name rather
than as one `RuntimeError`.

Every test runs its coroutine under a wait that reports when it takes long
and goes on waiting (docs/LOOP.md 2): a binding that deadlocks is ended by
the CI job's budget, and a slow machine is not a failure.
"""

import asyncio
import os
import pathlib
import sys
import tempfile

import pytest

import waits
import weida_zmq

# How long a test is expected to take; past it the wait reports and goes on.
DEADLINE = 10.0


def run(coroutine):
    """Runs one coroutine to completion, reporting past the expected time."""
    return waits.run(coroutine, DEADLINE)


@pytest.fixture
def ipc_dir():
    """A directory for `ipc://` sockets. Not `tmp_path`: with the test's name
    in it, pytest's path under macOS's temporary directory passes the 113-byte
    limit of an ipc endpoint."""
    with tempfile.TemporaryDirectory(prefix="weida-zmq-") as directory:
        yield pathlib.Path(directory)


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


def endpoints(ipc_dir):
    """One endpoint per transport, all three of which the library implements."""
    return {
        "tcp": "tcp://127.0.0.1:0",
        "ipc": f"ipc://{ipc_dir}/round-trip.sock",
        "inproc": "inproc://round-trip",
    }


@pytest.mark.parametrize(
    "transport",
    [
        "tcp",
        pytest.param("ipc", marks=pytest.mark.skipif(sys.platform == "win32", reason="ipc:// is Unix only")),
        "inproc",
    ],
)
def test_req_rep_round_trip(transport, ipc_dir):
    """The round trip, over every transport."""

    async def exchange():
        context = weida_zmq.Context()
        server = weida_zmq.RepSocket(context)
        client = weida_zmq.ReqSocket(context)

        bound = await server.bind(endpoints(ipc_dir)[transport])
        await client.connect(bound)

        await client.send(b"Hello")
        assert await server.recv() == [b"Hello"]
        await server.send(b"World")
        assert await client.recv() == [b"World"]

        # A second exchange on the same pair: the REQ state machine is back in
        # step rather than stuck after the first.
        await client.send(b"again")
        assert await server.recv() == [b"again"]
        await server.send(b"and again")
        assert await client.recv() == [b"and again"]

        await client.close()
        await server.close()
        # `close()` tears the connections down; the socket's slot under
        # ZMQ_MAX_SOCKETS is the object's, and comes back when Python drops
        # it. A shutdown before that reports the sockets still held, which is
        # a number rather than an error.
        assert await context.shutdown() == 2
        # An explicit `drop()` where CPython's `del` would do: PyPy collects when
        # it likes, and the count below must not depend on when.
        client.drop()
        server.drop()
        assert await context.shutdown() == 0

    run(exchange())


def test_a_bound_tcp_endpoint_reports_the_port_the_kernel_chose():
    async def bind():
        context = weida_zmq.Context()
        socket = weida_zmq.RepSocket(context)
        bound = await socket.bind("tcp://127.0.0.1:0")
        assert bound.startswith("tcp://127.0.0.1:")
        assert bound != "tcp://127.0.0.1:0"
        assert await socket.last_endpoint() == bound

    run(bind())


def test_a_multipart_message_crosses_whole():
    async def exchange():
        context = weida_zmq.Context()
        server = weida_zmq.RepSocket(context)
        client = weida_zmq.ReqSocket(context)
        bound = await server.bind("inproc://multipart")
        await client.connect(bound)

        await client.send([b"one", b"", b"three"])
        assert await server.recv() == [b"one", b"", b"three"]
        await server.send([b"a", b"b"])
        assert await client.recv() == [b"a", b"b"]

    run(exchange())


@pytest.mark.skipif(sys.platform == "win32", reason="ipc:// is Unix only")
@pytest.mark.parametrize("name,kind", ALL_SOCKET_TYPES)
def test_every_socket_type_binds_connects_and_disconnects(name, kind, ipc_dir):
    """All eleven, with the endpoint surface every socket has."""

    async def endpoints_of_one():
        context = weida_zmq.Context()
        socket = getattr(weida_zmq, name)(context)
        assert socket.socket_type == kind
        assert await socket.last_endpoint() is None

        bound = await socket.bind(f"ipc://{ipc_dir}/{name}.sock")
        assert await socket.last_endpoint() == bound
        await socket.unbind(bound)

        other = getattr(weida_zmq, name)(context)
        # PAIR takes exactly one peer, so every type connects at most once here.
        second = await other.bind(f"inproc://{name}")
        await socket.connect(second)
        discarded = await socket.disconnect(second)
        assert discarded.outgoing == 0
        assert discarded.incoming == 0

        await socket.close()
        await other.close()

    run(endpoints_of_one())


def test_the_context_has_the_three_constructors():
    async def three():
        owned = weida_zmq.Context(max_sockets=17, worker_threads=2, close_budget=0.5)
        assert owned.max_sockets == 17
        assert owned.worker_threads == 2
        assert owned.close_budget == 0.5

        # `Context.sharing` runs on the first context's reactor, and is its own
        # context: its own ceiling and its own inproc namespace.
        shared = weida_zmq.Context.sharing(owned, max_sockets=3)
        assert shared.max_sockets == 3
        socket = weida_zmq.PairSocket(shared)
        assert await socket.bind("inproc://shared") == "inproc://shared"
        # The same name is free in the other context, which is what "two
        # contexts are two ZeroMQ instances" means.
        twin = weida_zmq.PairSocket(owned)
        assert await twin.bind("inproc://shared") == "inproc://shared"
        assert shared.socket_count == 1
        assert owned.socket_count == 1

        # `Context.current()` wants an ambient Tokio reactor, which a Python
        # process does not have. It says so with libzmq's name for it.
        with pytest.raises(weida_zmq.EMTHREAD) as refused:
            weida_zmq.Context.current()
        assert refused.value.errno == "EMTHREAD"

    run(three())


def test_the_req_state_machine_reports_efsm():
    """`EFSM` is recoverable by discarding the socket, which Lazy Pirate needs."""

    async def out_of_step():
        context = weida_zmq.Context()
        client = weida_zmq.ReqSocket(context)
        server = weida_zmq.RepSocket(context)
        bound = await server.bind("inproc://efsm")
        await client.connect(bound)

        with pytest.raises(weida_zmq.EFSM) as wrong_order:
            await client.recv()
        assert wrong_order.value.errno == "EFSM"

        await client.send(b"request")
        with pytest.raises(weida_zmq.EFSM):
            await client.send(b"a second request")

    run(out_of_step())


@pytest.mark.skipif(sys.platform == "win32", reason="ipc:// is Unix only")
def test_an_ipc_endpoint_is_a_path_that_exists():
    with tempfile.TemporaryDirectory() as directory:
        path = pathlib.Path(directory) / "socket"

        async def bind():
            context = weida_zmq.Context()
            socket = weida_zmq.RepSocket(context)
            bound = await socket.bind(f"ipc://{path}")
            assert bound == f"ipc://{path}"
            assert path.is_socket()

        run(bind())


@pytest.mark.skipif(sys.platform == "win32", reason="ipc:// is Unix only")
def test_a_peer_snapshot_says_what_the_handshake_and_the_kernel_say(ipc_dir):
    async def snapshot():
        context = weida_zmq.Context()
        router = weida_zmq.RouterSocket(context)
        endpoint = await router.bind(f"ipc://{ipc_dir}/peers.sock")
        options = weida_zmq.SocketOptions()
        options.set("ZMQ_ROUTING_ID", b"worker-1")
        dealer = weida_zmq.DealerSocket(context, options)
        await dealer.connect(endpoint)
        await dealer.send(b"hello")
        await router.recv()

        (accepted,) = await router.peers()
        assert accepted.connected and accepted.announced
        assert accepted.routing_id == weida_zmq.RoutingId(b"worker-1")
        assert accepted.endpoint is None, "it arrived on a bound endpoint"
        # What the kernel says about a local peer, which is an observation and
        # never a reason to authorize.
        uid, gid, pid = accepted.credentials
        assert (uid, gid, pid) == (os.getuid(), os.getgid(), os.getpid())

        (dialled,) = await dealer.peers()
        assert dialled.endpoint == endpoint
        assert dialled.user_id is None

    run(snapshot())
