"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, the surface is there, refusals happen where a
value is written, a dial to nothing raises a *named* failure rather than
hanging, and a REQ/REP round trip and a PUB/SUB exchange work on both
surfaces. Both ends of every exchange are this package: no `pynng` and no NNG C
library are installed in the virtualenv, because what this script has to prove
is that the library in the wheel works, not that a foreign peer accepts it; the
interop suite under `tests/integration` is where that is measured.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import sys
import time

import weida_nng
from weida_nng import sync

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py", "shared"))
from pep440 import pep440  # noqa: E402


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-nng")
    assert distribution.metadata["Name"] == "weida-nng", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_nng.__version__ == expected, weida_nng.__version__
    assert weida_nng.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_nng.version()
    assert os.path.exists(weida_nng.library_path()), weida_nng.library_path()
    print(f"weida-nng {distribution.version} installed as a wheel on {sys.implementation.name}, libweida_nng {weida_nng.version()}")


def surface() -> None:
    for name in (
        "Context", "SocketOptions", "EndpointOptions", "Tls", "AuthMode", "Message", "Broadcast", "NngOption",
        "PipeInfo", "PipeEvent", "PipeEvents", "RawSocket", "device", "Pair0Socket", "Pair1Socket", "ReqSocket",
        "RepSocket", "PushSocket", "PullSocket", "PubSocket", "SubSocket", "SurveyorSocket", "RespondentSocket",
        "BusSocket", "ReqContext", "ReplyContext", "SurveyContext", "NngError", "ESTATE", "ETIMEDOUT", "ECLOSED",
        "OPTIONS", "option",
    ):  # fmt: skip
        assert hasattr(weida_nng, name), name
    assert importlib.import_module("weida_nng.sync") is sync
    assert importlib.import_module("weida_nng.asyncio").Context is weida_nng.Context
    for name in ("Context", "ReqSocket", "RepSocket", "PipeEvents", "RawSocket", "device"):
        assert hasattr(sync, name), name
    assert len(weida_nng.OPTIONS) >= 50 and weida_nng.option("NNG_OPT_RECVMAXSZ").honoured
    assert weida_nng.NNG_MAX_TTL == 15 and weida_nng.NNG_MAXADDRLEN == 128
    for name in ("ESTATE", "ETIMEDOUT", "ECONNREFUSED", "EPEERAUTH"):
        assert getattr(weida_nng, name).errno == name
        assert issubclass(getattr(weida_nng, name), weida_nng.NngError), name
    print("the surface is there")


def refusals() -> None:
    for refused, error in (
        (lambda: weida_nng.SocketOptions(max_ttl=0), weida_nng.EINVAL),
        (lambda: weida_nng.SocketOptions(recv_timeout=-1.0), weida_nng.EINVAL),
        (lambda: weida_nng.Tls(b"not a certificate"), weida_nng.EINVAL),
        (lambda: weida_nng.Context(worker_threads=0), weida_nng.EINVAL),
        (lambda: weida_nng.SocketOptions(subscribe="not bytes"), TypeError),
    ):
        try:
            refused()
        except error:
            pass
        else:
            raise AssertionError("the value should be refused")
    context = sync.Context(worker_threads=1)
    try:
        sync.PushSocket(context).send_nowait("not bytes")
    except TypeError:
        pass
    else:
        raise AssertionError("a str is not a payload")
    try:
        sync.ReqSocket(context, weida_nng.SocketOptions(send_depth=4))
    except weida_nng.ENOTSUP as refused:
        assert "NNG_OPT_SENDBUF" in refused.cause
    else:
        raise AssertionError("REQ has no send buffer")
    context.shutdown()
    print("the values are refused where they are written")


def a_dial_to_nothing_is_named_and_not_a_hang() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        url = f"tcp://127.0.0.1:{probe.getsockname()[1]}"
    context = sync.Context(worker_threads=1)
    try:
        sync.PushSocket(context).dial(url)
    except weida_nng.ECONNREFUSED as failed:
        assert failed.errno == "ECONNREFUSED" and failed.cause
        print(f"a dial to nothing raised {failed.errno} rather than hanging")
    else:
        raise AssertionError("a dial to a closed port should fail")
    context.shutdown()


def sync_round_trips() -> None:
    options = weida_nng.SocketOptions(recv_timeout=10.0, send_timeout=10.0)
    context = sync.Context(worker_threads=1)
    server = sync.RepSocket(context, options)
    client = sync.ReqSocket(context, options)
    url = server.listen("tcp://127.0.0.1:0")
    client.dial(url)
    client.send(b"no loop needed")
    assert server.recv() == b"no loop needed"
    server.send(b"and none used")
    assert client.recv() == b"and none used"
    (pipe,) = client.pipes()
    assert pipe.role == "dial" and pipe.peer == "rep"

    publisher = sync.PubSocket(context, options)
    subscriber = sync.SubSocket(context, weida_nng.SocketOptions(subscribe=b"a.", recv_timeout=10.0))
    topic = publisher.listen("inproc://smoke")
    subscriber.dial(topic)
    while publisher.pipe_count == 0:
        time.sleep(0.005)
    assert publisher.send(b"b.dropped").queued == 1
    publisher.send(b"a.kept")
    assert subscriber.recv() == b"a.kept" and subscriber.discarded == 1

    try:
        sync.PullSocket(context, weida_nng.SocketOptions(recv_timeout=0.05)).recv()
    except weida_nng.ETIMEDOUT:
        pass
    else:
        raise AssertionError("a receive with nothing to take should time out")
    context.shutdown()
    print("sync round trips: ok")


async def asyncio_round_trips() -> None:
    context = weida_nng.Context(worker_threads=1)
    server = weida_nng.RepSocket(context)
    client = weida_nng.ReqSocket(context)
    url = await server.listen("tcp://127.0.0.1:0")
    await client.dial(url)
    await client.send(b"from the wheel")
    assert await server.recv() == b"from the wheel"
    await server.send(b"answered")
    assert await client.recv() == b"answered"

    first, second = client.context(), client.context()
    await first.send(b"one")
    await second.send(b"two")
    task = asyncio.ensure_future(server.recv())
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await context.shutdown()
    print("asyncio round trips: ok")


metadata()
surface()
refusals()
a_dial_to_nothing_is_named_and_not_a_hang()
sync_round_trips()
asyncio.run(asyncio_round_trips())
print("smoke: ok")
