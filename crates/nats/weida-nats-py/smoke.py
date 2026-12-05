"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, and a connection works end to end on both
surfaces: a scripted server (the tests' own `scripted.py`: a socket and a few
operations, no `nats-server`) routes a publication, answers a request and
sends the 503 of a subject nobody listens to.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import sys

import weida_nats
from weida_nats import sync

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "tests", "integration"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "py", "shared"))
import scripted  # noqa: E402
import waits  # noqa: E402
from pep440 import pep440  # noqa: E402


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-nats")
    assert distribution.metadata["Name"] == "weida-nats", distribution.metadata["Name"]
    for required in ("Summary", "Requires-Python"):
        assert distribution.metadata[required], f"the wheel carries no {required}"
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_nats.__version__ == expected, weida_nats.__version__
    assert weida_nats.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_nats.version()
    assert os.path.exists(weida_nats.library_path()), weida_nats.library_path()
    print(f"weida-nats {distribution.version} installed as a wheel on {sys.implementation.name}, libweida_nats {weida_nats.version()}")


def surface() -> None:
    for name in (
        "Connection", "Subscription", "Refusals", "Message", "RemoteInfo", "State", "Refusal", "RefusalKind",
        "TlsConfig", "NatsError", "NoResponders", "RequestTimeout", "Configuration", "connect",
    ):  # fmt: skip
        assert hasattr(weida_nats, name), name
    assert importlib.import_module("weida_nats.sync") is sync
    assert importlib.import_module("weida_nats.asyncio").Connection is weida_nats.Connection
    for name in ("Connection", "Subscription", "Refusals", "connect", "connect_sharing"):
        assert hasattr(sync, name), name
    assert weida_nats.INBOX_PREFIX == "_INBOX."
    assert weida_nats.NO_RESPONDERS == 503
    assert weida_nats.DEFAULT_PORT == 4222
    # Every failure is a class under one base, and the two of request-reply differ.
    assert issubclass(weida_nats.NoResponders, weida_nats.NatsError)
    assert not issubclass(weida_nats.NoResponders, weida_nats.RequestTimeout)
    print("the surface is there")


def subjects_and_refusals() -> None:
    assert weida_nats.matches("orders.*", "orders.created")
    assert not weida_nats.matches("orders.*", "orders.eu.created")
    weida_nats.check_publish_subject("orders.created")
    for illegal in ("", "a..b", "orders.*"):
        try:
            weida_nats.check_publish_subject(illegal)
        except ValueError:
            pass
        else:
            raise AssertionError(f"{illegal!r} should be refused")
    for refused in (
        lambda: sync.connect("127.0.0.1", 4222, ping_intervall=5),  # an unknown option
        lambda: sync.connect("127.0.0.1", 4222, headers=False, no_responders=True),
    ):
        try:
            refused()
        except weida_nats.Configuration:
            pass
        else:
            raise AssertionError("the option should be refused")
    print("the subjects and the options are NATS's")


def a_connect_to_nothing_is_named_and_not_a_hang() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    try:
        sync.connect("127.0.0.1", port, handshake_timeout=2.0)
    except weida_nats.NatsError as failed:
        # `Io` for a refused connection, `HandshakeTimeout` where nothing
        # answers: either is a name, which is the claim.
        assert failed.errno in ("Io", "HandshakeTimeout"), failed.errno
        assert failed.cause
        print(f"a connect to nothing raised {failed.errno} rather than hanging")
        return
    raise AssertionError("a connect to a closed port should fail")


def sync_round_trip(server) -> None:
    nats = sync.connect("127.0.0.1", server.port)
    orders = nats.subscribe("orders.*")
    nats.publish("orders.created", b"from the wheel")
    message = orders.next_msg(waits.PATIENT)
    assert message is not None, "the subscription received nothing"
    assert message.subject == b"orders.created", message.subject
    assert message.payload == b"from the wheel", message.payload
    server.respond_to("service.echo", b"answered")
    assert nats.request("service.echo", b"ask", waits.PATIENT).payload == b"answered"
    try:
        nats.request("nobody.here", b"ask", waits.PATIENT)
    except weida_nats.NoResponders:
        pass
    else:
        raise AssertionError("a request with no responder should raise NoResponders")
    try:
        orders.next_msg(0.05)
    except weida_nats.RequestTimeout:
        pass
    else:
        raise AssertionError("a receive with nothing to take should time out")
    nats.close()
    print("sync round trip: ok")


async def asyncio_round_trip(server) -> None:
    nats = await weida_nats.connect("127.0.0.1", server.port)
    orders = await nats.subscribe("orders.*")
    await nats.publish("orders.created", b"from the wheel")
    message = await orders.next()
    assert message is not None, "the subscription received nothing"
    assert message.subject == b"orders.created", message.subject
    assert message.payload == b"from the wheel", message.payload
    server.respond_to("service.echo", b"answered")
    assert (await nats.request("service.echo", b"ask", waits.PATIENT)).payload == b"answered"
    try:
        await nats.request("nobody.here", b"ask", waits.PATIENT)
    except weida_nats.NoResponders:
        pass
    else:
        raise AssertionError("a request with no responder should raise NoResponders")
    task = asyncio.ensure_future(orders.next())
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await nats.close()
    print("asyncio round trip: ok")


def main() -> None:
    metadata()
    surface()
    subjects_and_refusals()
    a_connect_to_nothing_is_named_and_not_a_hang()
    for exchange in (sync_round_trip, lambda server: waits.run(asyncio_round_trip(server))):
        server = scripted.Server.start()
        try:
            exchange(server)
        finally:
            server.stop()
    print("smoke: ok")


if __name__ == "__main__":
    main()
