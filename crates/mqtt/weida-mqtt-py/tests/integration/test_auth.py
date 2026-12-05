"""Enhanced authentication (4.12): the server's AUTH rounds, answered by the
caller's `authenticator`, on both surfaces.

The peer is scripted: it asks for the method the client named, sends one
challenge, and accepts the client's answer with a CONNACK that carries its
own final data. What the client sent back, and what the handler saw, are the
assertions.
"""

import asyncio

import pytest

import peer
import weida_mqtt
from weida_mqtt import sync

METHOD = "X-TEST"


def authenticating(log):
    """A peer script for one connection: CONNECT, challenge, answer, CONNACK
    with final data, then a re-authentication on request."""

    def script(connection):
        kind, _, body = connection.read()
        assert kind == peer.CONNECT
        connect = peer.parse_connect(body)
        log.append(("connect", connect["properties"]))
        connection.send(peer.auth(0x18, METHOD, b"challenge-1"))

        kind, _, body = connection.read()
        assert kind == peer.AUTH
        log.append(("answer", peer.parse_auth(body)))
        connection.send(
            peer.connack(
                props=peer.properties((0x15, peer.string(METHOD)), (0x16, peer.binary(b"proof")))
            )
        )

        # A re-authentication, if the client asks for one.
        try:
            kind, _, body = connection.read()
        except EOFError:
            return
        if kind != peer.AUTH:
            return
        log.append(("reauthenticate", peer.parse_auth(body)))
        connection.send(peer.auth(0x18, METHOD, b"challenge-2"))
        kind, _, body = connection.read()
        log.append(("answer-2", peer.parse_auth(body)))
        connection.send(peer.auth(0x00, METHOD, b"proof-2"))
        connection.drain()

    return script


@pytest.fixture
def authenticating_server():
    servers = []

    def start():
        log = []
        server = peer.Server(authenticating(log))
        server.log = log
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.close()


def options(**kwargs):
    return weida_mqtt.ConnectOptions(
        "auth-1", authentication_method=METHOD, authentication_data=b"hello", connect_timeout=5.0, **kwargs
    )


def answers(seen):
    """A handler that answers like a mechanism would: it proves itself to the
    server's challenge and checks the server's final data."""

    def handler(request):
        seen.append((request.kind, request.data))
        if request.kind == "challenge":
            return b"answer:" + request.data
        assert request.data == b"proof", "the server's final data is what the client verifies"
        return b""

    return handler


def test_the_rounds_are_answered_by_the_authenticator(authenticating_server):
    server = authenticating_server()
    seen = []
    context = sync.Context(worker_threads=1)
    client, _ = context.connect(server.address, options(), authenticator=answers(seen))
    assert seen == [("challenge", b"challenge-1"), ("finish", b"proof")]

    connect = dict(server.log)["connect"]
    assert connect[0x15] == [METHOD] and connect[0x16] == [b"hello"]
    reply = dict(server.log)["answer"]
    assert reply["reason"] == 0x18, "Continue authentication"
    assert reply["properties"][0x16] == [b"answer:challenge-1"]
    assert server.failures == []
    client.disconnect()


def test_the_same_on_the_asyncio_surface_with_a_coroutine_handler(authenticating_server, run):
    server = authenticating_server()
    seen = []
    handler = answers(seen)

    async def authenticator(request):
        await asyncio.sleep(0)
        return handler(request)

    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        client, _ = await context.connect(server.address, options(), authenticator=authenticator)
        assert seen == [("challenge", b"challenge-1"), ("finish", b"proof")]
        await client.disconnect()

    run(scenario())
    assert dict(server.log)["answer"]["properties"][0x16] == [b"answer:challenge-1"]


def test_a_handler_may_answer_the_request_itself(authenticating_server):
    server = authenticating_server()

    def authenticator(request):
        request.respond(b"direct:" + request.data if request.kind == "challenge" else b"")

    context = sync.Context(worker_threads=1)
    client, _ = context.connect(server.address, options(), authenticator=authenticator)
    assert dict(server.log)["answer"]["properties"][0x16] == [b"direct:challenge-1"]
    client.disconnect()


def test_a_refused_challenge_fails_the_connect(authenticating_server):
    server = authenticating_server()
    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.AuthenticationFailed):
        context.connect(server.address, options(), authenticator=lambda request: request.refuse())


def test_returning_nothing_is_a_refusal(authenticating_server):
    server = authenticating_server()
    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.AuthenticationFailed):
        context.connect(server.address, options(), authenticator=lambda request: None)


def test_a_server_that_does_not_prove_itself_is_refused(authenticating_server):
    server = authenticating_server()

    def authenticator(request):
        if request.kind == "challenge":
            return b"answer"
        request.refuse()

    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.AuthenticationFailed):
        context.connect(server.address, options(), authenticator=authenticator)


def test_a_handler_that_raises_fails_the_connect_chained_to_what_it_raised(authenticating_server):
    server = authenticating_server()

    class Broken(Exception):
        pass

    def authenticator(request):
        raise Broken("the keyring is locked")

    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.AuthenticationFailed) as failed:
        context.connect(server.address, options(), authenticator=authenticator)
    assert isinstance(failed.value.__cause__, Broken)


def test_the_asyncio_connect_is_chained_the_same_way(authenticating_server, run):
    server = authenticating_server()

    async def authenticator(request):
        raise KeyError("no such key")

    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        with pytest.raises(weida_mqtt.AuthenticationFailed) as failed:
            await context.connect(server.address, options(), authenticator=authenticator)
        assert isinstance(failed.value.__cause__, KeyError)

    run(scenario())


def test_a_coroutine_handler_needs_the_asyncio_surface(authenticating_server):
    server = authenticating_server()

    async def authenticator(request):
        return b"x"

    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.AuthenticationFailed) as failed:
        context.connect(server.address, options(), authenticator=authenticator)
    assert isinstance(failed.value.__cause__, TypeError)


def test_without_an_authenticator_the_servers_challenge_is_unexpected(authenticating_server):
    server = authenticating_server()
    context = sync.Context(worker_threads=1)
    with pytest.raises(weida_mqtt.MqttError):
        context.connect(server.address, options())


def reauthenticating(seen):
    """A handler for a re-authentication: the first request has no data of the
    server's, because the client speaks first, and asks for the client's
    initial Authentication Data."""

    def authenticator(request):
        seen.append((request.kind, request.data))
        if request.kind == "challenge":
            return b"answer:" + (b"first" if request.data is None else request.data)
        return b""

    return authenticator


def test_a_re_authentication_asks_the_same_authenticator_again(authenticating_server):
    server = authenticating_server()
    seen = []
    context = sync.Context(worker_threads=1)
    client, _ = context.connect(server.address, options(), authenticator=reauthenticating(seen))
    del seen[:]
    client.reauthenticate()
    assert seen == [("challenge", None), ("challenge", b"challenge-2"), ("finish", b"proof-2")]
    log = dict(server.log)
    assert log["reauthenticate"]["reason"] == 0x19, "Re-authenticate"
    assert log["reauthenticate"]["properties"][0x16] == [b"answer:first"]
    assert log["answer-2"]["properties"][0x16] == [b"answer:challenge-2"]
    client.disconnect()


def test_a_re_authentication_on_the_asyncio_surface(authenticating_server, run):
    server = authenticating_server()
    seen = []
    handler = reauthenticating(seen)

    async def authenticator(request):
        return handler(request)

    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        client, _ = await context.connect(server.address, options(), authenticator=authenticator)
        del seen[:]
        await client.reauthenticate()
        await client.disconnect()

    run(scenario())
    assert seen == [("challenge", None), ("challenge", b"challenge-2"), ("finish", b"proof-2")]
    assert dict(server.log)["answer-2"]["properties"][0x16] == [b"answer:challenge-2"]


def test_re_authenticating_without_a_method_is_a_configuration_error():
    def plain(connection):
        connection.read()
        connection.send(peer.connack())
        connection.drain()

    plain_server = peer.Server(plain)
    try:
        context = sync.Context(worker_threads=1)
        client, _ = context.connect(plain_server.address, weida_mqtt.ConnectOptions("plain", connect_timeout=5.0))
        with pytest.raises(weida_mqtt.Configuration):
            client.reauthenticate()
    finally:
        plain_server.close()
