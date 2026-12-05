"""`tls+tcp://` between two sockets of this package, with the throwaway
certificates of `tls_material`: what is trusted, what is refused, and what the
pipe says about its peer.

The library has both sides of TLS, so no scripted peer is needed: a listener is
given a certificate and a key, a dialler the authority it trusts.
"""

import pytest

import weida_nng
from weida_nng import sync


def pem(certificates, name):
    return certificates[name].read_bytes()


def server_tls(certificates, **kwargs):
    """A listener that asks for no client certificate (`AuthMode.NONE`): the
    default, REQUIRED, needs an authority to validate clients against."""
    kwargs.setdefault("auth_mode", weida_nng.AuthMode.NONE)
    return weida_nng.Tls(cert=pem(certificates, "server.pem"), key=pem(certificates, "server.key"), **kwargs)


def client_tls(certificates, authority="ca.pem", **kwargs):
    return weida_nng.Tls(pem(certificates, authority), server_name="localhost", **kwargs)


async def pair(certificates, listening, dialling, ctx=None):
    """A REP listening and a REQ dialling over TLS, and the context."""
    ctx = ctx or weida_nng.Context()
    server = weida_nng.RepSocket(ctx, weida_nng.SocketOptions(tls=listening))
    client = weida_nng.ReqSocket(ctx, weida_nng.SocketOptions(tls=dialling))
    url = await server.listen("tls+tcp://127.0.0.1:0")
    assert url.startswith("tls+tcp://127.0.0.1:")
    return ctx, server, client, url


def test_a_request_crosses_a_tls_pipe_the_dialler_verified(certificates, run):
    async def scenario():
        ctx, server, client, url = await pair(certificates, server_tls(certificates), client_tls(certificates))
        await client.dial(url)

        await client.send(b"over tls")
        assert await server.recv() == b"over tls"
        await server.send(b"sealed")
        assert await client.recv() == b"sealed"

        (pipe,) = client.pipes()
        assert pipe.role == "dial"
        assert pipe.tls_verified is True
        assert pipe.url.startswith("tls+tcp://")
        assert pipe.peer == "rep"
        # An ordinary TCP pipe says nothing about TLS.
        plain = weida_nng.PullSocket(ctx)
        pusher = weida_nng.PushSocket(ctx)
        await pusher.dial(await plain.listen("tcp://127.0.0.1:0"))
        assert pusher.pipes()[0].tls_verified is None
        await ctx.shutdown()

    run(scenario())


def test_a_server_the_dialler_does_not_trust_is_a_peer_authentication_failure(certificates, run):
    async def scenario():
        ctx, server, client, url = await pair(
            certificates, server_tls(certificates), client_tls(certificates, authority="other.pem")
        )
        with pytest.raises(weida_nng.EPEERAUTH):
            await client.dial(url)
        assert client.pipe_count == 0
        await ctx.shutdown()

    run(scenario())


def test_a_certificate_for_another_name_is_refused(certificates, run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.RepSocket(ctx, weida_nng.SocketOptions(tls=server_tls(certificates)))
        wrong = weida_nng.Tls(pem(certificates, "ca.pem"), server_name="elsewhere.example")
        client = weida_nng.ReqSocket(ctx, weida_nng.SocketOptions(tls=wrong))
        url = await server.listen("tls+tcp://127.0.0.1:0")
        with pytest.raises(weida_nng.EPEERAUTH):
            await client.dial(url)
        await ctx.shutdown()

    run(scenario())


def test_a_listener_that_asks_for_a_client_certificate_sees_it(certificates, run):
    async def scenario():
        listening = weida_nng.Tls(
            pem(certificates, "ca.pem"),
            cert=pem(certificates, "server.pem"),
            key=pem(certificates, "server.key"),
            auth_mode=weida_nng.AuthMode.REQUIRED,
        )
        dialling = client_tls(
            certificates, cert=pem(certificates, "client.pem"), key=pem(certificates, "client.key")
        )
        ctx, server, client, url = await pair(certificates, listening, dialling)
        await client.dial(url)
        await client.send(b"who am I")
        assert await server.recv() == b"who am I"

        (pipe,) = server.pipes()
        assert pipe.role == "listen"
        assert pipe.tls_verified is True
        assert pipe.tls_common_name == "weida-nng-test-client"
        await ctx.shutdown()

    run(scenario())


def test_a_dialler_with_no_certificate_is_refused_where_one_is_required(certificates, run):
    async def scenario():
        listening = weida_nng.Tls(
            pem(certificates, "ca.pem"),
            cert=pem(certificates, "server.pem"),
            key=pem(certificates, "server.key"),
            auth_mode=weida_nng.AuthMode.REQUIRED,
        )
        ctx, server, client, url = await pair(certificates, listening, client_tls(certificates))
        with pytest.raises(weida_nng.NngError) as refused:
            await client.dial(url)
        assert "CertificateRequired" in refused.value.cause
        assert server.pipe_count == 0 and client.pipe_count == 0
        await ctx.shutdown()

    run(scenario())



def test_a_listener_with_no_certificate_is_refused_when_it_listens(certificates, run):
    async def scenario():
        ctx = weida_nng.Context()
        bare = weida_nng.RepSocket(ctx, weida_nng.SocketOptions(tls=weida_nng.Tls(auth_mode=weida_nng.AuthMode.NONE)))
        with pytest.raises(weida_nng.EINVAL):
            await bare.listen("tls+tcp://127.0.0.1:0")
        await ctx.shutdown()

    run(scenario())


def test_the_same_exchange_on_the_blocking_surface(certificates):
    context = sync.Context()
    server = sync.RepSocket(context, weida_nng.SocketOptions(tls=server_tls(certificates), recv_timeout=10.0))
    client = sync.ReqSocket(context, weida_nng.SocketOptions(tls=client_tls(certificates), recv_timeout=10.0))
    url = server.listen("tls+tcp://127.0.0.1:0")
    client.dial(url)
    client.send(b"blocking")
    assert server.recv() == b"blocking"
    server.send(b"sealed")
    assert client.recv() == b"sealed"
    assert client.pipes()[0].tls_verified is True
    context.shutdown()
