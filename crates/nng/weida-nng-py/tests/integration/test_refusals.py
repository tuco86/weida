"""What a socket refuses when it is opened or told to dial: an option its
protocol has no use for, a subscription on a socket with none, a transport the
library does not speak, a TLS endpoint with no configuration."""

import pytest

import waits
import weida_nng


def run(coroutine):
    return waits.run(coroutine)


def test_a_buffer_a_protocol_does_not_have_is_refused_when_the_socket_opens():
    """REQ holds one transaction per context, so there is nothing to queue."""

    async def refused():
        ctx = weida_nng.Context()
        options = weida_nng.SocketOptions(send_depth=4)
        with pytest.raises(weida_nng.ENOTSUP) as error:
            weida_nng.ReqSocket(ctx, options)
        assert "NNG_OPT_SENDBUF" in error.value.cause

        # The same options are fine on a socket type that has the buffer.
        weida_nng.PushSocket(ctx, options)
        await ctx.shutdown()

    run(refused())


def test_a_refused_socket_does_not_hold_a_place_in_the_context():
    ctx = weida_nng.Context(max_sockets=1)
    with pytest.raises(weida_nng.ENOTSUP):
        weida_nng.ReqSocket(ctx, weida_nng.SocketOptions(send_depth=4))
    with pytest.raises(weida_nng.ENOTSUP):
        weida_nng.PushSocket(ctx, weida_nng.SocketOptions(subscribe=b"x"))
    only = weida_nng.PullSocket(ctx)
    assert ctx.socket_count == 1
    with pytest.raises(weida_nng.ENOFILES):
        weida_nng.PullSocket(ctx)
    only.close()


def test_a_subscription_on_a_socket_without_subscriptions_is_refused_by_name():
    async def refused():
        ctx = weida_nng.Context()
        options = weida_nng.SocketOptions(subscribe=[b"weather."])
        with pytest.raises(weida_nng.ENOTSUP) as error:
            weida_nng.PushSocket(ctx, options)
        assert "NNG_OPT_SUB_SUBSCRIBE" in error.value.cause

        weida_nng.SubSocket(ctx, options)
        await ctx.shutdown()

    run(refused())


def test_an_unknown_transport_is_refused_with_what_this_library_speaks():
    async def refused():
        ctx = weida_nng.Context()
        socket = weida_nng.PullSocket(ctx)
        with pytest.raises(weida_nng.ENOTSUP) as error:
            await socket.listen("ws://127.0.0.1:0")
        assert "WebSocket" in error.value.cause or "websocket" in error.value.cause
        await ctx.shutdown()

    run(refused())


def test_a_tls_endpoint_with_no_tls_configured_is_refused():
    """A TLS transport with no configuration would be a TCP transport with a
    different name, so the library refuses it rather than dialling."""

    async def refused():
        ctx = weida_nng.Context()
        socket = weida_nng.ReqSocket(ctx)
        with pytest.raises(weida_nng.EINVAL) as error:
            await socket.dial("tls+tcp://127.0.0.1:9")
        assert "tls" in error.value.cause.lower()
        with pytest.raises(weida_nng.EINVAL):
            await socket.listen("tls+tcp://127.0.0.1:0")
        await ctx.shutdown()

    run(refused())


def test_a_url_past_nng_maxaddrlen_is_refused_before_it_is_parsed():
    async def refused():
        ctx = weida_nng.Context()
        socket = weida_nng.PullSocket(ctx)
        long_name = "inproc://" + "n" * weida_nng.NNG_MAXADDRLEN
        with pytest.raises(weida_nng.EADDRINVAL) as error:
            await socket.listen(long_name)
        assert str(weida_nng.NNG_MAXADDRLEN) in error.value.cause
        await ctx.shutdown()

    run(refused())


def test_recvmaxsz_is_settable_per_socket_and_bounds_a_peers_declaration():
    async def bounded():
        ctx = weida_nng.Context()
        options = weida_nng.SocketOptions(recv_max_size=64, recv_timeout=1.0)
        assert options.recv_max_size == 64
        puller = weida_nng.PullSocket(ctx, options)
        url = await puller.listen("tcp://127.0.0.1:0")

        pusher = weida_nng.PushSocket(ctx, weida_nng.SocketOptions())
        await pusher.dial(url)
        await pusher.send(b"x" * 128)

        # The oversize message is refused from its declared length and the
        # connection ends; nothing arrives.
        with pytest.raises(weida_nng.ETIMEDOUT):
            await puller.recv()

        await ctx.shutdown()

    run(bounded())


def test_a_wrong_protocol_pairing_is_refused_by_the_dial():
    async def refused():
        ctx = weida_nng.Context()
        pull = weida_nng.PullSocket(ctx)
        url = await pull.listen("tcp://127.0.0.1:0")
        other = weida_nng.PullSocket(ctx)
        with pytest.raises(weida_nng.EPROTO):
            await other.dial(url)
        await ctx.shutdown()

    run(refused())


def test_nothing_listening_is_a_refused_connection():
    async def refused():
        ctx = weida_nng.Context()
        listener = weida_nng.PullSocket(ctx)
        url = await listener.listen("tcp://127.0.0.1:0")
        listener.close()
        await ctx.shutdown()

        ctx = weida_nng.Context()
        dialer = weida_nng.PushSocket(ctx)
        with pytest.raises(weida_nng.ECONNREFUSED):
            await dialer.dial(url)
        await ctx.shutdown()

    run(refused())


def test_a_second_listener_on_one_address_is_in_use():
    async def refused():
        ctx = weida_nng.Context()
        first = weida_nng.PullSocket(ctx)
        url = await first.listen("tcp://127.0.0.1:0")
        second = weida_nng.PullSocket(ctx)
        with pytest.raises(weida_nng.EADDRINUSE):
            await second.listen(url)
        await ctx.shutdown()

    run(refused())
