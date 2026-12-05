"""One dialler or listener with options of its own: the receive limit of that
endpoint, "set before endpoint creation, ideally per listener"."""

import pytest

import weida_nng
from weida_nng import sync


def test_a_listener_with_a_receive_limit_of_its_own_ends_a_connection_that_exceeds_it(run):
    async def scenario():
        ctx = weida_nng.Context()
        # The socket allows a megabyte; this listener allows 64 bytes.
        puller = weida_nng.PullSocket(ctx, weida_nng.SocketOptions(recv_timeout=1.0))
        strict = await puller.listen("tcp://127.0.0.1:0", weida_nng.EndpointOptions(recv_max_size=64))

        pusher = weida_nng.PushSocket(ctx)
        await pusher.dial(strict)
        await pusher.send(b"x" * 128)
        with pytest.raises(weida_nng.ETIMEDOUT):
            await puller.recv()

        # Another listener of the same socket has the socket's limit.
        open_url = await puller.listen("tcp://127.0.0.1:0")
        other = weida_nng.PushSocket(ctx)
        await other.dial(open_url)
        await other.send(b"y" * 128)
        assert await puller.recv() == b"y" * 128
        await ctx.shutdown()

    run(scenario())


def test_an_unlimited_endpoint_is_zero_and_options_are_checked_by_type(run):
    async def scenario():
        ctx = weida_nng.Context()
        puller = weida_nng.PullSocket(ctx, weida_nng.SocketOptions(recv_max_size=16, recv_timeout=1.0))
        url = await puller.listen("tcp://127.0.0.1:0", weida_nng.EndpointOptions(recv_max_size=0))
        pusher = weida_nng.PushSocket(ctx)
        await pusher.dial(url)
        await pusher.send(b"z" * 4096)
        assert await puller.recv() == b"z" * 4096

        with pytest.raises(TypeError, match="EndpointOptions"):
            await pusher.dial(url, {"recv_max_size": 1})
        await ctx.shutdown()

    run(scenario())


def test_the_blocking_surface_takes_endpoint_options_too():
    context = sync.Context()
    puller = sync.PullSocket(context, weida_nng.SocketOptions(recv_timeout=1.0))
    url = puller.listen("tcp://127.0.0.1:0", weida_nng.EndpointOptions(recv_max_size=8))
    pusher = sync.PushSocket(context)
    pusher.dial(url)
    pusher.send(b"too long for this listener")
    with pytest.raises(weida_nng.ETIMEDOUT):
        puller.recv()
    context.shutdown()
