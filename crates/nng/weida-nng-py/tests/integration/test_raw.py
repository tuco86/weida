"""Raw sockets and `device`: the protocol header is the application's, and a
forwarder is two raw sockets and one call.

A raw REP hands out the request with the tag stack the protocol put in front
of it (the request id, with its high bit set), and an answer is sent back with
that header on it, to the pipe the request came in on. That is what a broker
does, and `device` does it for two raw sockets of protocols that pair.
"""

import asyncio

import pytest

import waits
import weida_nng
from weida_nng import sync


def test_a_raw_rep_sees_the_request_id_a_cooked_req_put_in_front_of_the_body(run):
    async def scenario():
        ctx = weida_nng.Context()
        raw = weida_nng.RawSocket(ctx, "rep")
        client = weida_nng.ReqSocket(ctx)
        url = await raw.listen("tcp://127.0.0.1:0")
        await client.dial(url)

        await client.send(b"ping")
        pipe, request = await raw.recv()
        # A raw receive is the body exactly as it arrived: the request id, one
        # 32-bit word with its high bit set (the end of the tag stack), and the
        # payload behind it.
        assert len(request.body) == 4 + len(b"ping") and request.body.endswith(b"ping")
        assert request.body[0] & 0x80
        assert request.header == b""

        # The answer carries the id back, to the pipe the request came in on.
        await raw.send_to(pipe, weida_nng.Message(request.body[:4] + b"pong"))
        assert await client.recv() == b"pong"
        assert pipe in [info.id for info in raw.pipes()]
        await ctx.shutdown()

    run(scenario())


def test_a_raw_send_names_the_pipe_it_chose(run):
    async def scenario():
        ctx = weida_nng.Context()
        raw = weida_nng.RawSocket(ctx, "push")
        pull = weida_nng.PullSocket(ctx)
        url = await pull.listen("tcp://127.0.0.1:0")
        await raw.dial(url)
        chosen = await raw.send(weida_nng.Message(b"task"))
        assert chosen == raw.pipes()[0].id
        assert await pull.recv() == b"task"
        await ctx.shutdown()

    run(scenario())


def test_a_raw_pub_sends_to_every_pipe_or_all_but_one(run):
    async def scenario():
        ctx = weida_nng.Context()
        raw = weida_nng.RawSocket(ctx, "pub")
        url = await raw.listen("tcp://127.0.0.1:0")
        subscribers = [weida_nng.SubSocket(ctx, weida_nng.SocketOptions(subscribe=b"")) for _ in range(2)]
        for subscriber in subscribers:
            await subscriber.dial(url)
        while raw.pipe_count < 2:
            await asyncio.sleep(0.005)

        assert raw.send_to_all(weida_nng.Message(b"all")) == weida_nng.Broadcast(2, 0)
        first, second = raw.pipes()
        assert raw.send_to_all_excluding(first.id, weida_nng.Message(b"not the first")) == weida_nng.Broadcast(1, 0)
        for subscriber in subscribers:
            assert await subscriber.recv() == b"all"
        # Exactly one of the two got the second publication.
        arrived = []
        for subscriber in subscribers:
            try:
                arrived.append(subscriber.recv_nowait())
            except weida_nng.EAGAIN:
                pass
        await asyncio.sleep(0.05)
        for subscriber in subscribers:
            try:
                arrived.append(subscriber.recv_nowait())
            except weida_nng.EAGAIN:
                pass
        assert arrived == [b"not the first"]
        await ctx.shutdown()

    run(scenario())


def test_a_device_forwards_a_request_and_its_answer_between_two_raw_sockets(run):
    async def scenario():
        ctx = weida_nng.Context()
        front = weida_nng.RawSocket(ctx, "rep")
        back = weida_nng.RawSocket(ctx, "req")
        front_url = await front.listen("tcp://127.0.0.1:0")
        back_url = await back.listen("tcp://127.0.0.1:0")
        forwarding = asyncio.ensure_future(weida_nng.device(front, back))

        client = weida_nng.ReqSocket(ctx)
        worker = weida_nng.RepSocket(ctx)
        await client.dial(front_url)
        await worker.dial(back_url)
        while front.pipe_count == 0 or back.pipe_count == 0:
            await asyncio.sleep(0.005)

        await client.send(b"through the broker")
        assert await worker.recv() == b"through the broker"
        await worker.send(b"and back")
        assert await client.recv() == b"and back"

        front.close()
        forwarded, dropped = await forwarding
        assert forwarded >= 2 and dropped == 0
        await ctx.shutdown()

    run(scenario())


def test_a_device_refuses_protocols_that_do_not_pair(run):
    async def scenario():
        ctx = weida_nng.Context()
        first = weida_nng.RawSocket(ctx, "req")
        second = weida_nng.RawSocket(ctx, "req")
        with pytest.raises(weida_nng.ENOTSUP):
            await weida_nng.device(first, second)
        await ctx.shutdown()

    run(scenario())


def test_a_device_stops_when_its_task_is_cancelled(run):
    async def scenario():
        ctx = weida_nng.Context()
        front = weida_nng.RawSocket(ctx, "rep")
        back = weida_nng.RawSocket(ctx, "req")
        forwarding = asyncio.ensure_future(weida_nng.device(front, back))
        await asyncio.sleep(0.05)
        forwarding.cancel()
        with pytest.raises(asyncio.CancelledError):
            await forwarding
        front.close()
        back.close()
        await ctx.shutdown()

    run(scenario())


def test_a_raw_socket_is_made_of_a_protocol_the_library_has():
    context = sync.Context()
    with pytest.raises(ValueError, match="protocol"):
        sync.RawSocket(context, "no-such-protocol")
    with pytest.raises(ValueError, match="protocol"):
        sync.RawSocket(context, 12345)
    assert sync.RawSocket(context, weida_nng.PROTOCOLS["bus"]).protocol == "bus"


def test_a_raw_socket_takes_messages_and_not_bodies():
    context = sync.Context()
    raw = sync.RawSocket(context, "push")
    with pytest.raises(TypeError, match="message"):
        raw.send(b"a body")
    with pytest.raises(TypeError):
        sync.device(raw, sync.PullSocket(context))


def test_the_blocking_device_and_raw_sockets_do_the_same_job():
    context = sync.Context()
    options = weida_nng.SocketOptions(recv_timeout=10.0, send_timeout=10.0)
    front = sync.RawSocket(context, "rep", options)
    back = sync.RawSocket(context, "req", options)
    front_url = front.listen("tcp://127.0.0.1:0")
    back_url = back.listen("tcp://127.0.0.1:0")

    import threading

    outcome = []
    forwarding = threading.Thread(target=lambda: outcome.append(sync.device(front, back)))
    forwarding.start()

    client = sync.ReqSocket(context, options)
    worker = sync.RepSocket(context, options)
    client.dial(front_url)
    worker.dial(back_url)
    client.send(b"blocking broker")
    assert worker.recv() == b"blocking broker"
    worker.send(b"served")
    assert client.recv() == b"served"

    front.close()
    waits.join(forwarding, "the device to end when a socket closes")
    forwarded, dropped = outcome[0]
    assert forwarded >= 2 and dropped == 0
    context.shutdown()
