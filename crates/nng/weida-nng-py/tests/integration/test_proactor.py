"""The waits of a loop that cannot watch a descriptor.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op is
dropped when its task is cancelled (which ends the thread's wait), and the
pipe-event queue is waited in short slices a cancel ends within one. These tests
force that path on any platform, by making `proactor` answer yes, and run the
round trips of the normal one over it.
"""

import asyncio

import pytest

import weida_nng
from weida_nng import _pipes, _wait


@pytest.fixture(autouse=True)
def proactor(monkeypatch):
    for module in (_wait, _pipes):
        monkeypatch.setattr(module, "proactor", lambda loop: True)


def test_a_request_and_its_reply_run_without_a_descriptor(run):
    async def scenario():
        ctx = weida_nng.Context(worker_threads=1)
        server = weida_nng.RepSocket(ctx)
        client = weida_nng.ReqSocket(ctx)
        url = await server.listen("tcp://127.0.0.1:0")
        await client.dial(url)
        await client.send(b"over a thread")
        assert await server.recv() == b"over a thread"
        await server.send(b"and back")
        assert await client.recv() == b"and back"
        await ctx.shutdown()

    run(scenario())


def test_a_receive_that_times_out_loses_nothing(run):
    async def scenario():
        ctx = weida_nng.Context(worker_threads=1)
        puller = weida_nng.PullSocket(ctx)
        pusher = weida_nng.PushSocket(ctx)
        await pusher.dial(await puller.listen("tcp://127.0.0.1:0"))
        for _ in range(3):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(puller.recv(), timeout=0.15)
        await pusher.send(b"after the timeouts")
        assert await puller.recv() == b"after the timeouts"
        await ctx.shutdown()

    run(scenario())


def test_a_cancelled_send_leaves_the_socket_usable(run):
    async def scenario():
        ctx = weida_nng.Context(worker_threads=1)
        alone = weida_nng.PushSocket(ctx)
        task = asyncio.ensure_future(alone.send(b"nowhere to go"))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        puller = weida_nng.PullSocket(ctx)
        await alone.dial(await puller.listen("tcp://127.0.0.1:0"))
        await alone.send(b"now there is a peer")
        assert await puller.recv() == b"now there is a peer"
        await ctx.shutdown()

    run(scenario())


def test_the_pipe_events_are_waited_in_slices(run):
    async def scenario():
        ctx = weida_nng.Context(worker_threads=1)
        server = weida_nng.PullSocket(ctx)
        client = weida_nng.PushSocket(ctx)
        events = server.pipe_events()
        url = await server.listen("tcp://127.0.0.1:0")

        waiting = asyncio.ensure_future(events.next_event())
        await asyncio.sleep(0.05)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting

        dialling = asyncio.ensure_future(client.dial(url))
        event = await events.next_event()
        assert event.kind == "add_pre"
        event.accept()
        await dialling
        events.close()
        await ctx.shutdown()

    run(scenario())
