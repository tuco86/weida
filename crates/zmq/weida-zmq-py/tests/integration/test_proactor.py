"""The waits of a loop that cannot watch a descriptor.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op
is dropped when its task is cancelled (which ends the thread's wait), and a
receive is waited in short slices a cancel ends within one. These tests force
that path on any platform, by making `proactor` answer yes, and run the round
trips of the normal one over it.
"""

import asyncio

import pytest

import waits
import weida_zmq
from weida_zmq import _wait
from weida_zmq import asyncio as surface


@pytest.fixture(autouse=True)
def proactor(monkeypatch):
    for module in (_wait, surface):
        monkeypatch.setattr(module, "proactor", lambda loop: True)


def run(coroutine):
    return waits.run(coroutine, 10.0)


def test_a_round_trip_runs_without_a_descriptor():
    async def scenario():
        context = weida_zmq.Context()
        server = weida_zmq.RepSocket(context)
        client = weida_zmq.ReqSocket(context)
        await client.connect(await server.bind("tcp://127.0.0.1:0"))
        await client.send(b"over a thread")
        assert await server.recv() == [b"over a thread"]
        assert (await server.send(b"back")).queued
        assert await client.recv() == [b"back"]

    run(scenario())


def test_a_receive_that_times_out_loses_nothing():
    async def scenario():
        context = weida_zmq.Context()
        sink = weida_zmq.PullSocket(context)
        source = weida_zmq.PushSocket(context)
        await source.connect(await sink.bind("inproc://proactor-timeouts"))
        for _ in range(3):
            with pytest.raises(weida_zmq.EAGAIN):
                await sink.recv(timeout=0.15)
        await source.send(b"after the timeouts")
        assert await sink.recv() == [b"after the timeouts"]

    run(scenario())


def test_a_cancelled_receive_leaves_the_socket_usable():
    async def scenario():
        context = weida_zmq.Context()
        sink = weida_zmq.PullSocket(context)
        source = weida_zmq.PushSocket(context)
        await source.connect(await sink.bind("inproc://proactor-cancel"))
        task = asyncio.ensure_future(sink.recv())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await source.send(b"one")
        await source.send(b"two")
        assert await sink.recv() == [b"one"]
        assert await sink.recv() == [b"two"]

    run(scenario())


def test_a_cancelled_send_is_not_sent():
    async def scenario():
        context = weida_zmq.Context()
        source = weida_zmq.PushSocket(context)
        await source.bind("inproc://proactor-send")  # no worker yet: nowhere to send
        task = asyncio.ensure_future(source.send(b"never sent"))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        sink = weida_zmq.PullSocket(context)
        await sink.connect("inproc://proactor-send")
        await source.send(b"sent")
        assert await sink.recv() == [b"sent"]
        with pytest.raises(weida_zmq.EAGAIN):
            sink.recv_nowait()

    run(scenario())


def test_the_monitor_ends_with_its_socket():
    async def scenario():
        context = weida_zmq.Context()
        socket = weida_zmq.PullSocket(context)
        events = await socket.monitor()
        await socket.bind("inproc://proactor-monitor")
        socket.drop()
        assert [event.name async for event in events]

    run(scenario())
