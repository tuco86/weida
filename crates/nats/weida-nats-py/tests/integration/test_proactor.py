"""The waits of a loop that cannot watch a descriptor.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op
is dropped when its task is cancelled (which ends the thread's wait), the
receives are waited in short slices a cancel ends within one, and a serving
signer runs the blocking serving loop on the thread and hands coroutines back
to the loop. These tests force that path on any platform, by making
`proactor` answer yes, and run the round trips of the normal one over it.
"""

import asyncio

import pytest

import scripted
import weida_nats
from weida_nats import _nonce, _stream, _wait


@pytest.fixture(autouse=True)
def proactor(monkeypatch):
    for module in (_wait, _stream, _nonce):
        monkeypatch.setattr(module, "proactor", lambda loop: True)


def test_a_round_trip_runs_without_a_descriptor(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        orders = await nats.subscribe("orders.>")
        await nats.publish("orders.created", b"over a thread")
        assert (await orders.next()).payload == b"over a thread"
        server.respond_to("service.echo", b"pong")
        assert (await nats.request("service.echo", b"ping", 3600.0)).payload == b"pong"
        with pytest.raises(weida_nats.NoResponders):
            await nats.request("nobody.listening", b"?", 3600.0)
        await orders.unsubscribe()
        assert await orders.next() is None
        await nats.close()

    run(scenario())


def test_a_receive_that_times_out_loses_nothing(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        orders = await nats.subscribe("orders.created")
        for _ in range(3):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(orders.next(), timeout=0.15)
        await nats.publish("orders.created", b"after the timeouts")
        assert (await orders.next()).payload == b"after the timeouts"
        await nats.close()

    run(scenario())


def test_a_cancelled_request_leaves_the_connection_usable(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        listening = await nats.subscribe("service.slow")
        task = asyncio.ensure_future(nats.request("service.slow", b"x", 3600.0))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await nats.flush()
        await nats.publish("service.slow", b"y")
        assert (await listening.next()).payload == b"x"
        await nats.close()

    run(scenario())


def test_the_signer_is_served_from_the_thread(run):
    server = scripted.Server.start(info=dict(scripted.FULL_INFO, auth_required=True, nonce="bm9uY2U"))
    seen = []

    async def sign(nonce):
        await asyncio.sleep(0)
        seen.append(nonce)
        return ("SIGNATURE", "UPUBLICKEY")

    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port, nkey_signer=sign)
        await nats.close()

    try:
        run(scenario())
    finally:
        server.stop()
    assert seen == [b"bm9uY2U"]
    assert server.connect["sig"] == "SIGNATURE"
