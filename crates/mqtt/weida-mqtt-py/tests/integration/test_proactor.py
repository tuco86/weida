"""The waits of a loop that cannot watch a descriptor.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op
is dropped when its task is cancelled (which ends the thread's wait), the
events are waited in short slices a cancel ends within one, and a
serving authenticator runs the blocking serving loop on the thread and hands
coroutines back to the loop. These tests force that path on any platform, by
making `_proactor` answer yes, and run the round trips of the normal one over
it.
"""

import asyncio

import pytest

import peer
import test_auth
import weida_mqtt
from weida_mqtt import _auth, _events, _wait


@pytest.fixture(autouse=True)
def proactor(monkeypatch):
    for module in (_wait, _events, _auth):
        monkeypatch.setattr(module, "_proactor", lambda loop: True)


def test_a_round_trip_runs_without_a_descriptor(broker, run, client_id):
    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        topic = f"w3py/proactor/{client_id}"
        options = weida_mqtt.ConnectOptions(client_id, keep_alive=30.0)
        client, events = await context.connect(broker, options)
        assert await client.subscribe([weida_mqtt.Subscription(topic, 1)]) == [1]
        done = await client.publish(weida_mqtt.Message(topic, b"over a thread", qos=2))
        assert done.kind == "complete"
        delivery = await events.__anext__()
        assert delivery.payload == b"over a thread"
        await client.disconnect()

    run(scenario())


def test_a_receive_that_times_out_loses_nothing(broker, run, client_id):
    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        topic = f"w3py/proactor-wait/{client_id}"
        client, events = await context.connect(
            broker, weida_mqtt.ConnectOptions(client_id, keep_alive=30.0)
        )
        await client.subscribe([weida_mqtt.Subscription(topic, 1)])
        for _ in range(3):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(events.__anext__(), timeout=0.15)
        await client.publish(weida_mqtt.Message(topic, b"after the timeouts", qos=1))
        assert (await events.__anext__()).payload == b"after the timeouts"
        await client.disconnect()

    run(scenario())


def test_a_cancelled_publish_leaves_the_client_usable(broker, run, client_id):
    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        client, _ = await context.connect(
            broker, weida_mqtt.ConnectOptions(client_id, keep_alive=30.0)
        )
        task = asyncio.ensure_future(
            client.publish(weida_mqtt.Message(f"w3py/proactor-cancel/{client_id}", b"x", qos=2))
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        done = await client.publish(weida_mqtt.Message(f"w3py/proactor-after/{client_id}", b"y", qos=1))
        assert done.kind == "acknowledged"
        await client.disconnect()

    run(scenario())


def test_the_authenticator_is_served_from_the_thread(run):
    log = []
    server = peer.Server(test_auth.authenticating(log))
    seen = []
    handler = test_auth.answers(seen)

    async def authenticator(request):
        await asyncio.sleep(0)
        return handler(request)

    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        client, _ = await context.connect(server.address, test_auth.options(), authenticator=authenticator)
        await client.disconnect()

    try:
        run(scenario())
    finally:
        server.close()
    assert seen == [("challenge", b"challenge-1"), ("finish", b"proof")]
