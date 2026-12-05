"""The waits of a loop that cannot watch a descriptor.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op
is dropped when its task is cancelled (which ends the thread's wait), and the
delivery stream is waited in short slices a cancel ends within one. These tests
force that path on any platform, by making `proactor` answer yes, and run the
round trips of the normal one over it.
"""

import asyncio

import pytest

import weida_amqp
from peer import ACCEPTED, data_section, with_peer
from waits import within


@pytest.fixture(autouse=True)
def proactor(monkeypatch):
    from weida_amqp import _events, _wait

    for module in (_wait, _events):
        monkeypatch.setattr(module, "proactor", lambda loop: True)


async def test_a_send_is_accepted_without_a_descriptor():
    async def script(peer):
        await peer.handshake()
        await peer.answer_begin()
        await peer.answer_attach(role_is_sender=False)
        await peer.grant_credit(1)
        assert b"an order" in await peer.read_transfer()
        await peer.settle(ACCEPTED)
        await peer.expect_close()

    server, port = await with_peer(script)
    async with server:
        connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
        session = await connection.begin()
        sender = await session.attach("orders", "sender", "/queues/orders")
        assert await within("the outcome", sender.send(b"an order")) == "accepted"
        await connection.close()


async def test_a_receive_that_times_out_loses_nothing():
    release = asyncio.Event()

    async def script(peer):
        await peer.handshake()
        await peer.answer_begin()
        await peer.answer_attach(role_is_sender=True)
        await peer.read_performative()  # the flow
        await release.wait()
        await peer.send_transfer(data_section(b"after the timeouts"), settled=True)
        await peer.expect_close()

    server, port = await with_peer(script)
    async with server:
        connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
        session = await connection.begin()
        receiver = await session.attach("invoices", "receiver", "/queues/invoices")
        await receiver.grant_credit(1)
        for _ in range(3):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(receiver.next_delivery(), timeout=0.15)
        release.set()
        delivery = await within("a delivery", receiver.next_delivery())
        assert delivery.body() == b"after the timeouts"
        await connection.close()


async def test_a_cancelled_connect_leaves_nothing_behind():
    async def script(peer):
        # Never answers: the connect is still waiting when it is cancelled,
        # and cancelling it must close the socket, which is what ends this.
        await peer.reader.read()

    server, port = await with_peer(script)
    async with server:
        task = asyncio.ensure_future(weida_amqp.connect("127.0.0.1", port, container_id="test"))
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
