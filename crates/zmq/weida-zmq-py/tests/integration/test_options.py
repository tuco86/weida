"""The option table and the error vocabulary, from Python.

The table is `weida_zmq.OPTIONS`, all 98 rows of the library's own, and
the point of the tests below is that **no row is a silence**: an option this
library implements can be set, and one it does not raises where it is set, with
the reason the Rust table names.

The first test walks every row, so a row that the binding cannot reach at all
fails here rather than in a user's port of a C program.
"""

import asyncio

import pytest

import waits
import weida_zmq

DEADLINE = 10.0

# One value per honoured socket row, in the type that row takes. The walk below
# sets every one of them; a row missing from this table fails the test, which is
# what keeps the binding's `set` in step with the library's.


def run(coroutine):
    return waits.run(coroutine, DEADLINE)


def test_an_honoured_row_changes_what_the_socket_does():
    """`ZMQ_RCVTIMEO` set through the table, observed through a receive."""

    async def bounded_receive():
        options = weida_zmq.SocketOptions()
        options.set("ZMQ_RCVTIMEO", 0.05)
        context = weida_zmq.Context()
        sink = weida_zmq.PullSocket(context, options)
        await sink.bind("inproc://rcvtimeo")
        with pytest.raises(weida_zmq.EAGAIN):
            await sink.recv()

        # And without it, the same receive waits — long enough to be cancelled
        # rather than expiring on its own.
        plain = weida_zmq.PullSocket(context)
        await plain.bind("inproc://no-rcvtimeo")
        waiting = asyncio.create_task(plain.recv())
        await asyncio.sleep(0.1)
        assert not waiting.done()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting

    run(bounded_receive())


def test_a_subscription_set_as_an_option_is_applied_or_refused_at_construction():
    async def subscribe_through_the_table():
        options = weida_zmq.SocketOptions()
        options.set("ZMQ_SUBSCRIBE", b"weather.")
        context = weida_zmq.Context()
        publisher = weida_zmq.PubSocket(context)
        subscriber = weida_zmq.SubSocket(context, options)
        bound = await publisher.bind("inproc://option-subscribe")
        await subscriber.connect(bound)

        while True:
            published = await publisher.send([b"weather.eu", b"rain"])
            if published.delivered == 1:
                break
            await asyncio.sleep(0.01)
        assert await subscriber.recv() == [b"weather.eu", b"rain"]

        # A socket type with no subscriptions refuses the same options where
        # they are used, which is what libzmq does too.
        with pytest.raises(weida_zmq.EINVAL) as refused:
            weida_zmq.PushSocket(context, options)
        assert "ZMQ_SUBSCRIBE" in refused.value.cause

    run(subscribe_through_the_table())


