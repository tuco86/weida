"""What the server refuses after the call returned: the connection's refusals,
the refusal that ends a subscription, and what a full queue drops.

Publishing succeeds when the operation was queued for the driver, and nothing
more, so an `-ERR` that leaves the connection alone arrives later and
elsewhere: on a reader made by `refusals()`, and on the subscription it ended.
"""

import pytest

import weida_nats
from weida_nats import sync

PUBLISH_DENIED = b"-ERR 'Permissions Violation for Publish to \"secret.x\"'\r\n"
SUBSCRIBE_DENIED = b"-ERR 'Permissions Violation for Subscription to \"secret.>\" (sid \"1\")'\r\n"


def test_a_refused_publish_arrives_on_the_reader(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        assert refusals.try_next() is None
        await nats.publish("secret.x", b"nope")
        server.send(PUBLISH_DENIED)
        refusal = await refusals.next()
        assert refusal.kind is weida_nats.RefusalKind.PERMISSION_VIOLATION
        assert refusal.subject == "secret.x"
        assert refusal.reason.startswith("Permissions Violation for Publish")
        assert "secret.x" in repr(refusal)
        # The connection is alone in the clear: nothing ended.
        assert nats.state().is_usable
        await nats.close()

    run(scenario())


def test_an_invalid_subject_names_no_subject(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        server.send(b"-ERR 'Invalid Subject'\r\n")
        refusal = await refusals.next()
        assert refusal.kind is weida_nats.RefusalKind.INVALID_SUBJECT
        assert refusal.subject is None
        await nats.close()

    run(scenario())


def test_the_subscription_limit_is_its_own_kind(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        server.send(b"-ERR 'Maximum Subscriptions Exceeded'\r\n")
        assert (await refusals.next()).kind is weida_nats.RefusalKind.SUBSCRIPTION_LIMIT
        await nats.close()

    run(scenario())


def test_the_reader_is_an_async_iterator_that_ends_with_the_connection(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        server.send(PUBLISH_DENIED)
        seen = []
        async for refusal in refusals:
            seen.append(refusal.kind)
            await nats.close()
        assert seen == [weida_nats.RefusalKind.PERMISSION_VIOLATION]

    run(scenario())


def test_a_refusal_that_ends_a_subscription_is_on_the_subscription(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        secret = await nats.subscribe("secret.>")
        assert secret.sid() == 1
        assert secret.refusal() is None
        server.send(SUBSCRIBE_DENIED)

        # The subscription ended, and says why.
        assert await secret.next() is None
        refusal = secret.refusal()
        assert refusal.kind is weida_nats.RefusalKind.PERMISSION_VIOLATION
        assert refusal.subject == "secret.>"
        # The connection's reader saw it too.
        assert (await refusals.next()).subject == "secret.>"
        await nats.close()

    run(scenario())


def test_a_reader_that_falls_behind_counts_what_it_lost(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port, refusal_queue=1)
        refusals = nats.refusals()
        assert refusals.lost() == 0
        for _ in range(3):
            server.send(PUBLISH_DENIED)
        await nats.flush()
        assert (await refusals.next()).subject == "secret.x"
        assert refusals.lost() == 2
        await nats.close()

    run(scenario())


def test_a_full_queue_drops_a_copy_and_counts_it(server, run):
    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port, subscription_queue=1)
        orders = await nats.subscribe("orders.>")
        assert orders.dropped() == 0
        for index in range(3):
            server.send_msg("orders.a", orders.sid(), str(index).encode())
        await nats.flush()
        # Core NATS is at-most-once: the first copy fit, the others are gone.
        assert orders.dropped() == 2
        assert (await orders.next()).payload == b"0"
        assert orders.try_next() is None
        await nats.close()

    run(scenario())


class TestTheSynchronousSurface:
    def test_the_reader_blocks_for_a_window(self, server):
        nats = sync.connect("127.0.0.1", server.port)
        refusals = nats.refusals()
        assert refusals.try_next() is None
        with pytest.raises(weida_nats.RequestTimeout):
            refusals.next(0.1)
        server.send(PUBLISH_DENIED)
        assert refusals.next(10.0).subject == "secret.x"
        nats.close()
        assert refusals.next(10.0) is None

    def test_a_bad_window_is_refused_where_it_was_given(self, server):
        nats = sync.connect("127.0.0.1", server.port)
        with pytest.raises(weida_nats.Configuration):
            nats.refusals().next(-1.0)
        nats.close()

    def test_a_subscription_ended_by_a_refusal_says_so(self, server):
        nats = sync.connect("127.0.0.1", server.port)
        secret = nats.subscribe("secret.>")
        server.send(SUBSCRIBE_DENIED)
        assert secret.next_msg(10.0) is None
        assert secret.refusal().kind is weida_nats.RefusalKind.PERMISSION_VIOLATION
        nats.close()
