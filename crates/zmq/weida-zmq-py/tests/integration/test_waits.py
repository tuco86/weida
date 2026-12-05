"""What a wait on the C ABI promises a caller of this package: what one
coroutine does while another waits on the same socket, and what a send that
is given up on leaves behind."""

import asyncio
import threading
import time

import pytest

import waits
import weida_zmq
from weida_zmq import sync


def run(coroutine):
    return waits.run(coroutine, 10.0)


def test_a_parked_receive_does_not_stop_connect_or_subscribe_on_the_same_socket():
    """The C layer cancels a receive that waits for any other plain call on
    the socket and the next try resumes it, so a coroutine may park in
    `recv` and another may `connect` or `subscribe`."""

    async def scenario():
        context = weida_zmq.Context()
        publisher = weida_zmq.PubSocket(context)
        endpoint = await publisher.bind("inproc://parked-then-connected")
        subscriber = weida_zmq.SubSocket(context)
        parked = asyncio.ensure_future(subscriber.recv())
        await asyncio.sleep(0.05)
        assert not parked.done()
        await subscriber.subscribe(b"weather.")
        await subscriber.connect(endpoint)
        while True:
            published = await publisher.send([b"weather.eu", b"rain"])
            if published.delivered == 1:
                break
            await asyncio.sleep(0.01)
        assert await waits.within("the parked receive", parked, 10.0) == [b"weather.eu", b"rain"]

    run(scenario())


def test_a_send_is_not_held_up_by_a_receive_parked_on_the_same_object():
    """On the asyncio surface a receive is polled and not held, so the
    DEALER that waits for its answer can still send its next request; the
    previous binding made the send queue behind the receive, and `split()` was
    the way round it (it still is where a *blocking* receive of another
    thread is the one that waits)."""

    async def scenario():
        context = weida_zmq.Context()
        router = weida_zmq.RouterSocket(context)
        endpoint = await router.bind("inproc://not-held-up")
        dealer = weida_zmq.DealerSocket(context)
        await dealer.connect(endpoint)

        parked = asyncio.ensure_future(dealer.recv())
        await asyncio.sleep(0.05)
        assert not parked.done()
        await dealer.send(b"ask")
        request = await router.recv()
        assert request[1:] == [b"ask"]
        await router.send([request[0], b"answer"])
        assert await waits.within("the parked receive", parked, 10.0) == [b"answer"]

    run(scenario())


def test_a_send_from_another_thread_goes_through_a_blocking_receive():
    """A thread parked in `recv` re-arms its receive every 50 ms slice; the
    library gives the socket to the call that waits for it first, so the send
    of a second thread gets through and the reply reaches the parked receive."""
    for round_ in range(5):
        context = sync.Context()
        router = sync.RouterSocket(context)
        endpoint = router.bind(f"inproc://behind-a-receive-{round_}")
        dealer = sync.DealerSocket(context)
        dealer.connect(endpoint)

        outcome = {}

        def park():
            try:
                outcome["received"] = dealer.recv()
            except weida_zmq.ZmqError as ended:
                outcome["error"] = ended

        thread = threading.Thread(target=park, daemon=True)
        thread.start()
        try:
            # The receive is in its wait once the clock says so.
            time.sleep(0.2)
            dealer.send(b"ask")
            request = router.recv()
            assert request[1:] == [b"ask"]
            router.send([request[0], b"answer"])
            waits.join(thread, "the parked receive", 10.0)
            assert outcome.get("received") == [b"answer"], outcome
        finally:
            dealer.close()


def test_a_timeout_on_a_send_that_has_no_room_is_eagain_and_the_message_is_still_the_callers():
    async def scenario():
        context = weida_zmq.Context()
        source = weida_zmq.PushSocket(context)
        await source.bind("inproc://no-room")
        message = weida_zmq.Multipart(b"mine")
        with pytest.raises(weida_zmq.EAGAIN):
            await source.send(message, timeout=0.05)
        assert message == [b"mine"]

    run(scenario())


def test_a_send_that_waited_zmq_sndtimeo_is_the_librarys_eagain():
    async def scenario():
        options = weida_zmq.SocketOptions()
        options.set("ZMQ_SNDTIMEO", 0.05)
        context = weida_zmq.Context()
        source = weida_zmq.PushSocket(context, options)
        await source.bind("inproc://sndtimeo")
        with pytest.raises(weida_zmq.EAGAIN) as expired:
            await source.send(b"nowhere")
        assert not expired.value.expired, "the library's own EAGAIN, not the caller giving up"

    run(scenario())


def test_the_two_surfaces_report_the_same_eagain_for_a_receive():
    async def asynchronous():
        context = weida_zmq.Context()
        sink = weida_zmq.PullSocket(context)
        await sink.bind("inproc://both-eagain")
        with pytest.raises(weida_zmq.EAGAIN) as caller:
            await sink.recv(timeout=0.05)
        assert caller.value.expired

    run(asynchronous())

    blocking = sync.PullSocket(sync.Context())
    blocking.bind("inproc://both-eagain-sync")
    with pytest.raises(weida_zmq.EAGAIN) as caller:
        blocking.recv(timeout=0.05)
    assert caller.value.expired


def test_a_thread_per_socket_is_two_threads():
    """One thread receives while another sends on a socket of its own, each
    with the GIL released while it waits."""
    context = sync.Context(worker_threads=2)
    sink = sync.PullSocket(context)
    endpoint = sink.bind("tcp://127.0.0.1:0")
    source = sync.PushSocket(context)
    source.connect(endpoint)
    received = []

    def consume():
        for _ in range(100):
            received.append(sink.recv())

    thread = threading.Thread(target=consume)
    thread.start()
    for number in range(100):
        source.send(str(number).encode())
    waits.join(thread, "the consumer", 10.0)
    assert [bytes(message[0]) for message in received] == [str(n).encode() for n in range(100)]


def test_the_readiness_descriptor_wakes_a_selector_when_a_message_may_be_there():
    """`fileno()` is the library's readiness descriptor (R11), not pyzmq's
    edge-triggered `ZMQ_FD`: it is raised until a try finds nothing, and a
    wake may be stale, so the caller tries after every one."""
    import selectors

    context = sync.Context()
    sink = sync.PullSocket(context)
    endpoint = sink.bind("inproc://readiness")
    source = sync.PushSocket(context)
    source.connect(endpoint)
    selector = selectors.DefaultSelector()
    selector.register(sink.fileno(), selectors.EVENT_READ)
    source.send(b"ready")
    message = None
    while message is None:
        if selector.select(timeout=10.0):
            try:
                message = sink.recv_nowait()
            except weida_zmq.EAGAIN:
                pass
    assert message == [b"ready"]
    selector.close()
