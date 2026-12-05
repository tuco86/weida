"""How things end: a context's shutdown and the sockets it reports, a handle
dropped under a wait, a socket's name and its repr, and the objects that outlive
the one they were made from."""

import asyncio
import threading

import pytest

import waits
import weida_nng
from weida_nng import sync


def test_a_shutdown_reports_the_sockets_still_open_and_refuses_new_ones(run):
    async def scenario():
        ctx = weida_nng.Context(close_budget=0.05)
        held = weida_nng.PullSocket(ctx)
        assert ctx.socket_count == 1 and ctx.closed is False

        assert await ctx.shutdown() == 1, "the open socket outlived the budget"
        assert ctx.closed is True
        assert await ctx.shutdown() == 1, "a second shutdown is the same answer"
        with pytest.raises(weida_nng.ECLOSED):
            weida_nng.PushSocket(ctx)
        assert repr(ctx).startswith("<weida_nng.Context closed")
        assert held.protocol == "pull", "the socket made before is still an object"

    run(scenario())


def test_a_shutdown_with_every_socket_dropped_reports_none(run):
    async def scenario():
        ctx = weida_nng.Context()
        socket = weida_nng.PullSocket(ctx)
        socket.drop()
        assert ctx.socket_count == 0
        assert await ctx.shutdown() == 0

    run(scenario())


def test_the_blocking_shutdown_is_the_same_answer():
    context = sync.Context(close_budget=0.05)
    held = sync.PullSocket(context)
    assert context.shutdown() == 1
    assert context.shutdown() == 1
    assert held.protocol == "pull"


def test_a_context_dropped_first_does_not_end_the_sockets_made_from_it(run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.RepSocket(ctx)
        client = weida_nng.ReqSocket(ctx)
        url = await server.listen("tcp://127.0.0.1:0")
        await client.dial(url)
        ctx.drop = None
        del ctx
        await client.send(b"still here")
        assert await server.recv() == b"still here"

    run(scenario())


def test_a_closed_socket_says_so_on_every_call_that_waits(run):
    async def scenario():
        ctx = weida_nng.Context()
        socket = weida_nng.Pair0Socket(ctx)
        socket.close()
        with pytest.raises(weida_nng.ECLOSED):
            await socket.recv()
        with pytest.raises(weida_nng.ECLOSED):
            await socket.send(b"to nobody")
        await ctx.shutdown()

    run(scenario())


def test_a_dropped_handle_is_closed_and_not_undefined():
    context = sync.Context()
    socket = sync.PullSocket(context)
    socket.drop()
    with pytest.raises(weida_nng.Closed):
        socket.pipe_count
    with pytest.raises(weida_nng.Closed):
        socket.recv()
    socket.drop()  # idempotent


def test_a_drop_ends_the_wait_of_a_blocked_thread_with_closed():
    context = sync.Context()
    socket = sync.PullSocket(context)
    outcome = []

    def receive():
        try:
            socket.recv()
        except BaseException as ended:  # noqa: BLE001 - what the thread was ended with
            outcome.append(ended)

    thread = threading.Thread(target=receive)
    thread.start()
    # Dropped before or while the thread waits, the receive ends the same way;
    # the pause is for the second, which is the case worth the test.
    threading.Event().wait(0.2)
    socket.drop()
    waits.join(thread, "the blocked receive to end")
    assert len(outcome) == 1 and isinstance(outcome[0], weida_nng.Closed), outcome


def test_the_protocol_names_and_reprs(run):
    async def scenario():
        ctx = weida_nng.Context()
        names = {
            "ReqSocket": "req",
            "RepSocket": "rep",
            "PushSocket": "push",
            "PullSocket": "pull",
            "PubSocket": "pub",
            "SubSocket": "sub",
            "Pair0Socket": "pair0",
            "Pair1Socket": "pair1",
            "SurveyorSocket": "surveyor",
            "RespondentSocket": "respondent",
            "BusSocket": "bus",
        }
        for class_name, protocol in names.items():
            socket = getattr(weida_nng, class_name)(ctx)
            assert socket.protocol == protocol
            assert repr(socket) == f"<weida_nng.{class_name} {protocol} pipes=0>"
            socket.close()
        await ctx.shutdown()

    run(scenario())


def test_a_context_object_is_named_and_counted(run):
    async def scenario():
        ctx = weida_nng.Context()
        client = weida_nng.ReqSocket(ctx)
        first, second = client.context(), client.context()
        assert repr(first) == f"<weida_nng.ReqContext id={first.id}>"
        assert first.id != second.id
        replying = weida_nng.RepSocket(ctx).context()
        assert isinstance(replying, weida_nng.ReplyContext)
        survey = weida_nng.SurveyorSocket(ctx).context()
        assert isinstance(survey, weida_nng.SurveyContext)
        responding = weida_nng.RespondentSocket(ctx).context()
        assert isinstance(responding, weida_nng.ReplyContext)
        await ctx.shutdown()

    run(scenario())


def test_the_counters_the_library_keeps_are_attributes_and_start_at_zero():
    context = sync.Context()
    for surface in (weida_nng, sync):
        for socket_class, counter in (
            ("RepSocket", "dropped"),
            ("RespondentSocket", "dropped"),
            ("SurveyorSocket", "discarded_late"),
            ("Pair1Socket", "dropped_over_ttl"),
            ("SubSocket", "discarded"),
        ):
            socket = getattr(surface, socket_class)(context)
            assert getattr(socket, counter) == 0, (socket_class, counter)
            socket.close()
    context.shutdown()


def test_a_cancelled_receive_on_a_context_leaves_it_usable(run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.RepSocket(ctx)
        client = weida_nng.ReqSocket(ctx)
        url = await server.listen("tcp://127.0.0.1:0")
        await client.dial(url)

        receiving = server.context()
        waiting = asyncio.ensure_future(receiving.recv())
        await asyncio.sleep(0.05)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting

        asking = client.context()
        await asking.send(b"after the cancel")
        assert await receiving.recv() == b"after the cancel"
        await receiving.send(b"answered")
        assert await asking.recv() == b"answered"
        await ctx.shutdown()

    run(scenario())
