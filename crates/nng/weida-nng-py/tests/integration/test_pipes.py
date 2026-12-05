"""Pipes: what a socket knows of its connections, and the pipe-event stream
that lets an application accept or reject one before it becomes a pipe.

The pipe-event stream is the library's `PipeCallback` with its answer given by
the application (`docs/c/nng.md`, "The pipe-event queue"): an `add_pre` event is
a question, and whoever iterates the stream answers it.
"""

import asyncio
import os
import sys
import threading

import pytest

import waits
import weida_nng
from weida_nng import sync


async def connected(ctx, first, second, url="tcp://127.0.0.1:0"):
    """`first` listening and `second` dialling, and the pipe on each."""
    bound = await first.listen(url)
    await second.dial(bound)
    while first.pipe_count == 0 or second.pipe_count == 0:
        await asyncio.sleep(0.005)
    return bound


def test_a_pipe_says_who_it_is_and_where_it_goes(run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.RepSocket(ctx)
        client = weida_nng.ReqSocket(ctx)
        url = await connected(ctx, server, client)

        (dialled,) = client.pipes()
        (accepted,) = server.pipes()
        assert dialled.role == "dial" and accepted.role == "listen"
        assert dialled.peer == "rep" and accepted.peer == "req"
        assert dialled.url == url
        assert dialled.remote_addr and accepted.remote_addr
        assert dialled.id != 0 and accepted.id != 0
        # A TCP pipe has no kernel credentials and no TLS.
        for pipe in (dialled, accepted):
            assert (pipe.uid, pipe.gid, pipe.pid) == (None, None, None)
            assert pipe.tls_verified is None and pipe.tls_alt_names == ()
        await ctx.shutdown()

    run(scenario())


@pytest.mark.skipif(sys.platform == "win32", reason="ipc:// credentials are what the kernel says on Unix")
def test_an_ipc_pipe_carries_the_peer_credentials_the_kernel_reported(run, tmp_path):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.PullSocket(ctx)
        client = weida_nng.PushSocket(ctx)
        await connected(ctx, server, client, f"ipc://{tmp_path}/credentials.sock")

        (accepted,) = server.pipes()
        assert accepted.uid == os.getuid()
        assert accepted.gid == os.getgid()
        # The process id is an observation, never what to authorize on, but on
        # Linux it is this process.
        if sys.platform.startswith("linux"):
            assert accepted.pid == os.getpid()
        await ctx.shutdown()

    run(scenario())


def test_the_pipes_of_a_socket_are_a_snapshot_in_id_order(run):
    async def scenario():
        ctx = weida_nng.Context()
        hub = weida_nng.BusSocket(ctx)
        url = await hub.listen("tcp://127.0.0.1:0")
        spokes = [weida_nng.BusSocket(ctx) for _ in range(3)]
        for spoke in spokes:
            await spoke.dial(url)
        while hub.pipe_count < 3:
            await asyncio.sleep(0.005)

        pipes = hub.pipes()
        assert len(pipes) == 3
        assert [pipe.id for pipe in pipes] == sorted(pipe.id for pipe in pipes)
        hub.close()
        assert hub.pipes() == ()
        await ctx.shutdown()

    run(scenario())


def test_an_add_pre_question_is_answered_and_the_pipe_is_told_of_afterwards(run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.PullSocket(ctx)
        client = weida_nng.PushSocket(ctx)
        events = server.pipe_events()
        url = await server.listen("tcp://127.0.0.1:0")

        seen = []

        async def gate():
            async for event in events:
                seen.append((event.kind, event.pipe.role, event.pipe.peer))
                if event.kind == "add_pre":
                    assert event.pipe.peer == "push"
                    event.accept()

        watching = asyncio.ensure_future(gate())
        await client.dial(url)
        await client.send(b"admitted")
        assert await server.recv() == b"admitted"
        client.close()
        while ("rem_post", "listen", "push") not in seen:
            await asyncio.sleep(0.005)

        assert seen == [("add_pre", "listen", "push"), ("add_post", "listen", "push"), ("rem_post", "listen", "push")]
        events.close()
        await watching
        await ctx.shutdown()

    run(scenario())


def test_a_rejected_pipe_never_becomes_one_and_the_dial_says_why(run):
    async def scenario():
        ctx = weida_nng.Context()
        gated = weida_nng.PushSocket(ctx)
        server = weida_nng.PullSocket(ctx)
        url = await server.listen("tcp://127.0.0.1:0")
        events = gated.pipe_events()

        async def gate():
            async for event in events:
                if event.kind == "add_pre":
                    event.reject("this peer is not on the list")

        watching = asyncio.ensure_future(gate())
        with pytest.raises(weida_nng.EPEERAUTH) as refused:
            await gated.dial(url)
        assert "this peer is not on the list" in refused.value.cause
        assert gated.pipe_count == 0
        events.close()
        await watching
        await ctx.shutdown()

    run(scenario())


def test_a_question_nobody_answers_rejects_the_pipe_when_its_bound_runs_out(run):
    async def scenario():
        ctx = weida_nng.Context()
        gated = weida_nng.PushSocket(ctx)
        server = weida_nng.PullSocket(ctx)
        url = await server.listen("tcp://127.0.0.1:0")
        events = gated.pipe_events(bound=0.1)
        with pytest.raises(weida_nng.EPEERAUTH):
            await gated.dial(url)
        assert gated.pipe_count == 0
        assert events.dropped == 0
        await ctx.shutdown()

    run(scenario())


def test_an_event_answers_once(run):
    async def scenario():
        ctx = weida_nng.Context()
        server = weida_nng.PullSocket(ctx)
        client = weida_nng.PushSocket(ctx)
        events = server.pipe_events()
        url = await server.listen("tcp://127.0.0.1:0")
        dialling = asyncio.ensure_future(client.dial(url))
        event = await events.next_event()
        assert event.kind == "add_pre" and not event.answered
        event.accept()
        assert event.answered
        with pytest.raises(weida_nng.Closed):
            event.accept()
        with pytest.raises(weida_nng.Closed):
            event.reject("too late")
        await dialling
        told = await events.next_event()
        assert told.kind == "add_post" and told.answered
        with pytest.raises(weida_nng.Closed):
            told.accept()
        events.close()
        await ctx.shutdown()

    run(scenario())


def test_a_socket_has_one_gate_until_it_is_closed(run):
    async def scenario():
        ctx = weida_nng.Context()
        socket = weida_nng.PullSocket(ctx)
        events = socket.pipe_events()
        with pytest.raises(weida_nng.ESTATE):
            socket.pipe_events()
        events.close()
        again = socket.pipe_events()
        again.close()
        await ctx.shutdown()

    run(scenario())


def test_a_cancelled_wait_for_an_event_loses_nothing(run):
    async def scenario():
        ctx = weida_nng.Context()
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


def test_the_blocking_stream_is_an_iterator_on_a_thread_of_its_own():
    context = sync.Context()
    server = sync.PullSocket(context)
    client = sync.PushSocket(context)
    events = server.pipe_events()
    url = server.listen("tcp://127.0.0.1:0")

    seen = []
    removed = threading.Event()

    def gate():
        for event in events:
            seen.append(event.kind)
            if event.kind == "add_pre":
                event.accept()
            if event.kind == "rem_post":
                removed.set()

    thread = threading.Thread(target=gate)
    thread.start()
    client.dial(url)
    client.close()
    waits.wait_set(removed, "the pipe's removal to be told")
    events.close()
    waits.join(thread, "the gate thread to end with the stream")
    assert seen[:2] == ["add_pre", "add_post"]
    context.shutdown()


def test_a_blocking_receive_with_a_deadline_times_out_and_keeps_the_queue():
    context = sync.Context()
    server = sync.PullSocket(context)
    events = server.pipe_events()
    with pytest.raises(weida_nng.ETIMEDOUT):
        events.recv(timeout=0.05)
    client = sync.PushSocket(context)
    url = server.listen("tcp://127.0.0.1:0")
    dialling = threading.Thread(target=lambda: client.dial(url))
    dialling.start()
    event = events.recv()
    assert event.kind == "add_pre"
    event.accept()
    waits.join(dialling, "the dial to finish")
    events.close()
    context.shutdown()
