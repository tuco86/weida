"""Cancellation on the asyncio surface, on a loop that can watch a descriptor
and, forced on any platform, on one that cannot.

The Windows Proactor loop raises `NotImplementedError` from `add_reader`, so
every asyncio wait falls back to a blocking wait in an executor thread: an op
is dropped when its task is cancelled (which ends the thread's wait), and a
receive is waited in short slices a cancel ends within one. Each scenario
runs over both paths, the second by making `proactor` answer yes.
"""

import asyncio

import pytest

import apps
import weida_http
from weida_http import _tries, _wait


@pytest.fixture(params=[False, True], ids=["selector", "proactor"], autouse=True)
def loop_kind(request, monkeypatch):
    if request.param:
        for module in (_wait, _tries):
            monkeypatch.setattr(module, "proactor", lambda loop: True)
    return request.param


async def pending(task):
    """Lets `task` start its wait: a few turns of the loop, none of them a
    real-clock wait."""
    for _ in range(20):
        await asyncio.sleep(0)
    assert not task.done()


async def cancelled(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_a_round_trip_runs_over_either_wait(run):
    async def main():
        server, app, address = await apps.start_async()
        client = weida_http.Client()
        response = await client.request("POST", f"http://127.0.0.1:{address.port}/echo", body=b"abc" * 1000)
        assert await response.read(1 << 16) == b"abc" * 1000
        chunks = [c async for c in await client.request("GET", f"http://127.0.0.1:{address.port}/stream")]
        assert b"".join(chunks) == b"onetwothree"
        await app.stop()
        assert app.errors == []

    run(main())


def test_more_requests_in_flight_than_an_executor_has_workers_all_finish(run):
    # Every request waits for a reply the server of this process has to make,
    # and the server's own waits are as many: on the path that waits in
    # threads, waits that share a pool with a few dozen workers hold all of
    # them and none finishes. No assertion about time: it ends or it hangs.
    async def main():
        server, app, address = await apps.start_async()
        client = weida_http.Client()
        sent = [apps.pattern(1000 + n) for n in range(200)]

        async def one(data):
            response = await client.request("POST", f"http://127.0.0.1:{address.port}/echo", body=data)
            return await response.read(1 << 20)

        assert await asyncio.gather(*(one(data) for data in sent)) == sent
        await app.stop()
        assert app.errors == []

    run(main())


def test_more_takes_waiting_than_an_executor_has_workers_leave_room_for_the_next(run):
    # A hundred response bodies each wait for a chunk (one take each), and
    # then a second server has to accept one request, which is another take
    # that starts only now: where the takes wait in the loop's executor they
    # hold all its workers and the accept never runs. No assertion about
    # time: it ends or it hangs.
    async def main():
        server = weida_http.Server()
        address = await server.bind_tcp("127.0.0.1:0")
        base = f"http://127.0.0.1:{address.port}"
        release = asyncio.Event()

        async def handle(exchange):
            try:
                if exchange.path == "/hold":
                    writer = await exchange.respond_stream(200)
                    await release.wait()
                    await writer.write(b"x")
                    await writer.finish()
                else:
                    await exchange.respond(200, None, b"ok")
            finally:
                exchange.drop()

        async def serve():
            handlers = []
            async for exchange in server:
                handlers.append(asyncio.ensure_future(handle(exchange)))
            await asyncio.gather(*handlers)

        serving = asyncio.ensure_future(serve())
        client = weida_http.Client()
        responses = await asyncio.gather(*(client.request("GET", base + "/hold") for _ in range(100)))
        takes = [asyncio.ensure_future(response.body.__anext__()) for response in responses]
        await pending(takes[-1])

        # A second server whose accept is a take that starts only now.
        other = weida_http.Server()
        where = await other.bind_tcp("127.0.0.1:0")
        accepted = asyncio.ensure_future(other.accept())
        quick = asyncio.ensure_future(client.request("GET", f"http://127.0.0.1:{where.port}/quick"))
        exchange = await accepted
        await exchange.respond(200, None, b"ok")
        exchange.drop()
        assert (await quick).status == 200
        await other.close()

        release.set()
        assert await asyncio.gather(*takes) == [b"x"] * 100
        await server.close()
        await serving

    run(main())


def test_a_cancelled_receive_of_a_chunk_loses_nothing(run):
    async def main():
        server = weida_http.Server()
        address = await server.bind_tcp("127.0.0.1:0")
        held = asyncio.Event()

        async def serve():
            exchange = await server.accept()
            writer = await exchange.respond_stream(200)
            await writer.write(b"first")
            await held.wait()
            await writer.write(b"second")
            await writer.finish()

        task = asyncio.ensure_future(serve())
        response = await weida_http.Client().request("GET", f"http://127.0.0.1:{address.port}/")
        body = response.body
        assert await body.__anext__() == b"first"

        for _ in range(3):
            receive = asyncio.ensure_future(body.__anext__())
            await pending(receive)
            await cancelled(receive)
        held.set()
        assert await body.__anext__() == b"second"
        with pytest.raises(StopAsyncIteration):
            await body.__anext__()
        await task
        await server.close()

    run(main())


def test_a_cancelled_accept_loses_nothing(run):
    async def main():
        server = weida_http.Server()
        address = await server.bind_tcp("127.0.0.1:0")
        for _ in range(3):
            accept = asyncio.ensure_future(server.accept())
            await pending(accept)
            await cancelled(accept)

        client = weida_http.Client()
        request = asyncio.ensure_future(client.request("GET", f"http://127.0.0.1:{address.port}/"))
        exchange = await server.accept()
        await exchange.respond(200, None, b"found")
        assert await (await request).read(10) == b"found"
        await server.close()

    run(main())


def test_a_cancelled_request_leaves_the_client_usable(run):
    async def main():
        server = weida_http.Server()
        address = await server.bind_tcp("127.0.0.1:0")
        url = f"http://127.0.0.1:{address.port}/"
        client = weida_http.Client()

        slow = asyncio.ensure_future(client.request("GET", url))
        held = await server.accept()  # the server has the request and says nothing
        await pending(slow)
        await cancelled(slow)
        held.drop()

        follow = asyncio.ensure_future(client.request("GET", url))
        exchange = await server.accept()
        await exchange.respond(200, None, b"served")
        assert await (await follow).read(10) == b"served"
        await server.close()

    run(main())


def test_a_timeout_of_the_caller_is_a_cancel(run):
    async def main():
        server = weida_http.Server()
        address = await server.bind_tcp("127.0.0.1:0")
        client = weida_http.Client()
        request = asyncio.ensure_future(client.request("GET", f"http://127.0.0.1:{address.port}/"))
        exchange = await server.accept()
        waiting = asyncio.ensure_future(asyncio.wait_for(asyncio.shield(request), timeout=0.01))
        with pytest.raises(asyncio.TimeoutError):
            await waiting
        assert not request.done(), "shield: the request is still the caller's"
        await exchange.respond(200, None, b"x")
        assert (await request).status == 200
        await server.close()

    run(main())


def test_a_server_closed_under_a_waiting_accept_ends_the_iteration(run):
    async def main():
        server = weida_http.Server()
        await server.bind_tcp("127.0.0.1:0")

        async def drain():
            return [exchange async for exchange in server]

        task = asyncio.ensure_future(drain())
        await pending(task)
        await server.close()
        assert await task == []

    run(main())
