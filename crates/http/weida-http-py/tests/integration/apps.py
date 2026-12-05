"""The test application, on both surfaces: a server loop written the way a
program writes it, answering every exchange its server accepts until the
server closes.

* `/three`: `abc`, naming the method, path and version it saw in fields;
* `/echo`: the request body collected under 8 MiB, with the request's `x-in`
  field answered as `x-out`;
* `/stream`: `one`, `two`, `three` as three writes with no length, then the
  trailer `x-end: done`;
* `/trailers`: the request body read by chunks, and its `x-in` trailer
  answered as the body;
* `/forget`: an exchange nobody answers (the 500 of a dropped exchange);
* `/refuse`: a status the library refuses, which fails the respond;
* anything else: 404.

What a handler saw that it should not have (an unexpected failure) is in
`errors`, which every test asserts empty.
"""

import asyncio
import threading
from typing import List

import weida_http
from weida_http import sync

import waits


def pattern(n: int) -> bytes:
    """Every position distinct enough that a reordered or truncated echo
    cannot compare equal."""
    return bytes(i % 251 for i in range(n))


def three_fields(exchange) -> dict:
    return {
        "x-method": str(exchange.method),
        "x-path": exchange.path,
        "x-version": exchange.version.value,
        "x-scheme": exchange.scheme,
    }


class AsyncApp:
    def __init__(self, server) -> None:
        self.server = server
        self.errors: List[BaseException] = []
        self.refused: List[BaseException] = []
        # Set when `/refuse` has been recorded: the library answers the client 500
        # before the failed respond returns to the handler, so the client can
        # see its response first.
        self.refusal = asyncio.Event()
        self._task = asyncio.ensure_future(self._serve())

    async def _serve(self) -> None:
        tasks = set()
        async for exchange in self.server:
            task = asyncio.ensure_future(self._one(exchange))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        await asyncio.gather(*tasks)

    async def _one(self, exchange) -> None:
        try:
            await self._handle(exchange)
        except BaseException as failed:  # noqa: BLE001 - reported by the test
            self.errors.append(failed)
        finally:
            exchange.drop()

    async def _handle(self, exchange) -> None:
        path = exchange.path
        if path == "/three":
            await exchange.respond(200, three_fields(exchange), b"abc")
        elif path == "/echo":
            body = await exchange.read(8 << 20)
            headers = {}
            if "x-in" in exchange.headers:
                headers["x-out"] = exchange.headers["x-in"]
            await exchange.respond(200, headers, body)
        elif path == "/stream":
            writer = await exchange.respond_stream(200)
            for part in (b"one", b"two", b"three"):
                await writer.write(part)
            await writer.finish(trailers={"x-end": "done"})
        elif path == "/trailers":
            async for _ in exchange.body:
                pass
            trailers = exchange.trailers
            await exchange.respond(200, None, trailers.get("x-in", "").encode() if trailers else b"none")
        elif path == "/forget":
            pass
        elif path == "/refuse":
            try:
                await exchange.respond(1000)
            except weida_http.HttpError as failed:
                self.refused.append(failed)
                self.refusal.set()
        else:
            await exchange.respond(404, None, b"")

    async def stop(self) -> None:
        await self.server.close()
        await waits.within("the application to leave its loop", self._task)


class SyncApp:
    def __init__(self, server) -> None:
        self.server = server
        self.errors: List[BaseException] = []
        self.refused: List[BaseException] = []
        self.refusal = threading.Event()  # as AsyncApp.refusal
        self._thread = threading.Thread(target=self._serve)
        self._thread.start()

    def _serve(self) -> None:
        for exchange in self.server:
            try:
                self._handle(exchange)
            except BaseException as failed:  # noqa: BLE001 - reported by the test
                self.errors.append(failed)
            finally:
                exchange.drop()

    def _handle(self, exchange) -> None:
        path = exchange.path
        if path == "/three":
            exchange.respond(200, three_fields(exchange), b"abc")
        elif path == "/echo":
            body = exchange.read(8 << 20)
            headers = {}
            if "x-in" in exchange.headers:
                headers["x-out"] = exchange.headers["x-in"]
            exchange.respond(200, headers, body)
        elif path == "/stream":
            writer = exchange.respond_stream(200)
            for part in (b"one", b"two", b"three"):
                writer.write(part)
            writer.finish(trailers={"x-end": "done"})
        elif path == "/trailers":
            for _ in exchange.body:
                pass
            trailers = exchange.trailers
            exchange.respond(200, None, trailers.get("x-in", "").encode() if trailers else b"none")
        elif path == "/forget":
            pass
        elif path == "/refuse":
            try:
                exchange.respond(1000)
            except weida_http.HttpError as failed:
                self.refused.append(failed)
                self.refusal.set()
        else:
            exchange.respond(404, None, b"")

    def stop(self) -> None:
        self.server.close()
        waits.join(self._thread, "the application to leave its loop")


async def start_async(context=None, options=None):
    """A plain server on loopback with the application running: `(server,
    app, address)`."""
    server = weida_http.Server(options, context=context)
    address = await server.bind_tcp("127.0.0.1:0")
    return server, AsyncApp(server), address


def start_sync(context=None, options=None):
    server = sync.Server(options, context=context)
    address = server.bind_tcp("127.0.0.1:0")
    return server, SyncApp(server), address
