"""The asyncio surface: the package's own client against its own server on
loopback, plain HTTP/1.1."""

import asyncio

import pytest

import apps
import waits
import weida_http
from weida_http import Fields, Method, Status, Version


@pytest.fixture
def scenario(run):
    """Runs `body(base, client, app)` against a running server and checks
    that the application saw nothing unexpected."""

    def play(body, client_options=None, server_options=None):
        async def main():
            server, app, address = await apps.start_async(options=server_options)
            client = weida_http.Client(client_options)
            try:
                await body(f"http://127.0.0.1:{address.port}", client, app)
            finally:
                await app.stop()
            assert app.errors == []

        run(main())

    return play


def test_a_plain_request_reads_back_its_head_fields_and_body(scenario):
    async def body(base, client, app):
        response = await client.request("GET", base + "/three", headers={"x-extra": "1"})
        assert response.status == Status.OK == 200
        assert response.version is Version.HTTP11
        assert response.headers["x-method"] == "GET"
        assert response.headers["x-path"] == "/three"
        assert response.headers["x-version"] == "HTTP/1.1"
        assert response.headers["x-scheme"] == "http"
        assert response.headers.get("content-length") == "3"
        assert "date" in response.headers
        assert response.content_length == 3
        assert await response.read(1024) == b"abc"

    scenario(body)


def test_a_megabyte_posted_is_echoed_and_a_request_field_comes_back(scenario):
    sent = apps.pattern(1 << 20)

    async def body(base, client, app):
        response = await client.request("POST", base + "/echo", headers={"x-in": "hello"}, body=sent)
        assert response.headers["x-out"] == "hello"
        assert await response.read(2 << 20) == sent

    scenario(body)


def test_a_body_is_a_stream_of_chunks(scenario):
    async def body(base, client, app):
        response = await client.request("GET", base + "/stream")
        assert response.content_length is None, "a response with no length is chunked"
        assert response.trailers is None, "the body has not ended"
        chunks = [chunk async for chunk in response]
        assert b"".join(chunks) == b"onetwothree"
        assert all(isinstance(chunk, bytes) and chunk for chunk in chunks)
        assert response.trailers == Fields({"x-end": "done"})
        assert [chunk async for chunk in response] == [], "an ended body stays ended"

    scenario(body)


def test_a_streamed_upload_carries_its_trailers_to_the_server(scenario):
    async def body(base, client, app):
        request = await client.open("PUT", base + "/trailers", {"content-type": "application/octet-stream"})
        await request.write(b"part one ")
        await request.write(b"")
        await request.write(apps.pattern(100_000))
        response = await request.finish(trailers={"x-in": "from the client"})
        assert response.status == 200
        assert await response.read(100) == b"from the client"

    scenario(body)


def test_a_streamed_upload_without_trailers(scenario):
    async def body(base, client, app):
        async with await client.open("POST", base + "/echo") as request:
            await request.write(b"abc")
            response = await request.finish()
        assert await response.read(100) == b"abc"

    scenario(body)


def test_a_body_past_the_cap_is_refused_with_the_cap_recorded(scenario):
    async def body(base, client, app):
        response = await client.request("GET", base + "/stream")
        with pytest.raises(weida_http.TooLarge) as failed:
            await response.read(4)
        assert failed.value.max == 4

    scenario(body)


def test_a_declared_length_past_the_cap_is_refused_before_anything_is_read(scenario):
    async def body(base, client, app):
        response = await client.request("POST", base + "/echo", body=apps.pattern(1000))
        with pytest.raises(weida_http.TooLarge) as failed:
            await response.read(10)
        assert failed.value.max == 10

    scenario(body)


def test_no_cap_is_asked_for_by_name(scenario):
    async def body(base, client, app):
        response = await client.request("POST", base + "/echo", body=apps.pattern(5000))
        assert await response.read(None) == apps.pattern(5000)
        with pytest.raises(TypeError):
            await (await client.request("GET", base + "/three")).read()

    scenario(body)


def test_a_read_after_some_chunks_collects_the_rest_and_loses_no_byte(scenario):
    async def body(base, client, app):
        response = await client.request("POST", base + "/echo", body=apps.pattern(300_000))
        first = await response.body.__anext__()
        rest = await response.read(1 << 20)
        assert first + rest == apps.pattern(300_000)

    scenario(body)


def test_a_cap_counts_the_chunks_already_taken(scenario):
    async def body(base, client, app):
        response = await client.request("POST", base + "/echo", body=apps.pattern(300_000))
        taken = await response.body.__anext__()
        with pytest.raises(weida_http.TooLarge):
            await response.read(len(taken) + 10)

    scenario(body)


def test_a_status_and_a_method_are_what_the_peer_wrote(scenario):
    async def body(base, client, app):
        missing = await client.request(Method("GET"), base + "/nowhere")
        assert missing.status == Status.NOT_FOUND
        assert not missing.status.is_success
        assert await missing.read(10) == b""
        assert missing.content_length == 0
        head = await client.request("HEAD", base + "/three")
        assert head.status == 200
        assert head.headers["x-method"] == "HEAD"
        assert await head.read(10) == b""

    scenario(body)


def test_an_exchange_nobody_answers_is_answered_500(scenario):
    async def body(base, client, app):
        response = await client.request("GET", base + "/forget")
        assert response.status == Status.INTERNAL_SERVER_ERROR

    scenario(body)


def test_a_status_the_library_refuses_fails_the_respond_and_spends_the_exchange(scenario):
    async def body(base, client, app):
        response = await client.request("GET", base + "/refuse")
        assert response.status == 500
        await waits.within("the handler to record the refusal", app.refusal.wait())
        assert len(app.refused) == 1
        assert isinstance(app.refused[0], weida_http.ProtocolError)

    scenario(body)


def test_an_exchange_is_answered_once(run):
    async def main():
        server, app, address = await apps.start_async()
        # A server of our own so that the handler is the test's.
        second = weida_http.Server()
        where = await second.bind_tcp(("127.0.0.1", 0))
        client = weida_http.Client()
        request = asyncio.ensure_future(client.request("GET", f"http://127.0.0.1:{where.port}/"))
        exchange = await second.accept()
        assert (exchange.method, exchange.path, exchange.scheme) == ("GET", "/", "http")
        assert exchange.version is Version.HTTP11
        assert exchange.peer.startswith("127.0.0.1:")
        assert exchange.authority == f"127.0.0.1:{where.port}"
        await exchange.respond(204)
        with pytest.raises(weida_http.Closed):
            await exchange.respond(200)
        assert (await request).status == Status.NO_CONTENT
        await second.close()
        await app.stop()

    run(main())


def test_fifty_requests_in_flight_at_once_are_each_answered(scenario):
    async def body(base, client, app):
        sent = [apps.pattern(1000 + n) for n in range(50)]

        async def one(data):
            response = await client.request("POST", base + "/echo", body=data)
            return await response.read(1 << 20)

        assert await asyncio.gather(*(one(data) for data in sent)) == sent

    scenario(body)


def test_closing_the_server_ends_the_iteration_and_refuses_accept(run):
    async def main():
        server, app, _ = await apps.start_async()
        await app.stop()
        with pytest.raises(weida_http.ConnectionClosed):
            await server.accept()
        assert [exchange async for exchange in server] == []

    run(main())


def test_a_connect_to_a_port_nobody_listens_on_fails_with_the_transport(run):
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    async def main():
        client = weida_http.Client()
        with pytest.raises(weida_http.Io) as failed:
            await client.request("GET", f"http://127.0.0.1:{port}/")
        assert failed.value.os_errno

    run(main())


def test_a_client_is_usable_after_a_failure_and_after_a_refusal(scenario):
    async def body(base, client, app):
        with pytest.raises(weida_http.InvalidUrl):
            await client.request("GET", "ftp://x/")
        with pytest.raises(weida_http.Unsupported):
            await client.request("CONNECT", base)
        assert (await client.request("GET", base + "/three")).status == 200

    scenario(body)


def test_sockets_are_reused_between_requests_and_released_with_the_response(scenario):
    async def body(base, client, app):
        for _ in range(5):
            response = await client.request("GET", base + "/three")
            assert await response.read(10) == b"abc"
        # A response nobody reads is released with its body.
        for _ in range(3):
            await client.request("GET", base + "/three")
        assert (await client.request("GET", base + "/three")).status == 200

    scenario(body)


def test_async_with_drops_the_handle(run):
    async def main():
        async with weida_http.Client() as client:
            pass
        with pytest.raises(weida_http.Closed):
            await client.request("GET", "http://127.0.0.1:1/")

    run(main())
