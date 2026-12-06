"""The blocking surface: the same round trips as the asyncio one, on threads,
and the deadlines that stand where cancellation is."""

import threading

import pytest

import apps
import waits
import weida_http
from weida_http import Fields, Status, Version, sync


@pytest.fixture
def scenario():
    """Runs `body(base, client, app)` against a running server and checks
    that the application saw nothing unexpected."""

    def play(body, client_options=None, server_options=None):
        server, app, address = apps.start_sync(options=server_options)
        client = sync.Client(client_options)
        try:
            body(f"http://127.0.0.1:{address.port}", client, app)
        finally:
            app.stop()
        assert app.errors == []

    return play


def test_a_plain_request_reads_back_its_head_fields_and_body(scenario):
    def body(base, client, app):
        response = client.request("GET", base + "/three", headers={"x-extra": "1"}, timeout=None)
        assert response.status == Status.OK
        assert response.version is Version.HTTP11
        assert response.headers["x-method"] == "GET"
        assert response.headers["x-path"] == "/three"
        assert response.content_length == 3
        assert response.read(1024) == b"abc"

    scenario(body)


def test_a_megabyte_posted_is_echoed_and_a_request_field_comes_back(scenario):
    sent = apps.pattern(1 << 20)

    def body(base, client, app):
        response = client.request("POST", base + "/echo", headers={"x-in": "hello"}, body=sent)
        assert response.headers["x-out"] == "hello"
        assert response.read(2 << 20) == sent

    scenario(body)


def test_a_body_is_an_iterator_of_chunks_ending_with_trailers(scenario):
    def body(base, client, app):
        response = client.request("GET", base + "/stream")
        chunks = list(response)
        assert b"".join(chunks) == b"onetwothree"
        assert response.trailers == Fields({"x-end": "done"})
        assert list(response) == []
        assert response.body.recv() is None, "the end of the body, as recv says it"

    scenario(body)


def test_a_streamed_upload_carries_its_trailers_to_the_server(scenario):
    def body(base, client, app):
        with client.open("PUT", base + "/trailers") as request:
            request.write(b"part one ")
            request.write(apps.pattern(100_000))
            response = request.finish(trailers={"x-in": "from the client"})
        assert response.read(100) == b"from the client"

    scenario(body)


def test_a_body_past_the_cap_is_refused_with_the_cap_recorded(scenario):
    def body(base, client, app):
        response = client.request("GET", base + "/stream")
        with pytest.raises(weida_http.TooLarge) as failed:
            response.read(4)
        assert failed.value.max == 4

    scenario(body)


def test_a_read_after_some_chunks_collects_the_rest_and_loses_no_byte(scenario):
    def body(base, client, app):
        response = client.request("POST", base + "/echo", body=apps.pattern(300_000))
        first = next(iter(response))
        assert first + response.read(1 << 20) == apps.pattern(300_000)

    scenario(body)


def test_an_exchange_nobody_answers_is_answered_500_and_a_refused_status_fails_the_respond(scenario):
    def body(base, client, app):
        assert client.request("GET", base + "/forget").status == 500
        assert client.request("GET", base + "/refuse").status == 500
        waits.wait_set(app.refusal, "the handler to record the refusal")
        assert isinstance(app.refused[0], weida_http.ProtocolError)
        assert client.request("GET", base + "/nowhere").status == 404

    scenario(body)


def test_a_client_serves_from_several_threads(scenario):
    def body(base, client, app):
        results = {}

        def one(n):
            response = client.request("POST", base + "/echo", body=apps.pattern(1000 + n))
            results[n] = response.read(1 << 20)

        threads = [threading.Thread(target=one, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            waits.join(thread, "a request thread")
        assert results == {n: apps.pattern(1000 + n) for n in range(8)}

    scenario(body)


def test_an_accept_that_times_out_loses_nothing():
    server = sync.Server()
    address = server.bind_tcp(("127.0.0.1", 0))
    with pytest.raises(weida_http.Timeout):
        server.accept(timeout=0)
    client = sync.Client()
    result = []

    def request():
        result.append(client.request("GET", f"http://127.0.0.1:{address.port}/"))

    thread = threading.Thread(target=request)
    thread.start()
    exchange = server.accept()
    exchange.respond(200, None, b"late")
    waits.join(thread, "the request")
    assert result[0].read(10) == b"late"
    server.close()


def test_a_receive_that_times_out_leaves_the_body_alone():
    """The server holds the second chunk back until the client saw its
    receive time out, so the timeout is certain."""
    server = sync.Server()
    address = server.bind_tcp("127.0.0.1:0")
    held = threading.Event()

    def serve():
        exchange = server.accept()
        writer = exchange.respond_stream(200)
        writer.write(b"first")
        waits.wait_set(held, "the client's receive to time out")
        writer.write(b"second")
        writer.finish()

    thread = threading.Thread(target=serve)
    thread.start()
    response = sync.Client().request("GET", f"http://127.0.0.1:{address.port}/")
    assert response.body.recv() == b"first"
    with pytest.raises(weida_http.Timeout):
        response.body.recv(timeout=0.01)
    held.set()
    assert response.read(100) == b"second"
    waits.join(thread, "the server thread")
    server.close()


def test_a_request_that_times_out_is_abandoned_and_the_client_serves_on():
    server = sync.Server()
    address = server.bind_tcp("127.0.0.1:0")
    release = threading.Event()

    def serve():
        first = server.accept()
        waits.wait_set(release, "the client's request to time out")
        try:
            first.respond(200, None, b"too late")
        except weida_http.HttpError:
            pass  # the client abandoned it, and its connection may be gone
        for exchange in server:
            exchange.respond(200, None, b"served")

    thread = threading.Thread(target=serve)
    thread.start()
    client = sync.Client()
    url = f"http://127.0.0.1:{address.port}/"
    with pytest.raises(weida_http.Timeout):
        client.request("GET", url, timeout=0.05)
    release.set()
    assert client.request("GET", url).read(100) == b"served"
    server.close()
    waits.join(thread, "the server thread")


def test_a_handle_released_while_a_thread_waits_on_it_ends_the_wait_with_closed():
    server = sync.Server()
    server.bind_tcp("127.0.0.1:0")
    raised = []

    def accept():
        try:
            server.accept()
        except weida_http.HttpError as failed:
            raised.append(failed)

    thread = threading.Thread(target=accept)
    thread.start()
    # Let the thread start its wait: a drop before it does is `Closed` too.
    server.drop()
    waits.join(thread, "the accepting thread")
    assert isinstance(raised[0], weida_http.Closed)


def test_a_drop_racing_threads_on_their_way_into_accept_ends_every_wait_with_closed():
    """B-404: the drop lands while threads are between reading the server's
    pointer and entering C, in some round or other; a drop that freed the
    server under them crashed the process. One context for every round."""
    context = weida_http.Context(worker_threads=1)
    for _ in range(20):
        server = sync.Server(context=context)
        server.bind_tcp("127.0.0.1:0")
        go = threading.Event()
        raised = []

        def accept():
            go.wait()
            try:
                server.accept()
            except weida_http.HttpError as failed:
                raised.append(failed)

        threads = [threading.Thread(target=accept) for _ in range(4)]
        for thread in threads:
            thread.start()
        go.set()
        server.drop()
        for thread in threads:
            waits.join(thread, "an accepting thread")
        assert len(raised) == 4 and all(isinstance(failed, weida_http.Closed) for failed in raised)
