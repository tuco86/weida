"""Scripted peers: what the package's own server would never send, read by its
client, and what its own client would never send, read by its server."""

import threading

import pytest

import apps
import peer
import waits
import weida_http
from weida_http import Fields, Limits, Version, sync


def fetch(script, options=None, read=100, method="GET", **kwargs):
    """One request to a peer that answers with `script`, and the body (or the
    failure) of what it answered."""
    server = peer.Server(script)
    try:
        response = sync.Client(options).request(method, server.url, **kwargs)
        return response, response.read(read)
    finally:
        server.close()


class TestOurClientReadsWhatItWouldNeverSend:
    def test_a_chunked_body_with_trailers(self):
        response, body = fetch(
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n"
            b"3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n"
        )
        assert (response.status, response.version, body) == (200, Version.HTTP11, b"abcde")
        assert response.content_length is None
        assert response.trailers == Fields({"x-end": "done"})

    def test_a_chunked_body_arrives_as_the_chunks_the_peer_framed(self):
        server = peer.Server([b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", b"3\r\nabc\r\n", b"0\r\n\r\n"])
        response = sync.Client().request("GET", server.url)
        assert list(response) == [b"abc"]
        assert not response.trailers, "a chunked body that ends with no trailers has none"
        server.close()

    def test_an_http_1_0_body_ends_where_the_connection_does(self):
        response, body = fetch(b"HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello")
        assert (response.status, body) == (200, b"hello")
        assert response.version is Version.HTTP11, "the only HTTP/1 version a Version names"

    def test_interim_responses_are_skipped(self):
        response, body = fetch(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
        assert (response.status, body) == (200, b"ok")

    def test_a_switch_of_protocols_is_refused(self):
        server = peer.Server(b"HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n")
        with pytest.raises(weida_http.ProtocolError):
            sync.Client().request("GET", server.url)
        server.close()

    def test_repeated_fields_arrive_in_order(self):
        response, _ = fetch(b"HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n")
        assert response.headers.get_all("set-cookie") == ["a=1", "b=2"]
        assert [name for name, _ in response.headers] == ["set-cookie", "x", "set-cookie", "content-length"]

    def test_a_response_that_is_not_http_is_a_decode_failure(self):
        server = peer.Server(b"this is not http\r\n\r\n")
        with pytest.raises(weida_http.HttpError) as failed:
            sync.Client().request("GET", server.url)
        assert isinstance(failed.value, (weida_http.DecodeError, weida_http.ProtocolError))
        server.close()

    def test_a_connection_that_drops_mid_body_fails_the_read(self):
        server = peer.Server(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc")
        response = sync.Client().request("GET", server.url)
        with pytest.raises(weida_http.HttpError) as failed:
            response.read(100)
        assert not isinstance(failed.value, weida_http.TooLarge)
        server.close()

    def test_a_connection_that_drops_before_the_head_fails_the_request(self):
        server = peer.Server(b"")
        with pytest.raises(weida_http.HttpError):
            sync.Client().request("GET", server.url)
        server.close()

    def test_a_head_past_the_limit_is_refused(self):
        options = weida_http.ClientOptions(limits=Limits(max_head_bytes=256))
        server = peer.Server(b"HTTP/1.1 200 OK\r\nx-big: " + b"a" * 1000 + b"\r\ncontent-length: 0\r\n\r\n")
        with pytest.raises(weida_http.HttpError) as failed:
            sync.Client(options).request("GET", server.url)
        assert isinstance(failed.value, (weida_http.TooLarge, weida_http.DecodeError))
        server.close()

    def test_a_request_is_sent_as_the_wire_expects_it(self):
        server = peer.Server(b"HTTP/1.1 204 No Content\r\n\r\n")
        sync.Client().request("POST", server.url + "x?y=1", headers=Fields([("X-Thing", "1"), ("x-thing", "2")]), body=b"data")
        server.close()
        head = server.requests[0]
        assert head.startswith(b"POST /x?y=1 HTTP/1.1\r\n")
        assert peer.header(head, b"host") == b"127.0.0.1:" + str(server.port).encode()
        assert peer.header(head, b"content-length") == b"4"
        assert head.count(b"x-thing:") == 2


class TestOurServerReadsWhatItsClientWouldNeverSend:
    @pytest.fixture
    def app(self):
        server, app, address = apps.start_sync()
        yield app, address.port
        app.stop()
        assert app.errors == []

    def test_a_plain_request(self, app):
        _, port = app
        answer = peer.raw_exchange(port, b"GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        assert answer.startswith(b"HTTP/1.1 200 OK\r\n")
        assert peer.header(answer, b"content-length") == b"3"
        assert peer.header(answer, b"date")
        assert answer.endswith(b"\r\n\r\nabc")

    def test_http_1_0_is_answered_and_closed(self, app):
        _, port = app
        answer = peer.raw_exchange(port, b"GET /three HTTP/1.0\r\n\r\n")
        assert answer.startswith(b"HTTP/1.1 200")
        assert answer.endswith(b"abc")

    def test_pipelined_requests_are_answered_in_order(self, app):
        _, port = app
        answer = peer.raw_exchange(
            port,
            b"GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n",
        )
        assert answer.index(b"HTTP/1.1 200") < answer.index(b"HTTP/1.1 404")

    def test_a_malformed_request_is_refused_and_never_reaches_the_application(self, app):
        _, port = app
        answer = peer.raw_exchange(port, b"NOT A REQUEST\r\n\r\n")
        assert answer == b"" or answer.startswith((b"HTTP/1.1 400", b"HTTP/1.1 505"))

    def test_a_transfer_coding_other_than_chunked_is_refused(self, app):
        _, port = app
        answer = peer.raw_exchange(
            port, b"POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n"
        )
        assert answer == b"" or answer.startswith((b"HTTP/1.1 501", b"HTTP/1.1 400"))

    def test_a_request_head_past_the_limit_never_reaches_the_application(self):
        options = weida_http.ServerOptions(limits=Limits(max_head_bytes=512))
        server, app, address = apps.start_sync(options=options)
        answer = peer.raw_exchange(address.port, b"GET /three HTTP/1.1\r\nhost: x\r\nx-big: " + b"a" * 2000 + b"\r\n\r\n")
        assert b"200 OK" not in answer
        app.stop()
        assert app.errors == []

    def test_the_request_head_is_what_the_client_wrote(self):
        server = sync.Server()
        address = server.bind_tcp("127.0.0.1:0")

        seen = []

        def serve():
            exchange = server.accept()
            seen.append((str(exchange.method), exchange.path, exchange.authority, exchange.headers.get_all("x-a"), exchange.scheme))
            exchange.respond(200, None, b"")

        thread = threading.Thread(target=serve)
        thread.start()
        peer.raw_exchange(
            address.port,
            b"PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n",
        )
        waits.join(thread, "the server thread")
        assert seen == [("PROPFIND", "/a/b?c=d", "example.test:81", ["1", "2"], "http")]
        server.close()
