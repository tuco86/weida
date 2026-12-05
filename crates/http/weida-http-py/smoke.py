"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the wheel's
own proof, with no cargo or compiler on PATH, of the things a wheel can get
wrong. It imports, its metadata carries the workspace version and the native
library reports the same one, a request to nothing fails with a *named*
failure and not a hang, and a round trip works on both surfaces: the client
against a scripted peer (a socket and a few lines of HTTP/1.1, no real
server), the server against a raw client socket, and the two against each
other.
"""

import asyncio
import importlib
import importlib.metadata
import os
import socket
import sys
import threading

import weida_http
from weida_http import sync

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "py", "shared"))
from pep440 import pep440  # noqa: E402

ANSWER = b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n"


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida-http")
    assert distribution.metadata["Name"] == "weida-http", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    assert weida_http.__version__ == expected, weida_http.__version__
    assert weida_http.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida_http.version()
    assert os.path.exists(weida_http.library_path()), weida_http.library_path()
    print(f"weida-http {distribution.version} installed as a wheel, libweida_http {weida_http.version()}")


def surface() -> None:
    for name in (
        "Context", "Client", "Server", "Response", "Exchange", "Body", "OpenRequest", "BodyWriter", "Fields",
        "Method", "Status", "Version", "Url", "ClientOptions", "ServerOptions", "ClientTls", "ServerTls", "HttpError",
    ):  # fmt: skip
        assert hasattr(weida_http, name), name
    assert importlib.import_module("weida_http.sync") is sync
    assert importlib.import_module("weida_http.asyncio").Client is weida_http.Client
    for name in ("Client", "Server", "Response", "Exchange", "Body", "OpenRequest", "BodyWriter"):
        assert hasattr(sync, name), name
    assert weida_http.DEFAULT_MAX_HEAD_BYTES == 65536
    # Every variant of the library's error is a class under one base.
    for name in ("Io", "Timeout", "Reset", "TooLarge", "InvalidUrl", "Tls", "Unsupported"):
        assert issubclass(getattr(weida_http, name), weida_http.HttpError), name
    print("the surface is there")


def values() -> None:
    fields = weida_http.Fields([("Set-Cookie", "a=1"), ("set-cookie", "b=2")])
    assert fields.get_all("SET-COOKIE") == ["a=1", "b=2"]
    assert weida_http.Status.OK.is_success and weida_http.Status(301).is_redirection
    url = weida_http.Url("https://[::1]:8443/a?b=1")
    assert (url.scheme, url.host, url.port, url.path_and_query) == ("https", "::1", 8443, "/a?b=1")
    assert weida_http.Method.GET == "GET" and weida_http.Version.HTTP2 == "HTTP/2"
    try:
        weida_http.Url("ftp://example.test/")
    except weida_http.InvalidUrl as refused:
        assert refused.cause and isinstance(refused, ValueError)
    else:
        raise AssertionError("ftp is not a URL this client requests")
    try:
        sync.Client().request("CONNECT", "http://127.0.0.1:1/")
    except weida_http.Unsupported as refused:
        assert refused.condition == "CONNECT"
    else:
        raise AssertionError("CONNECT is refused")
    print("the values are HTTP's")


def a_request_to_nothing_is_named_and_not_a_hang() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    try:
        sync.Client(weida_http.ClientOptions(connect_timeout=2.0)).request("GET", f"http://127.0.0.1:{port}/")
    except weida_http.HttpError as failed:
        # `Io` for a refused connection, `Timeout` where nothing answers:
        # either is a name, which is the claim.
        assert failed.errno in ("Io", "Timeout"), failed.errno
        assert failed.cause
        print(f"a request to nothing raised {failed.errno} rather than hanging")
        return
    raise AssertionError("a request to a closed port should fail")


def scripted_peer():
    """A server that reads one request head and answers with a chunked body
    and a trailer, for as many connections as the smoke makes."""
    listener = socket.create_server(("127.0.0.1", 0))

    def serve() -> None:
        while True:
            try:
                connection, _ = listener.accept()
            except OSError:
                return
            with connection:
                head = b""
                while b"\r\n\r\n" not in head:
                    data = connection.recv(4096)
                    if not data:
                        break
                    head += data
                connection.sendall(ANSWER)

    threading.Thread(target=serve, daemon=True).start()
    return listener, f"http://127.0.0.1:{listener.getsockname()[1]}/"


def sync_client_round_trip(url: str) -> None:
    response = sync.Client().request("GET", url, timeout=10.0)
    assert response.status == 200 and response.version is weida_http.Version.HTTP11
    assert response.headers["content-type"] == "text/plain"
    assert response.read(1024) == b"abcde"
    assert response.trailers["x-end"] == "done"
    print("sync client round trip: ok")


async def asyncio_client_round_trip(url: str) -> None:
    response = await weida_http.Client().request("GET", url)
    assert response.status == 200
    assert [chunk async for chunk in response] == [b"abc", b"de"]
    assert response.trailers["x-end"] == "done"
    print("asyncio client round trip: ok")


def raw_client(port: int) -> bytes:
    with socket.create_connection(("127.0.0.1", port)) as connection:
        connection.sendall(b"POST /echo HTTP/1.1\r\nhost: smoke\r\ncontent-length: 4\r\nconnection: close\r\n\r\nping")
        answer = b""
        while True:
            data = connection.recv(4096)
            if not data:
                return answer
            answer += data


def sync_server_round_trip() -> None:
    server = sync.Server()
    address = server.bind_tcp("127.0.0.1:0", timeout=10.0)

    def serve() -> None:
        exchange = server.accept()
        assert (exchange.method, exchange.path, exchange.scheme) == ("POST", "/echo", "http")
        exchange.respond(200, {"x-seen": exchange.authority}, exchange.read(1024))

    thread = threading.Thread(target=serve)
    thread.start()
    answer = raw_client(address.port)
    thread.join()
    assert answer.startswith(b"HTTP/1.1 200 OK\r\n") and answer.endswith(b"\r\n\r\nping"), answer
    assert b"x-seen: smoke" in answer
    server.close()
    print("sync server round trip: ok")


async def asyncio_round_trip() -> None:
    server = weida_http.Server()
    address = await server.bind_tcp("127.0.0.1:0")

    async def serve() -> None:
        async for exchange in server:
            writer = await exchange.respond_stream(200)
            await writer.write(b"hello ")
            await writer.write(exchange.path.encode())
            await writer.finish(trailers={"x-end": "done"})

    task = asyncio.ensure_future(serve())
    response = await weida_http.Client().request("GET", f"http://127.0.0.1:{address.port}/world")
    assert response.version is weida_http.Version.HTTP11
    assert await response.read(1024) == b"hello /world"
    assert response.trailers["x-end"] == "done"
    await server.close()
    await task
    print("asyncio client against asyncio server: ok")


metadata()
surface()
values()
a_request_to_nothing_is_named_and_not_a_hang()
listener, url = scripted_peer()
sync_client_round_trip(url)
asyncio.run(asyncio_client_round_trip(url))
listener.close()
sync_server_round_trip()
asyncio.run(asyncio_round_trip())
print("smoke: ok")
