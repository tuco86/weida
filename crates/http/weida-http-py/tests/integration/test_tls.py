"""TLS: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by ALPN, HTTP/3 over
QUIC, a client certificate, and the refusals, against the package's own
server with throwaway certificates."""

import pytest

import apps
import weida_http
from weida_http import ClientAuth, ClientOptions, ClientTls, Protocol, ServerTls, Version, sync


def pem(certificates, name):
    return certificates[name].read_bytes()


def server_tls(certificates, name="server", **kwargs):
    return ServerTls((pem(certificates, f"{name}.pem"), pem(certificates, f"{name}.key")), **kwargs)


def client_tls(certificates, ca="ca.pem", **kwargs):
    return ClientTls(pem(certificates, ca), **kwargs)


async def secured(certificates, quic=False, name="server", **kwargs):
    """A server bound to TLS (or QUIC) with the application running, its
    certificate `<name>.pem`."""
    server = weida_http.Server()
    tls = server_tls(certificates, name, **kwargs)
    if quic:
        address = await server.bind_quic("127.0.0.1:0", tls)
    else:
        address = await server.bind_tls("127.0.0.1:0", tls)
    return server, apps.AsyncApp(server), address


@pytest.mark.parametrize(
    "protocol, quic, version",
    [
        (Protocol.HTTP1, False, Version.HTTP11),
        (Protocol.AUTO, False, Version.HTTP2),
        (Protocol.HTTP2, False, Version.HTTP2),
        (Protocol.HTTP3, True, Version.HTTP3),
    ],
    ids=["https-http1", "https-alpn-http2", "https-http2", "quic-http3"],
)
def test_a_request_runs_over_each_protocol_with_the_same_calls(certificates, run, protocol, quic, version):
    async def main():
        server, app, address = await secured(certificates, quic=quic)
        client = weida_http.Client(ClientOptions(tls=client_tls(certificates), protocol=protocol))
        base = f"https://127.0.0.1:{address.port}"

        response = await client.request("GET", base + "/three")
        assert (response.status, response.version) == (200, version)
        assert response.headers["x-version"] == version.value
        assert response.headers["x-scheme"] == "https"
        assert await response.read(1024) == b"abc"

        sent = apps.pattern(256 << 10)
        echoed = await client.request("POST", base + "/echo", body=sent)
        assert (echoed.status, echoed.version) == (200, version)
        assert await echoed.read(1 << 20) == sent

        streamed = await client.request("GET", base + "/stream")
        assert [chunk async for chunk in streamed] and streamed.trailers["x-end"] == "done"

        request = await client.open("PUT", base + "/trailers")
        await request.write(b"upload")
        response = await request.finish(trailers={"x-in": "carried"})
        assert await response.read(100) == b"carried"

        await app.stop()
        assert app.errors == []

    run(main())


def test_fifty_requests_share_one_http_2_connection(certificates, run):
    import asyncio

    async def main():
        server, app, address = await secured(certificates)
        client = weida_http.Client(ClientOptions(tls=client_tls(certificates)))
        base = f"https://127.0.0.1:{address.port}"
        # One request first: requests that dial the origin at the same moment
        # each make an HTTP/2 connection, and the library closes all but the
        # first of them after its request (reported with this package). Its
        # body is read to the end: a response dropped unread cancels its stream
        # (RST_STREAM), and the server's write of `abc` then fails with
        # ConnectionClosed when the reset arrives first.
        first = await client.request("GET", base + "/three")
        assert first.version is Version.HTTP2
        assert await first.read(1024) == b"abc"

        async def one(n):
            response = await client.request("POST", base + "/echo", body=apps.pattern(2000 + n))
            assert response.version is Version.HTTP2
            return await response.read(1 << 20)

        results = await asyncio.gather(*(one(n) for n in range(50)))
        assert results == [apps.pattern(2000 + n) for n in range(50)]
        await app.stop()
        assert app.errors == []

    run(main())


def test_the_blocking_surface_speaks_https_too(certificates):
    server = sync.Server()
    address = server.bind_tls("127.0.0.1:0", server_tls(certificates))
    app = apps.SyncApp(server)
    client = sync.Client(ClientOptions(tls=client_tls(certificates)))
    response = client.request("GET", f"https://127.0.0.1:{address.port}/three")
    assert response.version is Version.HTTP2
    assert response.read(10) == b"abc"
    app.stop()
    assert app.errors == []


def test_a_certificate_of_another_authority_is_refused(certificates, run):
    async def main():
        server, app, address = await secured(certificates)
        client = weida_http.Client(ClientOptions(tls=client_tls(certificates, ca="other.pem")))
        with pytest.raises(weida_http.Tls):
            await client.request("GET", f"https://127.0.0.1:{address.port}/three")
        await app.stop()

    run(main())


def test_no_verification_accepts_any_certificate(certificates, run):
    async def main():
        server, app, address = await secured(certificates)
        client = weida_http.Client(ClientOptions(tls=client_tls(certificates, ca="other.pem", verify=False)))
        response = await client.request("GET", f"https://127.0.0.1:{address.port}/three")
        assert response.status == 200
        await app.stop()

    run(main())


def test_the_name_checked_is_the_host_of_the_url(certificates, run):
    """The `server` certificate carries `localhost` and 127.0.0.1; the
    `elsewhere` one only elsewhere.test, so the same URL host, 127.0.0.1, is
    accepted by the first server and refused by the second."""

    async def main():
        server, app, address = await secured(certificates)
        client = weida_http.Client(ClientOptions(tls=client_tls(certificates)))
        for host in ("127.0.0.1", "localhost"):
            assert (await client.request("GET", f"https://{host}:{address.port}/three")).status == 200
        await app.stop()

        server, app, address = await secured(certificates, name="elsewhere")
        with pytest.raises(weida_http.Tls):
            await client.request("GET", f"https://127.0.0.1:{address.port}/three")
        await app.stop()

    run(main())


def test_a_client_certificate_is_required_when_the_server_requires_one(certificates, run):
    async def main():
        server, app, address = await secured(
            certificates, client_ca=pem(certificates, "ca.pem"), client_auth=ClientAuth.REQUIRED
        )
        base = f"https://127.0.0.1:{address.port}"
        identity = (pem(certificates, "client.pem"), pem(certificates, "client.key"))

        with_one = weida_http.Client(ClientOptions(tls=client_tls(certificates, identity=identity)))
        assert (await with_one.request("GET", base + "/three")).status == 200

        without = weida_http.Client(ClientOptions(tls=client_tls(certificates)))
        with pytest.raises(weida_http.HttpError):
            response = await without.request("GET", base + "/three")
            await response.read(10)  # TLS 1.3 reports a refused certificate after the handshake
        await app.stop()

    run(main())


def test_an_anchor_file_is_read_when_the_options_are_built(certificates, run):
    async def main():
        server, app, address = await secured(certificates)
        client = weida_http.Client(ClientOptions(tls=ClientTls(str(certificates["ca.pem"]))))
        assert (await client.request("GET", f"https://127.0.0.1:{address.port}/three")).status == 200
        await app.stop()

    run(main())
    with pytest.raises(weida_http.Tls) as failed:
        ClientOptions(tls=ClientTls("/nonexistent/ca.pem"))
    assert "/nonexistent/ca.pem" in failed.value.cause


def test_a_server_needs_an_identity_it_can_use(run):
    async def main():
        server = weida_http.Server()
        with pytest.raises(weida_http.Tls):
            await server.bind_tls("127.0.0.1:0", ServerTls((b"not a chain", b"not a key")))
        with pytest.raises(weida_http.Tls):
            await server.bind_quic("127.0.0.1:0", ServerTls((b"not a chain", b"not a key")))

    run(main())


def test_https_without_tls_terms_is_refused_at_the_request(run):
    async def main():
        client = weida_http.Client()
        with pytest.raises(weida_http.Configuration):
            await client.request("GET", "https://127.0.0.1:1/")

    run(main())
