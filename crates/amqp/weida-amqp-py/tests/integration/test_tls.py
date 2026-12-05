"""TLS (`amqps`) against a scripted peer that speaks TLS with Python's `ssl`
and the throwaway certificates of `tls_material`, and the SASL mechanisms that
go with it: what is trusted, what is refused, and what the client says about
itself.

The peer answers the handshake and a `begin` and reads until the client goes;
no broker is involved, because the claim is the handshake. TLS reaches the
connection in the two ways of Part 5 section 5.2: `direct` (a pure TLS
listener, what `amqps` means) and `layered` (`AMQP %d2 1.0.0` in the clear,
then TLS on the same socket, then the protocol header again inside it).
"""

import asyncio
import ssl

import pytest

import weida_amqp
from peer import Peer, TLS_HEADER
from waits import within

needs_start_tls = pytest.mark.skipif(
    not hasattr(asyncio.StreamWriter, "start_tls"), reason="a layered TLS peer needs StreamWriter.start_tls (3.11+)"
)


def server_context(certificates, require_client_certificate=False):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificates["server.pem"], certificates["server.key"])
    if require_client_certificate:
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(certificates["ca.pem"])
    return context


class TlsPeer:
    """A listener of one kind (`direct` or `layered`) whose connections run
    `script(peer)` and note what the TLS layer saw."""

    def __init__(self, certificates, script, mode="direct", require_client_certificate=False, sasl=None):
        self.context = server_context(certificates, require_client_certificate)
        self.script = script
        self.mode = mode
        self.sasl = sasl
        self.seen = []
        self.failures = []
        self.server = None
        self.port = None

    async def _accept(self, reader, writer):
        try:
            if self.mode == "layered":
                assert await reader.readexactly(8) == TLS_HEADER
                writer.write(TLS_HEADER)
                await writer.drain()
                await writer.start_tls(self.context)
            ssl_object = writer.get_extra_info("ssl_object")
            self.seen.append(
                {
                    "version": ssl_object.version(),
                    "client_certificate": ssl_object.getpeercert(),
                }
            )
            peer = Peer(reader, writer)
            if self.sasl is not None:
                self.seen[-1]["sasl"] = await peer.sasl(self.sasl)
            await self.script(peer)
        except (ConnectionError, ssl.SSLError, asyncio.IncompleteReadError) as failed:
            self.failures.append(failed)
        finally:
            writer.close()

    async def __aenter__(self):
        self.server = await asyncio.start_server(
            self._accept,
            "127.0.0.1",
            0,
            ssl=self.context if self.mode == "direct" else None,
        )
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        self.server.close()
        await self.server.wait_closed()


async def serve_a_session(peer):
    await peer.handshake()
    await peer.answer_begin()
    await peer.expect_close()


def pem(certificates, name):
    return certificates[name].read_bytes()


async def connect(port, tls, **options):
    return await within(
        "the connection", weida_amqp.connect("127.0.0.1", port, container_id="tls", handshake_timeout=5.0, tls=tls, **options)
    )


async def test_a_server_the_client_trusts_is_an_encrypted_connection(certificates):
    async with TlsPeer(certificates, serve_a_session) as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"), server_name="localhost")
        connection = await connect(server.port, tls)
        await connection.begin()
        await connection.close()
    assert server.seen[0]["version"] in ("TLSv1.2", "TLSv1.3")
    assert server.failures == []


@needs_start_tls
async def test_layered_tls_is_negotiated_in_band(certificates):
    async with TlsPeer(certificates, serve_a_session, mode="layered") as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"), server_name="localhost")
        connection = await connect(server.port, tls, tls_mode="layered")
        await connection.begin()
        await connection.close()
    assert server.seen[0]["version"] in ("TLSv1.2", "TLSv1.3")
    assert server.failures == []


async def test_an_authority_is_a_path_or_a_list(certificates):
    ca_path = str(certificates["ca.pem"])
    async with TlsPeer(certificates, serve_a_session) as server:
        for anchors in (ca_path, certificates["ca.pem"], [pem(certificates, "other.pem"), ca_path]):
            connection = await connect(server.port, weida_amqp.TlsClient(anchors, server_name="localhost"))
            await connection.begin()
            await connection.close()
    assert len(server.seen) == 3


async def test_the_host_of_the_connection_is_the_default_server_name(certificates):
    # The certificate names 127.0.0.1, the host of the connection.
    async with TlsPeer(certificates, serve_a_session) as server:
        connection = await connect(server.port, weida_amqp.TlsClient(pem(certificates, "ca.pem")))
        await connection.begin()
        await connection.close()


async def test_a_server_of_another_authority_is_not_trusted(certificates):
    async with TlsPeer(certificates, serve_a_session) as server:
        tls = weida_amqp.TlsClient(pem(certificates, "other.pem"), server_name="localhost")
        with pytest.raises(weida_amqp.AmqpError) as refused:
            await connect(server.port, tls)
    assert "UnknownIssuer" in refused.value.cause


async def test_a_certificate_for_another_name_is_not_accepted(certificates):
    async with TlsPeer(certificates, serve_a_session) as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"), server_name="other.example")
        with pytest.raises(weida_amqp.AmqpError) as refused:
            await connect(server.port, tls)
    assert "not valid for name" in refused.value.cause


async def test_the_server_name_can_be_set_on_the_connection_instead(certificates):
    async with TlsPeer(certificates, serve_a_session) as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"))
        connection = await connect(server.port, tls, tls_server_name="localhost")
        await connection.begin()
        await connection.close()


async def test_not_verifying_accepts_any_certificate(certificates):
    async with TlsPeer(certificates, serve_a_session) as server:
        connection = await connect(server.port, weida_amqp.TlsClient(verify=False))
        await connection.begin()
        await connection.close()


async def test_verifying_with_no_authority_is_refused_before_a_socket_is_opened(certificates):
    with pytest.raises(weida_amqp.Configuration):
        await connect(1, weida_amqp.TlsClient())


async def test_a_missing_authority_file_is_refused(certificates, tmp_path):
    tls = weida_amqp.TlsClient(str(tmp_path / "no-such-ca.pem"))
    with pytest.raises(weida_amqp.AmqpError):
        await connect(1, tls)


async def test_a_private_key_that_is_not_a_key_is_refused(certificates):
    tls = weida_amqp.TlsClient(
        pem(certificates, "ca.pem"),
        identity=(pem(certificates, "client.pem"), b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    )
    with pytest.raises(weida_amqp.Configuration):
        await connect(1, tls)


async def test_a_mode_without_terms_is_refused(certificates):
    with pytest.raises(weida_amqp.Configuration):
        await within("the refusal", weida_amqp.connect("127.0.0.1", 1, tls_mode="direct"))


async def test_a_tls_mode_outside_the_set_is_refused():
    with pytest.raises(weida_amqp.Configuration) as refused:
        await weida_amqp.connect("127.0.0.1", 1, tls=weida_amqp.TlsClient(verify=False), tls_mode="starttls")
    assert "layered" in str(refused.value)


async def test_a_client_identity_is_presented_and_external_authenticates_with_it(certificates):
    async with TlsPeer(certificates, serve_a_session, require_client_certificate=True, sasl="EXTERNAL") as server:
        tls = weida_amqp.TlsClient(
            pem(certificates, "ca.pem"),
            identity=(pem(certificates, "client.pem"), pem(certificates, "client.key")),
            server_name="localhost",
        )
        connection = await connect(server.port, tls, sasl_external=True)
        await connection.begin()
        await connection.close()
    subject = dict(entry[0] for entry in server.seen[0]["client_certificate"]["subject"])
    assert subject["commonName"] == "weida-amqp-test-client"
    # EXTERNAL says "the identity is in the certificate", so it sends none.
    mechanism, response = server.seen[0]["sasl"]
    assert mechanism == "EXTERNAL"
    assert not response


async def test_an_external_authorization_identity_is_the_initial_response(certificates):
    async with TlsPeer(certificates, serve_a_session, sasl="EXTERNAL") as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"), server_name="localhost")
        connection = await connect(server.port, tls, sasl_external="alice")
        await connection.close()
    assert server.seen[0]["sasl"] == ("EXTERNAL", b"alice")


async def test_without_the_identity_a_server_that_asks_for_one_refuses(certificates):
    async with TlsPeer(certificates, serve_a_session, require_client_certificate=True) as server:
        tls = weida_amqp.TlsClient(pem(certificates, "ca.pem"), server_name="localhost")
        with pytest.raises(weida_amqp.AmqpError):
            await connect(server.port, tls)
