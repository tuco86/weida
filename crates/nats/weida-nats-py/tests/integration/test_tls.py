"""TLS against a scripted peer that speaks TLS with Python's `ssl` and the
throwaway certificates of `tls_material`: what is trusted, what is refused,
and what the client says about it.

The peer sends an `INFO` that says `tls_required`, upgrades the connection in
place when the client starts the handshake, answers a `CONNECT` and a `PING`
and delivers a publication to an exact subscription. No `nats-server` is
involved, because the claim is the handshake.
"""

import ssl

import pytest

import tls_peer
import weida_nats
from weida_nats import sync


@pytest.fixture
def tls_server(certificates):
    """Starts a TLS peer; `require_client_certificate` makes it ask for one."""
    servers = []

    def start(require_client_certificate=False):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certificates["server.pem"], certificates["server.key"])
        if require_client_certificate:
            context.verify_mode = ssl.CERT_REQUIRED
            context.load_verify_locations(certificates["ca.pem"])
        server = tls_peer.Server(context)
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.close()


def pem(certificates, name):
    return certificates[name].read_bytes()


def connected(server, tls, **options):
    return sync.connect("127.0.0.1", server.port, tls=tls, **options)


def test_a_server_the_client_trusts_is_an_encrypted_connection(certificates, tls_server):
    server = tls_server()
    tls = weida_nats.TlsConfig(pem(certificates, "ca.pem"), server_name="localhost")
    nats = connected(server, tls)
    assert nats.state().name == "connected"
    assert nats.info().tls_required is True
    assert server.seen[0]["version"] in ("TLSv1.2", "TLSv1.3")
    assert server.failures == []
    nats.close()


def test_traffic_crosses_the_encrypted_connection(certificates, tls_server):
    server = tls_server()
    nats = connected(server, weida_nats.TlsConfig(pem(certificates, "ca.pem"), server_name="localhost"))
    orders = nats.subscribe("orders.created")
    nats.publish("orders.created", b"sealed")
    nats.flush()
    assert orders.next_msg(10.0).payload == b"sealed"
    nats.close()
    assert server.seen[0]["connect"]["protocol"] == 1


def test_the_same_connect_on_the_asyncio_surface(certificates, tls_server, run):
    server = tls_server()
    tls = weida_nats.TlsConfig(pem(certificates, "ca.pem"), server_name="localhost")

    async def scenario():
        nats = await weida_nats.connect("127.0.0.1", server.port, tls=tls)
        orders = await nats.subscribe("orders.created")
        await nats.publish("orders.created", b"sealed")
        assert (await orders.next()).payload == b"sealed"
        await nats.close()

    run(scenario())
    assert server.failures == []


def test_an_authority_is_a_path_or_a_list(certificates, tls_server):
    server = tls_server()
    ca_path = str(certificates["ca.pem"])
    for anchors in (ca_path, certificates["ca.pem"], [pem(certificates, "other.pem"), ca_path]):
        nats = connected(server, weida_nats.TlsConfig(anchors, server_name="localhost"))
        assert nats.state().is_usable
        nats.close()


def test_the_host_of_the_address_is_the_default_server_name(certificates, tls_server):
    # The certificate names 127.0.0.1, the host of the address.
    server = tls_server()
    nats = connected(server, weida_nats.TlsConfig(pem(certificates, "ca.pem")))
    assert nats.state().is_usable
    nats.close()


def test_the_options_server_name_is_the_name_when_the_terms_have_none(certificates, tls_server):
    server = tls_server()
    nats = connected(server, weida_nats.TlsConfig(pem(certificates, "ca.pem")), tls_server_name="localhost")
    assert nats.state().is_usable
    nats.close()


def test_a_missing_authority_file_is_refused(certificates, tls_server, tmp_path):
    server = tls_server()
    with pytest.raises(weida_nats.NatsError):
        connected(server, weida_nats.TlsConfig(str(tmp_path / "no-such-ca.pem")))


def test_verifying_with_no_authority_is_a_configuration_error(tls_server):
    server = tls_server()
    with pytest.raises(weida_nats.Configuration):
        connected(server, weida_nats.TlsConfig())


def test_a_server_of_another_authority_is_not_trusted(certificates, tls_server):
    server = tls_server()
    tls = weida_nats.TlsConfig(pem(certificates, "other.pem"), server_name="localhost")
    with pytest.raises(weida_nats.NatsError) as refused:
        connected(server, tls)
    assert "UnknownIssuer" in refused.value.cause


def test_a_certificate_for_another_name_is_not_accepted(certificates, tls_server):
    server = tls_server()
    tls = weida_nats.TlsConfig(pem(certificates, "ca.pem"), server_name="other.example")
    with pytest.raises(weida_nats.NatsError) as refused:
        connected(server, tls)
    assert "not valid for name" in refused.value.cause


def test_not_verifying_accepts_any_certificate(certificates, tls_server):
    server = tls_server()
    nats = connected(server, weida_nats.TlsConfig(verify=False))
    assert nats.state().is_usable
    nats.close()


def test_a_client_identity_is_presented_when_the_server_asks_for_one(certificates, tls_server):
    server = tls_server(require_client_certificate=True)
    tls = weida_nats.TlsConfig(
        pem(certificates, "ca.pem"),
        identity=(pem(certificates, "client.pem"), pem(certificates, "client.key")),
        server_name="localhost",
    )
    nats = connected(server, tls)
    subject = dict(entry[0] for entry in server.seen[0]["client_certificate"]["subject"])
    assert subject["commonName"] == "weida-nats-test-client"
    nats.close()


def test_without_the_identity_a_server_that_asks_for_one_refuses(certificates, tls_server):
    server = tls_server(require_client_certificate=True)
    tls = weida_nats.TlsConfig(pem(certificates, "ca.pem"), server_name="localhost")
    with pytest.raises(weida_nats.NatsError):
        connected(server, tls)


def test_a_private_key_that_is_not_a_key_is_refused(certificates, tls_server):
    server = tls_server()
    tls = weida_nats.TlsConfig(
        pem(certificates, "ca.pem"),
        identity=(pem(certificates, "client.pem"), b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
        server_name="localhost",
    )
    with pytest.raises(weida_nats.Configuration):
        connected(server, tls)


def test_a_server_that_demands_tls_is_a_named_failure_for_a_client_that_gave_none(tls_server):
    server = tls_server()
    with pytest.raises(weida_nats.TlsRequired):
        sync.connect("127.0.0.1", server.port)
