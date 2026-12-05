"""TLS (`mqtts`) against a scripted peer that speaks TLS with Python's `ssl`
and the throwaway certificates of `tls_material`: what is trusted, what is
refused, and what the client says about it.

The peer answers a CONNECT with a CONNACK and reads until the client goes; no
broker is involved, because the claim is the handshake.
"""

import ssl

import pytest

import peer
import weida_mqtt
from weida_mqtt import sync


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
        seen = []

        def script(connection):
            kind, _, _ = connection.read()
            assert kind == peer.CONNECT
            seen.append(
                {"version": connection.conn.version(), "client_certificate": connection.conn.getpeercert()}
            )
            connection.send(peer.connack())
            connection.drain()

        server = peer.Server(script, lambda conn: context.wrap_socket(conn, server_side=True))
        server.seen = seen
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.close()


def pem(certificates, name):
    return certificates[name].read_bytes()


def connected(address, tls, client_id="tls-1"):
    context = sync.Context(worker_threads=1)
    options = weida_mqtt.ConnectOptions(client_id, tls=tls, connect_timeout=5.0)
    return context, *context.connect(address, options)


def test_a_server_the_client_trusts_is_an_encrypted_connection(certificates, tls_server):
    server = tls_server()
    tls = weida_mqtt.Tls(pem(certificates, "ca.pem"), server_name="localhost")
    context, client, _ = connected(server.address, tls)
    assert client.is_encrypted is True
    assert server.seen[0]["version"] in ("TLSv1.2", "TLSv1.3")
    assert server.failures == []
    client.disconnect()


def test_the_same_connect_on_the_asyncio_surface(certificates, tls_server, run):
    server = tls_server()
    tls = weida_mqtt.Tls(pem(certificates, "ca.pem"), server_name="localhost")

    async def scenario():
        context = weida_mqtt.Context(worker_threads=1)
        options = weida_mqtt.ConnectOptions("tls-async", tls=tls, connect_timeout=5.0)
        client, _ = await context.connect(server.address, options)
        assert client.is_encrypted is True
        await client.disconnect()

    run(scenario())


def test_an_authority_is_a_path_or_a_list(certificates, tls_server):
    server = tls_server()
    ca_path = str(certificates["ca.pem"])
    for anchors in (ca_path, certificates["ca.pem"], [pem(certificates, "other.pem"), ca_path]):
        _, client, _ = connected(server.address, weida_mqtt.Tls(anchors, server_name="localhost"))
        assert client.is_encrypted is True
        client.disconnect()


def test_the_host_of_the_address_is_the_default_server_name(certificates, tls_server):
    # The certificate names 127.0.0.1, the host of the address.
    server = tls_server()
    _, client, _ = connected(server.address, weida_mqtt.Tls(pem(certificates, "ca.pem")))
    assert client.is_encrypted is True
    client.disconnect()


def test_a_missing_authority_file_is_refused_at_construction(certificates, tmp_path):
    with pytest.raises(ValueError):
        weida_mqtt.ConnectOptions("c", tls=weida_mqtt.Tls(str(tmp_path / "no-such-ca.pem")))


def test_a_server_of_another_authority_is_not_trusted(certificates, tls_server):
    server = tls_server()
    tls = weida_mqtt.Tls(pem(certificates, "other.pem"), server_name="localhost")
    with pytest.raises(weida_mqtt.MqttError) as refused:
        connected(server.address, tls)
    assert isinstance(refused.value, weida_mqtt.Io)
    assert "UnknownIssuer" in refused.value.cause


def test_a_certificate_for_another_name_is_not_accepted(certificates, tls_server):
    server = tls_server()
    tls = weida_mqtt.Tls(pem(certificates, "ca.pem"), server_name="other.example")
    with pytest.raises(weida_mqtt.MqttError) as refused:
        connected(server.address, tls)
    assert isinstance(refused.value, weida_mqtt.Io)
    assert "not valid for name" in refused.value.cause


def test_not_verifying_accepts_any_certificate(certificates, tls_server):
    server = tls_server()
    _, client, _ = connected(server.address, weida_mqtt.Tls(verify=False))
    assert client.is_encrypted is True
    client.disconnect()


def test_a_client_identity_is_presented_when_the_server_asks_for_one(certificates, tls_server):
    server = tls_server(require_client_certificate=True)
    tls = weida_mqtt.Tls(
        pem(certificates, "ca.pem"),
        identity=(pem(certificates, "client.pem"), pem(certificates, "client.key")),
        server_name="localhost",
    )
    _, client, _ = connected(server.address, tls, "tls-identity")
    assert client.is_encrypted is True
    subject = dict(entry[0] for entry in server.seen[0]["client_certificate"]["subject"])
    assert subject["commonName"] == "weida-mqtt-test-client"
    client.disconnect()


def test_without_the_identity_a_server_that_asks_for_one_refuses(certificates, tls_server):
    server = tls_server(require_client_certificate=True)
    tls = weida_mqtt.Tls(pem(certificates, "ca.pem"), server_name="localhost")
    with pytest.raises(weida_mqtt.MqttError):
        connected(server.address, tls, "tls-no-identity")


def test_a_private_key_that_is_not_a_key_is_refused(certificates):
    tls = weida_mqtt.Tls(
        pem(certificates, "ca.pem"),
        identity=(pem(certificates, "client.pem"), b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    )
    with pytest.raises(ValueError):
        weida_mqtt.ConnectOptions("c", tls=tls)
