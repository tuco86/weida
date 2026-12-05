"""The SASL layer (Part 5 section 5.3) against a scripted peer that offers one
mechanism and reports what the client sent. EXTERNAL, which needs TLS to mean
anything, is in `test_tls.py`."""

import pytest

import weida_amqp
from peer import with_peer
from waits import within


async def serving(mechanism, seen):
    async def script(peer):
        seen.append(await peer.sasl(mechanism))
        await peer.handshake()
        await peer.expect_close()

    return await with_peer(script)


async def test_plain_sends_the_username_and_the_password():
    seen = []
    server, port = await serving("PLAIN", seen)
    async with server:
        connection = await within(
            "the connection",
            weida_amqp.connect("127.0.0.1", port, container_id="test", sasl_user="guest", sasl_password="s3cret"),
        )
        await connection.close()
    assert seen == [("PLAIN", b"\0guest\0s3cret")]


async def test_anonymous_sends_no_credentials():
    seen = []
    server, port = await serving("ANONYMOUS", seen)
    async with server:
        connection = await within(
            "the connection", weida_amqp.connect("127.0.0.1", port, container_id="test", sasl_anonymous=True)
        )
        await connection.close()
    assert seen[0][0] == "ANONYMOUS"


async def test_a_peer_that_offers_another_mechanism_is_a_named_failure():
    server, port = await serving("SCRAM-SHA-256", [])
    async with server:
        with pytest.raises(weida_amqp.NoSharedSaslMechanism):
            await within(
                "the refusal",
                weida_amqp.connect("127.0.0.1", port, container_id="test", sasl_user="guest", sasl_password="x"),
            )
