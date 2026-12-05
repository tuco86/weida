"""What a send puts on the wire and what a delivery makes of what arrives,
against a scripted peer: the sections of a message written by Python and read
by the library's decoder, and the sections a peer wrote read by Python.

The wire encoder of the peer (`peer.py`) is written by hand and independent of
the one in the package, so a delivery whose sections are hand-made octets is
read by a decoder that has never seen the package's encoder.
"""


import pytest

import weida_amqp
from peer import ACCEPTED, DATA, data_section, described, encode_binary, encode_string, encode_symbol, encode_uint, with_peer
from waits import within
from weida_amqp._values import decode_sections


async def attached_sender(port, **options):
    connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
    session = await connection.begin()
    return connection, await session.attach("orders", "sender", "/queues/orders", **options)


async def a_sender_that_hands_over_the_transfer(received):
    async def script(peer):
        await peer.handshake()
        await peer.answer_begin()
        await peer.answer_attach(role_is_sender=False)
        await peer.grant_credit(2)
        received.append(await peer.read_transfer())
        await peer.settle(ACCEPTED)
        await peer.expect_close()

    return await with_peer(script)


async def test_every_field_of_a_send_reaches_the_wire():
    received = []
    server, port = await a_sender_that_hands_over_the_transfer(received)
    async with server:
        connection, sender = await attached_sender(port)
        outcome = await within(
            "the outcome",
            sender.send(
                b"payload",
                durable=True,
                priority=6,
                subject="order",
                message_id="m-1",
                correlation_id=5,
                reply_to="/queues/replies",
                to="/queues/orders",
                content_type="application/octet-stream",
                group_id="g",
                group_sequence=1,
                application_properties={"tenant": "a", "retries": 2},
                message_annotations={"x-opt-route": "eu"},
            ),
        )
        assert outcome == "accepted"
        await connection.close()
    read = decode_sections(received[0])
    assert read.body == b"payload"
    assert read.header["durable"] is True and read.header["priority"] == 6
    assert read.properties["subject"] == "order"
    assert read.properties["message_id"] == "m-1"
    assert read.properties["correlation_id"] == 5
    assert read.properties["reply_to"] == "/queues/replies"
    assert read.properties["to"] == "/queues/orders"
    assert read.properties["group_id"] == "g"
    assert read.properties["group_sequence"] == 1
    assert read.application_properties == {"tenant": "a", "retries": 2}
    assert read.message_annotations == {"x-opt-route": "eu"}


async def test_a_message_built_once_is_sent_as_it_is():
    received = []
    server, port = await a_sender_that_hands_over_the_transfer(received)
    async with server:
        connection, sender = await attached_sender(port)
        message = weida_amqp.Message("text", text=True, subject="s")
        assert await within("the outcome", sender.send(message)) == "accepted"
        await connection.close()
    read = decode_sections(received[0])
    assert read.body == "text" and read.properties["subject"] == "s"


async def test_a_message_and_its_fields_are_not_both_given():
    server, port = await a_sender_that_hands_over_the_transfer([])
    async with server:
        connection, sender = await attached_sender(port)
        with pytest.raises(TypeError):
            await sender.send(weida_amqp.Message(b"x"), subject="late")
        with pytest.raises(TypeError, match="text=True"):
            await sender.send("a str")
        # The refused sends left the link as it was.
        assert await within("the outcome", sender.send(b"fine")) == "accepted"
        await connection.close()


async def test_send_nowait_returns_the_delivery_and_settled_waits_for_its_outcome():
    received = []
    server, port = await a_sender_that_hands_over_the_transfer(received)
    async with server:
        connection, sender = await attached_sender(port)
        delivery_id, tag, frames = await sender.send_nowait(b"x")
        assert delivery_id == 0 and isinstance(tag, bytes) and frames == 1
        outcome = await within("the outcome", sender.settled(delivery_id))
        assert outcome == "accepted"
        assert await sender.unsettled() == []
        await connection.close()


def message_sections(*sections):
    return b"".join(sections)


def header_section(durable):
    return described(0x70, [b"\x41" if durable else b"\x42"])


def properties_section(message_id, subject):
    return described(0x73, [encode_string(message_id), b"\x40", b"\x40", encode_string(subject)])


def application_properties_section():
    entries = encode_string("tenant") + encode_string("a") + encode_string("retries") + encode_uint(3)
    return b"\x00\x53\x74" + b"\xc1" + bytes([len(entries) + 1, 4]) + entries


def annotations_section(code, symbol, value):
    entries = encode_symbol(symbol) + encode_string(value)
    return b"\x00\x53" + bytes([code]) + b"\xc1" + bytes([len(entries) + 1, 2]) + entries


async def test_the_sections_a_peer_wrote_are_read_once_and_kept():
    payload = message_sections(
        header_section(True),
        annotations_section(0x71, "x-opt-hop", "one"),
        annotations_section(0x72, "x-opt-msg", "two"),
        properties_section("id-7", "greeting"),
        application_properties_section(),
        data_section(b"first "),
        b"\x00\x53" + bytes([DATA]) + encode_binary(b"second"),
    )

    async def script(peer):
        await peer.handshake()
        await peer.answer_begin()
        await peer.answer_attach(role_is_sender=True)
        await peer.read_performative()  # the flow
        await peer.send_transfer(payload, settled=True)
        await peer.expect_close()

    server, port = await with_peer(script)
    async with server:
        connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
        session = await connection.begin()
        receiver = await session.attach("invoices", "receiver", "/queues/invoices")
        await receiver.grant_credit(1)
        delivery = await within("a delivery", receiver.next_delivery())
        assert delivery.payload == payload
        assert delivery.body() == b"first second", "data sections are joined"
        assert delivery.header()["durable"] is True
        assert delivery.properties() == {"message_id": "id-7", "subject": "greeting"}
        assert delivery.application_properties() == {"tenant": "a", "retries": 3}
        assert delivery.delivery_annotations() == {"x-opt-hop": "one"}
        assert delivery.message_annotations() == {"x-opt-msg": "two"}
        assert delivery.footer() is None
        for method in ("body", "header", "properties", "application_properties", "message_annotations"):
            assert getattr(delivery, method)() is getattr(delivery, method)()
        assert delivery.delivery_tag == b"t-0"
        assert delivery.settled and delivery.message_format == 0
        await connection.close()


async def test_a_message_that_does_not_decode_is_a_decode_failure_and_stays_settleable():
    async def script(peer):
        await peer.handshake()
        await peer.answer_begin()
        await peer.answer_attach(role_is_sender=True)
        await peer.read_performative()  # the flow
        await peer.send_transfer(b"\x00\x53\x75\xa0\xff")  # a data section cut short
        await peer.expect_close()

    server, port = await with_peer(script)
    async with server:
        connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
        session = await connection.begin()
        receiver = await session.attach("invoices", "receiver", "/queues/invoices")
        await receiver.grant_credit(1)
        delivery = await within("a delivery", receiver.next_delivery())
        with pytest.raises(weida_amqp.Decode):
            delivery.body()
        with pytest.raises(weida_amqp.Decode):
            delivery.properties()
        await receiver.accept(delivery.delivery_id)
        await connection.close()


async def test_the_connection_reports_what_the_peer_opened_with():
    async def script(peer):
        await peer.handshake()
        await peer.expect_close()

    server, port = await with_peer(script)
    async with server:
        connection = await within("the connection", weida_amqp.connect("127.0.0.1", port, container_id="test"))
        remote = connection.remote()
        assert remote["container_id"] == "scripted-peer"
        assert remote["max_frame_size"] == 65536
        assert remote["channel_max"] == 15
        assert remote["idle_time_out"] is None
        assert connection.state() == "open" and connection.is_usable()
        assert repr(connection) == "<Connection open>"
        await connection.close()
        assert await within("the end", connection.closed()) == "closed"
        assert connection.state() == "closed" and not connection.is_usable()
