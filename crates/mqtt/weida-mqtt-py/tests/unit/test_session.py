"""A session before any connection: what it holds, and that it is the caller's
to drop."""

import pytest

import weida_mqtt


def test_a_fresh_session_is_empty():
    session = weida_mqtt.Session("c")
    assert session.client_id == "c"
    assert session.in_flight == 0
    assert session.awaiting_pubrel == 0
    assert session.is_empty
    assert session.subscriptions == []
    assert session.matching("a/b") == []


def test_the_limits_come_from_the_options():
    options = weida_mqtt.ConnectOptions("c", receive_maximum=7)
    session = weida_mqtt.Session("c", options)
    assert session.receive_maximum == 7
    assert session.send_quota == 7, "until a CONNACK declares the server's own"


def test_the_send_quota_is_held_to_the_librarys_ceiling():
    session = weida_mqtt.Session("c")
    assert session.receive_maximum == weida_mqtt.DEFAULT_RECEIVE_MAXIMUM
    assert session.send_quota == 1024


def test_a_connack_replaces_the_placeholder_and_the_own_number_stays():
    session = weida_mqtt.Session("c", weida_mqtt.ConnectOptions("c", receive_maximum=7))
    session._connected(20)
    assert session.send_quota == 20, "the server's number bounds this client's publishes"
    assert session.receive_maximum == 7, "and this client's own bounds the server's"


def test_a_session_can_be_cleared():
    weida_mqtt.Session("c").clear()


def test_a_dropped_session_is_refused_with_closed():
    session = weida_mqtt.Session("c")
    session.drop()
    with pytest.raises(weida_mqtt.Closed):
        session.in_flight
    session.drop()


def test_a_session_is_a_context_manager():
    with weida_mqtt.Session("c") as session:
        assert session.client_id == "c"
    with pytest.raises(weida_mqtt.Closed):
        session.client_id


def test_the_repr_names_the_session():
    assert "client_id='c'" in repr(weida_mqtt.Session("c"))
