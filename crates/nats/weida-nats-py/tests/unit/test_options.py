"""`**options`: every keyword is read, an unknown one is refused, and the
library's own `validate` has the last word, all before anything is dialled."""

import pytest

import weida_nats
from weida_nats import _options, sync
from weida_nats._native import lib
from weida_nats._wait import held

PREFIX = "weida_nats_connection_options_set_"


def refused(**options):
    """The `Configuration` a refused option raises, from the one function both
    surfaces call."""
    with pytest.raises(weida_nats.Configuration) as raised:
        _options.native(options)
    return raised.value


def test_there_are_32_keywords():
    assert len(_options.KEYWORDS) == 32
    assert len(set(_options.KEYWORDS)) == 32


def test_every_c_setter_has_a_keyword_or_is_a_credential():
    """The C library's setters and this table cannot drift apart unnoticed."""
    setters = {name[len(PREFIX):] for name in dir(lib) if name.startswith(PREFIX)}
    credentials = {name for name in setters if name.startswith("credentials_")}
    mapped = {setter for setter, _ in _options._SETTERS.values()}
    assert setters - credentials == mapped


def test_an_unknown_keyword_names_itself_and_the_real_ones():
    failed = refused(ping_intervall=5.0)
    assert "ping_intervall" in failed.cause
    assert "ping_interval" in failed.cause


def test_no_responders_needs_headers():
    failed = refused(headers=False, no_responders=True)
    assert "no_responders" in failed.cause


@pytest.mark.parametrize(
    "options",
    [
        {"ping_interval": 0},
        {"max_pings_out": 0},
        {"handshake_timeout": 0.0},
        {"max_subscriptions": 0},
        {"subscription_queue": 0},
        {"refusal_queue": 0},
        {"refusal_queue": lib.WEIDA_NATS_MAX_REFUSAL_QUEUE + 1},
        {"max_inbound_payload": 0},
    ],
)
def test_the_librarys_validation_has_the_last_word(options):
    refused(**options)


def test_a_duration_is_seconds_and_a_bad_one_is_a_configuration_error():
    for bad in (-1.0, float("nan"), float("inf"), 1e30):
        refused(ping_interval=bad)
        refused(handshake_timeout=bad)
        refused(write_timeout=bad)


def test_an_unbounded_queue_is_a_configuration_error():
    refused(subscription_queue=2**62)
    refused(outgoing_queue=2**62)


def test_an_integer_is_held_to_its_c_type():
    refused(max_pings_out=2**32)
    refused(max_connect_urls=-1)
    with pytest.raises(TypeError):
        _options.native({"max_subscriptions": "many"})


def test_every_keyword_with_a_valid_value_builds():
    handle, signer = _options.native(
        {
            "name": "unit",
            "verbose": True,
            "pedantic": False,
            "headers": True,
            "no_responders": True,
            "echo": False,
            "require_tls": False,
            "tls_server_name": "localhost",
            "ping_interval": 30.0,
            "max_pings_out": 3,
            "inbox_prefix": "_INBOX.unit.",
            "max_subscriptions": 10,
            "max_pending_requests": 10,
            "subscription_queue": 8,
            "max_queued_bytes": 1024,
            "outgoing_queue": 8,
            "refusal_queue": 4,
            "max_connect_urls": 4,
            "max_header_entries": 4,
            "max_control_line": 4096,
            "max_inbound_control_line": 4096,
            "max_info_line": 4096,
            "max_inbound_payload": 4096,
            "handshake_timeout": 5.0,
            "write_timeout": 5.0,
            "max_resolved_addresses": 2,
        }
    )
    assert signer is None
    assert held(lib.weida_nats_connection_options_credentials_kind, handle) == lib.WEIDA_NATS_CREDENTIALS_NONE


def test_an_echo_of_none_sends_nothing():
    handle, _ = _options.native({"echo": None})
    assert held(lib.weida_nats_connection_options_validate, handle) == 0


class TestCredentials:
    """The forms are alternatives, and the one that was given is the one the
    library holds."""

    def kind(self, **options):
        handle, signer = _options.native(options)
        return held(lib.weida_nats_connection_options_credentials_kind, handle), signer

    def test_none_is_the_default(self):
        assert self.kind() == (lib.WEIDA_NATS_CREDENTIALS_NONE, None)

    def test_a_token(self):
        assert self.kind(token="s3cret") == (lib.WEIDA_NATS_CREDENTIALS_TOKEN, None)

    def test_a_user_and_a_password(self):
        assert self.kind(user="u", password="p") == (lib.WEIDA_NATS_CREDENTIALS_USER_PASSWORD, None)

    def test_a_jwt_without_a_signer_signs_nothing(self):
        assert self.kind(jwt="eyJ") == (lib.WEIDA_NATS_CREDENTIALS_JWT, None)

    def test_a_jwt_with_a_signer_signs_the_nonce(self):
        def sign(nonce):
            return "signature"

        assert self.kind(jwt="eyJ", signer=sign) == (lib.WEIDA_NATS_CREDENTIALS_JWT, sign)

    def test_an_nkey_always_signs(self):
        def sign(nonce):
            return ("signature", "UKEY")

        assert self.kind(nkey_signer=sign) == (lib.WEIDA_NATS_CREDENTIALS_NKEY, sign)

    def test_two_forms_are_a_contradiction_not_a_keyword_order(self):
        refused(token="t", user="u", password="p")
        refused(token="t", jwt="eyJ")
        refused(jwt="eyJ", nkey_signer=lambda nonce: "x")

    def test_a_user_without_a_password_is_refused(self):
        assert "together" in refused(user="u").cause
        refused(password="p")

    def test_a_signer_without_a_jwt_is_refused(self):
        assert "jwt" in refused(signer=lambda nonce: "x").cause

    def test_a_signer_must_be_callable(self):
        with pytest.raises(TypeError, match="callable"):
            _options.native({"nkey_signer": "not callable"})


class TestBothSurfacesRefuseBeforeDialling:
    """No server is listening and none is needed: the refusal comes first."""

    def test_the_synchronous_connect(self):
        with pytest.raises(weida_nats.Configuration) as raised:
            sync.connect("127.0.0.1", 1, ping_intervall=5.0)
        assert "ping_intervall" in raised.value.cause

    def test_the_asynchronous_connect_is_a_coroutine_that_refuses_when_driven(self):
        coroutine = weida_nats.connect("127.0.0.1", 1, subscription_queue=2**62)
        with pytest.raises(weida_nats.Configuration):
            coroutine.send(None)

    def test_tls_must_be_the_terms_class(self):
        with pytest.raises(TypeError, match="TlsConfig"):
            sync.connect("127.0.0.1", 1, tls="not terms")
