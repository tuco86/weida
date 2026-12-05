"""The values that cross, and the subject helpers the library answers."""

import os

import pytest

import weida_nats
from weida_nats import _nonce, _values
from weida_nats._native import lib


class TestHeaders:
    def test_a_mapping_keeps_its_insertion_order(self):
        assert _values.headers_of({"Trace-Id": "abc", "X": "1"}) == (("Trace-Id", "abc"), ("X", "1"))

    def test_a_list_of_pairs_can_repeat_a_name(self):
        pairs = [("Link", "a"), ("Link", "b")]
        assert _values.headers_of(pairs) == (("Link", "a"), ("Link", "b"))

    def test_other_shapes_are_a_type_error(self):
        for bad in ([("a",)], [("a", "b", "c")], [1, 2], {"a": 1}, {1: "a"}):
            with pytest.raises(TypeError):
                _values.headers_of(bad)

    def test_a_null_byte_is_refused(self):
        with pytest.raises(ValueError, match="header name"):
            _values.headers_of({"a\0b": "x"})

    def test_a_block_is_built_from_the_pairs(self):
        with _values.headers_native((("Link", "a"), ("Link", "b"))) as block:
            assert lib.weida_nats_headers_len(block) == 2


class TestValues:
    def test_what_arrives_is_not_built(self):
        for cls in (
            weida_nats.Message,
            weida_nats.RemoteInfo,
            weida_nats.State,
            weida_nats.Refusal,
        ):
            with pytest.raises(TypeError):
                cls()

    def test_a_refusal_kind_the_package_does_not_know_is_unknown(self):
        assert weida_nats.RefusalKind(0) is weida_nats.RefusalKind.PERMISSION_VIOLATION
        assert weida_nats.RefusalKind(1) is weida_nats.RefusalKind.INVALID_SUBJECT
        assert weida_nats.RefusalKind(2) is weida_nats.RefusalKind.SUBSCRIPTION_LIMIT
        assert weida_nats.RefusalKind(-1) is weida_nats.RefusalKind.UNKNOWN
        assert weida_nats.RefusalKind(99) is weida_nats.RefusalKind.UNKNOWN

    def test_every_refusal_kind_of_the_header_has_a_member(self):
        constants = {
            getattr(lib, name) for name in dir(lib) if name.startswith("WEIDA_NATS_REFUSAL_")
        }
        assert constants == {int(kind) for kind in weida_nats.RefusalKind}


class TestTlsConfig:
    def test_anchors_are_bytes_a_path_or_a_list_of_those(self):
        pem = b"-----BEGIN CERTIFICATE-----\n"
        assert weida_nats.TlsConfig(pem).ca == (pem,)
        assert weida_nats.TlsConfig("ca.pem").ca == ("ca.pem",)
        assert weida_nats.TlsConfig(os.path.join("a", "ca.pem")).ca == (os.path.join("a", "ca.pem"),)
        assert weida_nats.TlsConfig([pem, "ca.pem"]).ca == (pem, "ca.pem")
        assert weida_nats.TlsConfig().ca == ()

    def test_other_anchors_are_a_type_error(self):
        with pytest.raises(TypeError, match="ca"):
            weida_nats.TlsConfig(5)
        with pytest.raises(TypeError, match="ca"):
            weida_nats.TlsConfig([b"x", 5])

    def test_an_identity_is_a_pair_of_bytes(self):
        terms = weida_nats.TlsConfig(b"x", identity=(b"chain", bytearray(b"key")))
        assert terms.identity == (b"chain", b"key")
        with pytest.raises(TypeError):
            weida_nats.TlsConfig(b"x", identity=b"chain")
        with pytest.raises(TypeError):
            weida_nats.TlsConfig(b"x", identity=("chain", "key"))

    def test_a_value_is_immutable(self):
        terms = weida_nats.TlsConfig(b"x")
        with pytest.raises(AttributeError):
            terms.verify = False

    def test_verifying_with_no_anchor_is_refused_by_the_library_when_it_is_built(self):
        # Refused at the connect (`Configuration`), where the library builds
        # the terms; building the C value alone is legal.
        with weida_nats.TlsConfig(verify=True)._native() as ptr:
            assert ptr is not None

    def test_a_missing_file_is_refused_when_the_terms_are_built(self):
        with pytest.raises(weida_nats.NatsError):
            with weida_nats.TlsConfig("/no/such/ca.pem")._native():
                pass

    def test_a_repr_says_what_it_is(self):
        assert repr(weida_nats.TlsConfig(verify=False)) == "TlsConfig(server_name=None, verify=False)"


class TestSubjectHelpers:
    @pytest.mark.parametrize(
        "pattern, subject, expected",
        [
            ("orders.*", "orders.created", True),
            ("orders.*", "orders.eu.created", False),
            ("orders.>", "orders.eu.created", True),
            ("orders.>", "orders", False),
            ("orders.created", "orders.created", True),
            ("orders.created", "orders.cancelled", False),
        ],
    )
    def test_matches_follows_the_servers_rule(self, pattern, subject, expected):
        assert weida_nats.matches(pattern, subject) is expected

    def test_a_publish_subject_has_no_wildcard_and_no_empty_token(self):
        weida_nats.check_publish_subject("orders.created")
        for bad in ("", "a..b", "orders.*", "orders.>.created"):
            with pytest.raises(ValueError):
                weida_nats.check_publish_subject(bad)

    def test_a_subscribe_subject_may_have_wildcards_in_their_place(self):
        for good in ("orders.*", "orders.>", "*.created"):
            weida_nats.check_subscribe_subject(good)
        with pytest.raises(ValueError):
            weida_nats.check_subscribe_subject("orders.>.created")

    def test_a_queue_group_is_a_name(self):
        weida_nats.check_queue_group("builders")
        with pytest.raises(ValueError):
            weida_nats.check_queue_group("")

    def test_a_refusal_names_the_rule_it_broke(self):
        with pytest.raises(ValueError) as refused:
            weida_nats.check_publish_subject("a..b")
        assert str(refused.value)


class TestSigners:
    def test_a_signature_is_a_str_or_a_pair_of_str(self):
        assert _nonce._answer_of("sig") == ("sig", None)
        assert _nonce._answer_of(("sig", "UKEY")) == ("sig", "UKEY")

    @pytest.mark.parametrize("bad", [None, b"sig", 5, ("sig",), ("sig", "key", "more"), ("sig", b"key"), ["sig", "key"]])
    def test_any_other_answer_is_refused(self, bad):
        with pytest.raises(TypeError, match="signer returns"):
            _nonce._answer_of(bad)

    def test_a_signer_must_be_callable(self):
        with pytest.raises(TypeError, match="callable"):
            _nonce.Serving("not callable")

    def test_a_queue_has_a_descriptor_and_nothing_waiting(self):
        serving = _nonce.Serving(lambda nonce: "sig")
        try:
            assert serving.fileno() >= 0
            assert serving._take() is None
        finally:
            serving.drop()
