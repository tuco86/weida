"""The values a caller builds and reads: TLS terms, messages, broadcasts, the
protocol names."""

import pytest

import weida_nng
from weida_nng._native import lib

# A self-signed EC certificate made once for these tests (valid for a century):
# the library checks that a CA holds PEM certificates, and this is one.
CERTIFICATE = b"""-----BEGIN CERTIFICATE-----
MIIBczCCARigAwIBAgIUJxxy9F2cEc/t87YwZ1egYU1gPdUwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVzdDAgFw0yNjEyMDUwNTI4MzBa
GA8yMTI2MTExMTA1MjgzMFowHjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVz
dDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFnP6KVdVIGEjIaKM5Tj5Be+Gcgf
aBHsm9i9G9DTPP/Ij5W0BJGl5qOt15XauXQK9pi4GMzt1JYQtzHL1b6iPYmjMjAw
MB0GA1UdDgQWBBQ/brxWRsOV8jI84OwjJf9BW4T5+jAPBgNVHRMBAf8EBTADAQH/
MAoGCCqGSM49BAMCA0kAMEYCIQCPiN4OUfV9jpH+IMD8xXPA3y/DQibdoXY5ndwO
KStVWwIhAMgxBl7SGVJnH/5+q34KFiRNuwU8GFBZYyvsMRYwIq4D
-----END CERTIFICATE-----
"""


class TestTls:
    def test_the_default_is_required_authentication_and_nothing_else(self):
        tls = weida_nng.Tls()
        assert tls.auth_mode is weida_nng.AuthMode.REQUIRED
        assert (tls.ca, tls.cert, tls.server_name, tls.has_key) == (None, None, None, False)

    def test_the_modes_are_the_librarys_constants(self):
        assert int(weida_nng.AuthMode.NONE) == lib.WEIDA_NNG_TLS_AUTH_MODE_NONE
        assert int(weida_nng.AuthMode.OPTIONAL) == lib.WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL
        assert int(weida_nng.AuthMode.REQUIRED) == lib.WEIDA_NNG_TLS_AUTH_MODE_REQUIRED
        assert weida_nng.Tls(auth_mode=0).auth_mode is weida_nng.AuthMode.NONE
        with pytest.raises(ValueError, match="auth_mode"):
            weida_nng.Tls(auth_mode=7)

    def test_a_ca_that_holds_no_pem_certificate_is_refused_where_it_is_written(self):
        with pytest.raises(weida_nng.EINVAL):
            weida_nng.Tls(b"this is not a certificate")

    def test_a_ca_as_pem_bytes_or_a_list_of_them_is_accepted(self):
        assert weida_nng.Tls(CERTIFICATE).ca == CERTIFICATE
        both = weida_nng.Tls([CERTIFICATE, CERTIFICATE]).ca
        assert both.count(b"BEGIN CERTIFICATE") == 2

    def test_a_path_is_read_when_the_object_is_built(self, tmp_path):
        pem = tmp_path / "ca.pem"
        pem.write_bytes(CERTIFICATE)
        assert weida_nng.Tls(pem).ca == CERTIFICATE
        assert weida_nng.Tls(str(pem)).ca == CERTIFICATE
        with pytest.raises(FileNotFoundError):
            weida_nng.Tls(tmp_path / "missing.pem")

    def test_the_key_is_write_only(self):
        tls = weida_nng.Tls(cert=CERTIFICATE, key=b"-----BEGIN PRIVATE KEY-----\n")
        assert tls.has_key is True
        assert not hasattr(tls, "key"), "nothing reads the key back"
        assert "BEGIN" not in repr(tls)

    def test_the_server_name_is_a_string(self):
        assert weida_nng.Tls(server_name="localhost").server_name == "localhost"
        with pytest.raises(TypeError):
            weida_nng.Tls(server_name=7)

    def test_a_tls_is_an_immutable_value(self):
        with pytest.raises(AttributeError):
            weida_nng.Tls().server_name = "elsewhere"

    def test_options_carry_the_tls_they_were_given(self):
        tls = weida_nng.Tls(CERTIFICATE, server_name="localhost")
        assert weida_nng.SocketOptions(tls=tls).tls is tls


class TestMessage:
    def test_a_message_is_a_header_and_a_body(self):
        message = weida_nng.Message(b"body", header=b"\x00\x00\x00\x01")
        assert (message.header, message.body) == (b"\x00\x00\x00\x01", b"body")
        assert weida_nng.Message().body == b"" and weida_nng.Message().header == b""

    def test_messages_compare_by_value(self):
        assert weida_nng.Message(b"a", header=b"h") == weida_nng.Message(b"a", header=b"h")
        assert weida_nng.Message(b"a") != weida_nng.Message(b"a", header=b"h")

    def test_a_message_round_trips_through_the_library(self):
        message = weida_nng.Message(b"body", header=b"\x00\x00\x00\x07")
        assert weida_nng.Message._take(message._build()) == message
        assert weida_nng.Message._take(weida_nng.Message()._build()) == weida_nng.Message()


class TestBroadcast:
    def test_it_counts_both_numbers(self):
        broadcast = weida_nng.Broadcast(2, 1)
        assert (broadcast.queued, broadcast.dropped) == (2, 1)
        assert broadcast == weida_nng.Broadcast(2, 1)
        assert "queued=2" in repr(broadcast)

    def test_it_is_immutable(self):
        with pytest.raises(AttributeError):
            weida_nng.Broadcast(1, 0).queued = 5


class TestProtocols:
    def test_the_names_are_the_eleven_the_library_has(self):
        assert sorted(weida_nng.PROTOCOLS) == [
            "bus",
            "pair0",
            "pair1",
            "pub",
            "pull",
            "push",
            "rep",
            "req",
            "respondent",
            "sub",
            "surveyor",
        ]
        table = {lib.weida_nng_protocol_at(i) for i in range(lib.weida_nng_protocol_count())}
        assert table == set(weida_nng.PROTOCOLS.values())

    def test_the_constants_are_the_wire_values(self):
        assert weida_nng.PROTOCOLS["req"] == 0x30
        assert weida_nng.PROTOCOLS["rep"] == 0x31
        assert weida_nng.PROTOCOLS["pair1"] == 0x11
        assert weida_nng.PROTOCOLS["bus"] == 0x70
