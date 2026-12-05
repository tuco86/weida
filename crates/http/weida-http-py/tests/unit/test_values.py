"""The value classes: fields, methods, statuses, versions, URLs."""

import pickle

import pytest

import weida_http
from weida_http import Fields, Method, Status, Url, Version


class TestFields:
    def test_names_are_case_insensitive_and_kept_lowercased(self):
        fields = Fields()
        fields.add("Content-Type", "text/plain")
        assert fields.get("CONTENT-type") == "text/plain"
        assert "content-TYPE" in fields
        assert list(fields) == [("content-type", "text/plain")]
        assert fields["Content-Type"] == "text/plain"

    def test_a_name_may_repeat_and_order_is_kept(self):
        fields = Fields([("set-cookie", "a=1"), ("accept", "*/*"), ("Set-Cookie", "b=2")])
        assert fields.get("set-cookie") == "a=1", "get is the first value"
        assert fields.get_all("SET-COOKIE") == ["a=1", "b=2"]
        assert [name for name, _ in fields] == ["set-cookie", "accept", "set-cookie"]
        assert len(fields) == 3

    def test_a_missing_name(self):
        fields = Fields({"a": "1"})
        assert fields.get("b") is None
        assert fields.get("b", "x") == "x"
        assert fields.get_all("b") == []
        assert "b" not in fields
        with pytest.raises(KeyError):
            fields["b"]

    def test_set_replaces_every_value_of_the_name(self):
        fields = Fields([("a", "1"), ("b", "x"), ("A", "2")])
        fields.set("a", "3")
        assert fields.get_all("a") == ["3"]
        assert fields.get("b") == "x"

    def test_remove_says_whether_there_was_one(self):
        fields = Fields({"a": "1"})
        assert fields.remove("A") is True
        assert fields.remove("a") is False
        assert len(fields) == 0

    def test_a_mapping_and_fields_convert(self):
        assert Fields({"a": "1", "b": b"2"}).raw() == [("a", b"1"), ("b", b"2")]
        original = Fields([("a", "1")])
        copy = Fields(original)
        copy.add("b", "2")
        assert len(original) == 1, "a copy is independent"
        assert original == Fields({"a": "1"})

    def test_values_are_octets_read_as_iso_8859_1(self):
        fields = Fields()
        fields.add("x", "caf\xe9")
        assert fields.raw() == [("x", b"caf\xe9")]
        assert fields.get("x") == "caf\xe9"
        fields.add("y", b"\xff\xfe")
        assert fields.get("y") == "\xff\xfe"
        with pytest.raises(ValueError):
            fields.add("z", "\u2603")

    def test_the_library_judges_what_the_wire_cannot_carry(self):
        fields = Fields()
        for name, value in (("bad name", "x"), ("", "x"), ("a", "line\r\nbreak"), ("a", " padded "), ("a", "nul\x00")):
            with pytest.raises(weida_http.EncodeError) as failed:
                fields.add(name, value)
            assert isinstance(failed.value, ValueError)
        assert len(fields) == 0, "a refused field is not added"
        with pytest.raises(weida_http.EncodeError):
            fields.set("bad name", "x")
        with pytest.raises(weida_http.EncodeError):
            Fields({"bad name": "x"})

    def test_a_wrong_kind_is_a_type_error(self):
        with pytest.raises(TypeError):
            Fields().add(1, "x")
        with pytest.raises(TypeError):
            Fields().add("a", 1)
        with pytest.raises(TypeError):
            Fields().add("a", None)
        with pytest.raises(TypeError):
            Fields(["not a pair"])

    def test_a_sensitive_value_never_prints(self):
        fields = Fields()
        fields.add("authorization", "Bearer secret", sensitive=True)
        fields.add("accept", "*/*")
        assert "secret" not in repr(fields)
        assert "<redacted>" in repr(fields)
        assert "*/*" in repr(fields)
        assert fields.get("authorization") == "Bearer secret", "the value is still there to send"

    def test_fields_compare_by_content_and_do_not_hash(self):
        assert Fields({"a": "1"}) == Fields([("A", "1")])
        assert Fields({"a": "1"}) != Fields({"a": "2"})
        with pytest.raises(TypeError):
            hash(Fields())


class TestMethod:
    def test_the_nine_constants_are_strings(self):
        assert Method.GET == "GET"
        assert isinstance(Method.POST, str)
        for name in ("GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE", "CONNECT"):
            assert getattr(Method, name) == name

    def test_any_token_is_a_method(self):
        assert Method("PROPFIND") == "PROPFIND"
        assert Method("get") == "get", "methods are case-sensitive tokens"
        assert repr(Method("M-SEARCH")) == "Method('M-SEARCH')"

    @pytest.mark.parametrize("bad", ["", "GE T", "GET\r\n", "G(T", "caf\xe9"])
    def test_a_non_token_is_refused_as_the_library_refuses_it(self, bad):
        with pytest.raises(weida_http.EncodeError):
            Method(bad)

    def test_a_non_string_is_a_type_error(self):
        with pytest.raises(TypeError):
            Method(b"GET")


class TestStatus:
    def test_the_six_constants_are_the_librarys(self):
        assert [int(s) for s in (Status.OK, Status.NO_CONTENT, Status.BAD_REQUEST, Status.NOT_FOUND, Status.INTERNAL_SERVER_ERROR, Status.NOT_IMPLEMENTED)] == [200, 204, 400, 404, 500, 501]
        assert Status.OK == 200

    @pytest.mark.parametrize(
        "code, informational, success, redirection",
        [(100, True, False, False), (199, True, False, False), (200, False, True, False), (299, False, True, False), (301, False, False, True), (404, False, False, False), (999, False, False, False)],
    )
    def test_a_status_is_classified_by_its_hundreds(self, code, informational, success, redirection):
        status = Status(code)
        assert (status.is_informational, status.is_success, status.is_redirection) == (informational, success, redirection)

    @pytest.mark.parametrize("code", [0, 99, 1000, -1])
    def test_a_status_outside_three_digits_is_refused(self, code):
        with pytest.raises(weida_http.ProtocolError):
            Status(code)

    def test_a_non_integer_is_a_type_error(self):
        for bad in ("200", 200.0, True):
            with pytest.raises(TypeError):
                Status(bad)


class TestVersionAndEnums:
    def test_a_version_is_spelled_as_httpx_spells_it(self):
        assert Version.HTTP11 == "HTTP/1.1"
        assert Version.HTTP2.value == "HTTP/2"
        assert Version.HTTP3 == "HTTP/3"

    def test_the_protocols_are_the_librarys_constants(self):
        from weida_http._native import lib

        assert [int(p) for p in weida_http.Protocol] == [lib.WEIDA_HTTP_PROTOCOL_AUTO, lib.WEIDA_HTTP_PROTOCOL_HTTP1, lib.WEIDA_HTTP_PROTOCOL_HTTP2, lib.WEIDA_HTTP_PROTOCOL_HTTP3]
        assert [int(a) for a in weida_http.ClientAuth] == [0, 1, 2]

    def test_the_default_limits_are_the_rust_librarys(self):
        # `Limits::DEFAULT`, asserted equal in the C crate.
        assert weida_http.DEFAULT_MAX_HEAD_BYTES == 64 * 1024
        assert weida_http.DEFAULT_MAX_FIELDS == 128
        assert weida_http.DEFAULT_MAX_CHUNK_LINE == 1024
        assert weida_http.DEFAULT_MAX_FRAME_SIZE == 16384


class TestUrl:
    def test_a_url_reads_back_its_parts_with_the_schemes_default_port(self):
        url = Url("http://example.test/a/b?c=d#frag")
        assert (url.scheme, url.host, url.port) == ("http", "example.test", 80)
        assert url.path_and_query == "/a/b?c=d", "a fragment is dropped"
        assert url.authority == "example.test"
        assert Url.parse("https://example.test").port == 443
        assert Url("https://example.test").path_and_query == "/"

    def test_a_port_that_is_not_the_default_is_in_the_authority(self):
        url = Url("http://127.0.0.1:8080/x")
        assert (url.port, url.authority) == (8080, "127.0.0.1:8080")
        assert str(url) == "http://127.0.0.1:8080/x"

    def test_an_ipv6_host_is_without_brackets_and_in_brackets_in_the_authority(self):
        url = Url("https://[::1]:8443/")
        assert url.host == "::1"
        assert url.authority == "[::1]:8443"

    @pytest.mark.parametrize("bad", ["ftp://example.test/", "http://user:pw@example.test/", "example.test", "http://exa mple.test/", ""])
    def test_a_url_the_client_cannot_request_is_refused_naming_the_rule(self, bad):
        with pytest.raises(weida_http.InvalidUrl) as failed:
            Url(bad)
        assert failed.value.cause

    def test_a_url_is_an_immutable_value(self):
        url = Url("http://example.test/")
        with pytest.raises(AttributeError):
            url.host = "other.test"
        assert url == Url("http://example.test/")
        assert hash(url) == hash(Url("http://example.test/"))
        assert repr(url) == "Url('http://example.test/')"

    def test_a_non_string_is_a_type_error(self):
        with pytest.raises(TypeError):
            Url(b"http://example.test/")


def test_a_bound_address_is_host_and_port():
    from weida_http._values import address_of

    assert address_of(80, "127.0.0.1:80") == weida_http.Address("127.0.0.1", 80)
    assert address_of(443, "[::1]:443") == ("::1", 443)
    assert address_of(1, None).port == 1


def test_values_survive_pickling():
    assert pickle.loads(pickle.dumps(Status(204))) == 204
    assert pickle.loads(pickle.dumps(Version.HTTP3)) is Version.HTTP3
