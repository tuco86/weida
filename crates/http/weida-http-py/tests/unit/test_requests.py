"""What the library refuses before a request reaches a connection, and what
the arguments refuse before the library sees them. Nothing here connects."""

import pytest

import weida_http
from weida_http import Fields, Url, sync

URL = "http://127.0.0.1:9/"


@pytest.fixture
def client():
    return sync.Client(context=weida_http.Context(worker_threads=1))


class TestTheLibraryRefuses:
    def test_a_method_that_is_not_a_token(self, client):
        with pytest.raises(weida_http.EncodeError) as failed:
            client.request("GE T", URL)
        assert isinstance(failed.value, ValueError)

    @pytest.mark.parametrize("url", ["ftp://127.0.0.1/", "127.0.0.1/", "http://user:pw@127.0.0.1/"])
    def test_a_url_the_client_cannot_request(self, client, url):
        with pytest.raises(weida_http.InvalidUrl):
            client.request("GET", url)

    def test_connect_is_a_method_and_is_refused_naming_the_feature(self, client):
        with pytest.raises(weida_http.Unsupported) as failed:
            client.request(weida_http.Method.CONNECT, URL)
        assert failed.value.condition == "CONNECT"

    def test_https_needs_tls_terms_on_the_options(self, client):
        with pytest.raises(weida_http.Configuration):
            client.request("GET", "https://127.0.0.1:1/")

    def test_a_connection_specific_field_is_refused(self, client):
        with pytest.raises(weida_http.Configuration):
            client.request("GET", URL, headers={"connection": "close"})

    def test_the_client_serves_on_after_refusals(self, client):
        for _ in range(2):
            with pytest.raises(weida_http.InvalidUrl):
                client.request("GET", "ftp://x/")

    def test_a_refused_open_is_refused_as_a_request_is(self, client):
        with pytest.raises(weida_http.InvalidUrl):
            client.open("PUT", "ftp://x/")


class TestTheArgumentsRefuse:
    def test_a_str_body_is_refused_because_the_encoding_is_the_callers(self, client):
        with pytest.raises(TypeError) as failed:
            client.request("POST", URL, body="text")
        assert "bytes-like" in str(failed.value)

    @pytest.mark.parametrize("kwargs", [{"headers": 1}, {"headers": "a: b"}, {"headers": [("a",)]}, {"body": 1}])
    def test_a_value_of_the_wrong_kind(self, client, kwargs):
        with pytest.raises(TypeError):
            client.request("GET", URL, **kwargs)

    def test_a_method_and_a_url_are_strings(self, client):
        with pytest.raises(TypeError):
            client.request(b"GET", URL)
        with pytest.raises(TypeError):
            client.request("GET", 1)
        with pytest.raises(ValueError):
            client.request("GE\0T", URL)

    def test_headers_are_fields_a_mapping_or_pairs_and_a_url_is_a_url(self, client):
        # Each of these reaches the library, which refuses the CONNECT.
        for headers in (Fields({"a": "1"}), {"a": "1"}, [("a", "1"), ("a", "2")], None):
            with pytest.raises(weida_http.Unsupported):
                client.request("CONNECT", Url(URL), headers=headers)

    def test_a_timeout_is_checked_before_anything_starts(self, client):
        with pytest.raises(ValueError):
            client.request("GET", URL, timeout=-1)
        with pytest.raises(TypeError):
            client.request("GET", URL, timeout="soon")

    def test_a_client_takes_options_or_none(self):
        sync.Client(None)
        with pytest.raises(TypeError):
            sync.Client("options")


class TestAServerNobodyBoundYet:
    def test_an_address_that_is_not_ip_and_port(self):
        server = sync.Server(context=weida_http.Context(worker_threads=1))
        for address in ("localhost:80", "127.0.0.1", ""):
            with pytest.raises(weida_http.InvalidArgument):
                server.bind_tcp(address)

    def test_an_address_is_text_or_a_pair(self):
        server = sync.Server(context=weida_http.Context(worker_threads=1))
        for address in (80, ("127.0.0.1",), ("127.0.0.1", "80"), None):
            with pytest.raises(TypeError):
                server.bind_tcp(address)

    def test_tls_terms_are_server_terms(self):
        server = sync.Server(context=weida_http.Context(worker_threads=1))
        for bind in (server.bind_tls, server.bind_quic):
            with pytest.raises(TypeError):
                bind("127.0.0.1:0", None)
            with pytest.raises(TypeError):
                bind("127.0.0.1:0", weida_http.ClientTls(verify=False))

    def test_an_accept_with_no_time_to_wait_times_out_and_loses_nothing(self):
        server = sync.Server(context=weida_http.Context(worker_threads=1))
        with pytest.raises(weida_http.Timeout):
            server.accept(timeout=0)
        with pytest.raises(weida_http.Timeout):
            server.accept(timeout=0)
        with pytest.raises(ValueError):
            server.accept(timeout=-1)
