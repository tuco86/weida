"""Options, limits and TLS terms: every refusal at construction."""

import pytest

import weida_http
from weida_http import ClientOptions, ClientTls, Limits, Protocol, ServerOptions, ServerTls

CHAIN = b"chain"


class TestClientOptions:
    def test_the_defaults_are_the_librarys(self):
        options = ClientOptions()
        assert options.protocol is None and options.tls is None and options.connect_timeout is None

    def test_every_setting_is_kept_as_written(self):
        options = ClientOptions(
            protocol=Protocol.HTTP2,
            connect_timeout=2.5,
            idle_timeout=30,
            max_idle_per_origin=2,
            max_resolved_addresses=4,
            stream_window=65535,
            connection_window=131070,
            limits=Limits(max_fields=16),
        )
        assert options.protocol is Protocol.HTTP2
        assert (options.connect_timeout, options.idle_timeout) == (2.5, 30)
        assert (options.max_idle_per_origin, options.max_resolved_addresses) == (2, 4)
        assert (options.stream_window, options.connection_window) == (65535, 131070)
        assert options.limits.max_fields == 16

    @pytest.mark.parametrize(
        "setting",
        [{"max_resolved_addresses": 0}, {"stream_window": 0}, {"connection_window": 0}, {"stream_window": 2**31}],
    )
    def test_the_library_refuses_options_that_cannot_work_naming_the_option(self, setting):
        (name,) = setting
        with pytest.raises(weida_http.Configuration) as failed:
            ClientOptions(**setting)
        assert name in failed.value.cause
        assert isinstance(failed.value, ValueError)

    def test_the_limits_are_validated_with_the_options(self):
        with pytest.raises(weida_http.Configuration):
            ClientOptions(limits=Limits(max_frame_size=100))
        with pytest.raises(weida_http.Configuration):
            ServerOptions(limits=Limits(max_frame_size=2**24))
        ClientOptions(limits=Limits(max_frame_size=16384))
        ClientOptions(limits=Limits(max_frame_size=2**24 - 1))

    @pytest.mark.parametrize(
        "setting, error",
        [
            ({"protocol": 2}, TypeError),
            ({"protocol": "http2"}, TypeError),
            ({"tls": "ca.pem"}, TypeError),
            ({"limits": {"max_fields": 1}}, TypeError),
            ({"connect_timeout": "soon"}, TypeError),
            ({"connect_timeout": -1}, ValueError),
            ({"connect_timeout": float("inf")}, ValueError),
            ({"max_idle_per_origin": -1}, ValueError),
            ({"max_idle_per_origin": 1.5}, TypeError),
            ({"stream_window": 2**32}, ValueError),
        ],
    )
    def test_a_value_of_the_wrong_kind_or_range_is_refused_where_it_is_written(self, setting, error):
        with pytest.raises(error):
            ClientOptions(**setting)

    def test_verifying_with_no_anchor_is_refused_where_the_options_are_built(self):
        with pytest.raises(weida_http.Tls) as failed:
            ClientOptions(tls=ClientTls())
        assert failed.value.cause

    def test_no_verification_needs_no_anchor(self):
        ClientOptions(tls=ClientTls(verify=False))

    def test_options_are_immutable(self):
        options = ClientOptions()
        with pytest.raises(AttributeError):
            options.protocol = Protocol.HTTP1


class TestServerOptions:
    def test_every_setting_is_kept_as_written(self):
        options = ServerOptions(
            max_connections=10,
            accept_queue=2,
            max_concurrent_streams=50,
            header_timeout=1.5,
            idle_timeout=20,
            close_timeout=0.5,
            stream_window=65535,
            connection_window=131070,
        )
        assert (options.max_connections, options.accept_queue, options.max_concurrent_streams) == (10, 2, 50)
        assert (options.header_timeout, options.idle_timeout, options.close_timeout) == (1.5, 20, 0.5)

    @pytest.mark.parametrize(
        "setting", [{"max_connections": 0}, {"accept_queue": 0}, {"max_concurrent_streams": 0}, {"stream_window": 0}]
    )
    def test_the_library_refuses_options_that_cannot_work_naming_the_option(self, setting):
        (name,) = setting
        with pytest.raises(weida_http.Configuration) as failed:
            ServerOptions(**setting)
        assert name.replace("_", " ") in failed.value.cause or name in failed.value.cause

    def test_a_server_takes_only_its_own_options(self):
        with pytest.raises(TypeError):
            weida_http.sync.Server(ClientOptions())
        with pytest.raises(TypeError):
            weida_http.sync.Client(ServerOptions())


class TestLimits:
    def test_the_default_is_none_for_every_bound(self):
        limits = Limits()
        assert (limits.max_head_bytes, limits.max_fields, limits.max_chunk_line, limits.max_frame_size) == (None, None, None, None)

    def test_a_bound_is_a_count(self):
        assert Limits(max_head_bytes=1024).max_head_bytes == 1024
        with pytest.raises(ValueError):
            Limits(max_fields=-1)
        with pytest.raises(TypeError):
            Limits(max_fields="many")
        with pytest.raises(ValueError):
            Limits(max_frame_size=2**32)


class TestTls:
    def test_client_terms_check_their_kinds(self):
        ClientTls(b"pem")
        ClientTls(["a.pem", b"pem"])
        with pytest.raises(TypeError):
            ClientTls(1)
        with pytest.raises(TypeError):
            ClientTls([1])
        with pytest.raises(TypeError):
            ClientTls(b"pem", identity=b"chain")
        with pytest.raises(TypeError):
            ClientTls(b"pem", identity=("chain", b"key"))

    def test_anchors_that_are_not_pem_are_refused_when_the_options_are_built(self):
        with pytest.raises(weida_http.Tls):
            ClientOptions(tls=ClientTls(b"this is not PEM"))

    def test_server_terms_check_their_kinds(self):
        with pytest.raises(TypeError):
            ServerTls("identity")
        with pytest.raises(TypeError):
            ServerTls((CHAIN, "key"))
        with pytest.raises(TypeError):
            ServerTls((CHAIN, b"key"), client_auth="required")
        with pytest.raises(TypeError):
            ServerTls((CHAIN, b"key"), client_ca=[1])

    def test_terms_have_no_server_name(self):
        # The name the certificate must carry is the host of each URL.
        assert not hasattr(ClientTls(verify=False), "server_name")
        with pytest.raises(TypeError):
            ClientTls(b"pem", server_name="example.test")
