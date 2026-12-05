"""What a connect and an attach refuse where they are configured, before any
socket is opened: every value of the options is checked by the library or by
this package, and the refusal names it. The synchronous surface is used
because a refusal needs no event loop."""

import pytest

import weida_amqp
from weida_amqp import sync
from weida_amqp._connection import _link_options
from weida_amqp._native import lib


def refused(**options):
    with pytest.raises(weida_amqp.Configuration) as raised:
        sync.connect("127.0.0.1", 1, **options)
    return str(raised.value)


class TestConnect:
    def test_a_frame_size_below_the_minimum_names_it(self):
        # 511 is below the 512 both peers MUST accept.
        assert "MIN-MAX-FRAME-SIZE" in refused(max_frame_size=511)

    def test_two_sasl_mechanisms_are_refused(self):
        assert "two different mechanisms" in refused(sasl_anonymous=True, sasl_user="x")
        assert "two different mechanisms" in refused(sasl_anonymous=True, sasl_external=True)
        assert "two different mechanisms" in refused(sasl_external="a", sasl_user="x", sasl_password="y")

    def test_plain_needs_both_a_username_and_a_password(self):
        assert "PLAIN needs both" in refused(sasl_user="x")
        assert "PLAIN needs both" in refused(sasl_password="y")

    def test_a_timeout_the_clock_cannot_express_is_an_exception(self):
        for bad in (-1, float("nan"), float("inf"), 1e30):
            with pytest.raises(ValueError):
                sync.connect("127.0.0.1", 9, handshake_timeout=bad)
        for name in ("close_budget", "write_timeout", "idle_time_out"):
            with pytest.raises(ValueError):
                sync.connect("127.0.0.1", 9, **{name: -1})
        with pytest.raises(TypeError):
            sync.connect("127.0.0.1", 9, handshake_timeout=True)

    def test_the_types_are_held(self):
        with pytest.raises(TypeError):
            sync.connect(b"127.0.0.1", 1)
        with pytest.raises(ValueError):
            sync.connect("127.0.0.1", 70000)
        with pytest.raises(ValueError):
            sync.connect("127.0.0.1", 1, worker_threads=0)
        with pytest.raises(TypeError):
            sync.connect("127.0.0.1", 1, worker_threads=1.5)
        with pytest.raises(ValueError):
            sync.connect("127.0.0.1", 1, channel_max=70000)
        with pytest.raises(TypeError, match="TlsClient"):
            sync.connect("127.0.0.1", 1, tls="ca.pem")
        with pytest.raises(TypeError, match="not one str"):
            sync.connect("127.0.0.1", 1, offered_capabilities="a")
        with pytest.raises(ValueError, match="null byte"):
            sync.connect("127.0.0.1", 1, container_id="a\0b")

    def test_a_tls_mode_outside_the_set_names_the_set(self):
        assert "layered" in refused(tls=weida_amqp.TlsClient(verify=False), tls_mode="starttls")

    def test_terms_without_a_mode_cannot_be_asked_for_and_a_mode_without_terms_is_refused(self):
        assert "TLS" in refused(tls_mode="direct")

    def test_the_defaults_are_the_librarys(self):
        assert weida_amqp.DEFAULT_MAX_FRAME_SIZE == lib.WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE == 131072
        assert weida_amqp.DEFAULT_IDLE_TIME_OUT == 60.0
        assert weida_amqp.PORT == 5672 and weida_amqp.SECURE_PORT == 5671


class TestAttach:
    """The link options of an attach, built and validated without a session."""

    def build(self, *args, **kwargs):
        options = _link_options(*args, **kwargs)
        lib.weida_amqp_link_options_drop(options)

    def default(self, **changes):
        arguments = dict(
            name="orders",
            role="sender",
            address="/queues/orders",
            snd_settle_mode=None,
            rcv_settle_mode=None,
            max_message_size=None,
            dynamic=False,
            source=None,
            target=None,
        )
        arguments.update(changes)
        return arguments

    def test_the_defaults_are_valid(self):
        self.build(**self.default())
        self.build(**self.default(role="receiver"))

    def test_a_role_outside_the_set_is_refused(self):
        with pytest.raises(weida_amqp.Configuration, match="sender, receiver"):
            self.build(**self.default(role="both"))

    def test_a_settle_mode_outside_the_set_is_refused_with_the_names(self):
        with pytest.raises(weida_amqp.Configuration, match="unsettled, settled, mixed"):
            self.build(**self.default(snd_settle_mode="sometimes"))
        with pytest.raises(weida_amqp.Configuration, match="first, second"):
            self.build(**self.default(rcv_settle_mode="third"))

    def test_every_settle_mode_is_accepted(self):
        for mode in ("unsettled", "settled", "mixed"):
            self.build(**self.default(snd_settle_mode=mode))
        for mode in ("first", "second"):
            self.build(**self.default(rcv_settle_mode=mode))

    def test_the_terminus_of_this_end_is_not_named_twice(self):
        with pytest.raises(ValueError):
            self.build(**self.default(target=weida_amqp.Target("x")))
        with pytest.raises(ValueError):
            self.build(**self.default(role="receiver", dynamic=True, source=weida_amqp.Source("x")))

    def test_a_terminus_of_the_wrong_kind_is_refused(self):
        with pytest.raises(TypeError, match="Source"):
            self.build(**self.default(address=None, source="q"))
        with pytest.raises(TypeError, match="Target"):
            self.build(**self.default(address=None, target="q"))

    def test_a_whole_terminus_and_the_other_end_s(self):
        self.build(
            **self.default(
                address=None,
                target=weida_amqp.Target("q", durable="configuration"),
                source=weida_amqp.Source("other"),
            )
        )
        self.build(**self.default(role="receiver", address=None, source=weida_amqp.Source(dynamic=True)))
