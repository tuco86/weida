"""Options: honoured, or refused where they are written.

The rule is 0013 section 4.4 item 4, nothing is silently ignored, and the claim
these tests make is that the refusal happens at *configuration time*, which is
the only moment it is useful. A depth past the ceiling, a `max_ttl` of zero, a
duration no clock can hold: each fails at the line that writes it, not at the
first send. What a socket type refuses when it is opened is in
`tests/integration/test_options.py`.
"""

import pytest

import weida_nng


def test_the_option_table_answers_for_every_name_it_carries():
    assert len(weida_nng.OPTIONS) >= 50
    for row in weida_nng.OPTIONS:
        assert row.name.startswith("NNG_OPT_")
        assert row.note, f"{row.name} has no note"
        assert row.scope in {"socket", "dialer", "listener", "pipe", "transport"}
        if row.honoured:
            assert row.refusal is None
            assert row.honoured_by
        else:
            assert row.refusal, f"{row.name} is refused without a reason"
            assert row.honoured_by is None


def test_the_table_is_the_librarys_fifty_rows_honoured_and_refused():
    honoured = [row for row in weida_nng.OPTIONS if row.honoured]
    assert (len(honoured), len(weida_nng.OPTIONS) - len(honoured)) == (34, 16)


def test_a_name_nng_does_not_have_is_not_in_the_table():
    assert weida_nng.option("NNG_OPT_RECVMAXSZ").honoured
    assert weida_nng.option("NNG_OPT_INVENTED") is None


def test_a_refused_option_says_why():
    zerotier = weida_nng.option("NNG_OPT_ZT_HOME")
    assert not zerotier.honoured
    assert "experimental" in zerotier.refusal

    websocket = weida_nng.option("NNG_OPT_WS_PROTOCOL")
    assert not websocket.honoured
    assert "transport" in websocket.refusal


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_ttl": 0},
        {"max_ttl": 256},
        {"max_pipes": 0},
        {"send_depth": weida_nng.MAX_QUEUE_DEPTH + 1},
        {"recv_depth": weida_nng.MAX_QUEUE_DEPTH + 1},
        {"handshake_timeout": 0.0},
        {"max_addresses": 0},
        {"max_pipes_per_peer": 0},
        {"max_tls_handshakes": 0},
        {"message_timeout": 0.0},
        {"idle_timeout": 0.0},
    ],
)
def test_an_impossible_configuration_is_refused_at_configuration_time(kwargs):
    with pytest.raises(weida_nng.EINVAL) as refused:
        weida_nng.SocketOptions(**kwargs)
    assert refused.value.errno == "EINVAL"


def test_a_negative_duration_is_not_a_duration():
    with pytest.raises(weida_nng.EINVAL):
        weida_nng.SocketOptions(recv_timeout=-1.0)


def test_the_connection_bounds_default_to_the_librarys_own_and_are_settable():
    defaults = weida_nng.SocketOptions()
    assert defaults.max_pipes_per_peer == 256
    assert defaults.message_timeout is None and defaults.idle_timeout is None

    tuned = weida_nng.SocketOptions(
        max_pipes_per_peer=8,
        max_tls_handshakes=4,
        message_timeout=2.5,
        idle_timeout=30.0,
    )
    assert tuned.max_pipes_per_peer == 8
    assert tuned.max_tls_handshakes == 4
    assert tuned.message_timeout == 2.5
    assert tuned.idle_timeout == 30.0


def test_the_defaults_are_the_librarys_own_numbers():
    defaults = weida_nng.SocketOptions()
    assert defaults.recv_max_size == weida_nng.DEFAULT_RECV_MAX_SIZE
    assert defaults.max_pipes == weida_nng.DEFAULT_MAX_PIPES
    assert defaults.survey_time == weida_nng.DEFAULT_SURVEY_TIME
    assert defaults.resend_time == weida_nng.DEFAULT_RESEND_TIME
    assert defaults.sub_prefer_new is True
    assert defaults.send_timeout is None, "NNG's default is to wait forever"
    assert weida_nng.NNG_MAX_TTL == 15 and weida_nng.SPEC_MAX_TTL == 255


def test_every_option_is_read_back_as_written():
    """The attributes are the library's values, so the six that the previous
    binding had no getter for are readable too."""
    options = weida_nng.SocketOptions(
        recv_max_size=4096,
        send_depth=16,
        recv_depth=32,
        send_timeout=1.5,
        recv_timeout=2.5,
        reconnect_min=0.25,
        reconnect_max=4.0,
        max_pipes=64,
        handshake_timeout=3.0,
        max_addresses=4,
        max_pipes_per_peer=8,
        max_tls_handshakes=2,
        message_timeout=5.0,
        idle_timeout=60.0,
        sub_prefer_new=False,
        resend_time=7.0,
        max_ttl=4,
        survey_time=0.5,
        subscribe=[b"a", b"b"],
    )
    assert (options.recv_max_size, options.send_depth, options.recv_depth) == (4096, 16, 32)
    assert (options.send_timeout, options.recv_timeout) == (1.5, 2.5)
    assert (options.reconnect_min, options.reconnect_max, options.handshake_timeout) == (0.25, 4.0, 3.0)
    assert (options.max_pipes, options.max_addresses, options.max_pipes_per_peer) == (64, 4, 8)
    assert (options.max_tls_handshakes, options.message_timeout, options.idle_timeout) == (2, 5.0, 60.0)
    assert (options.sub_prefer_new, options.resend_time, options.max_ttl, options.survey_time) == (False, 7.0, 4, 0.5)
    assert options.subscribe == (b"a", b"b")
    assert options.tls is None


def test_one_prefix_or_a_list_of_them_is_a_subscription():
    assert weida_nng.SocketOptions(subscribe=b"weather.").subscribe == (b"weather.",)
    assert weida_nng.SocketOptions(subscribe=[b"a", bytearray(b"b")]).subscribe == (b"a", b"b")
    assert weida_nng.SocketOptions().subscribe == ()
    with pytest.raises(TypeError):
        weida_nng.SocketOptions(subscribe="weather.")


def test_options_are_immutable_values():
    options = weida_nng.SocketOptions()
    with pytest.raises(AttributeError):
        options.max_ttl = 3


def test_tls_must_be_a_tls():
    with pytest.raises(TypeError):
        weida_nng.SocketOptions(tls="ca.pem")


@pytest.mark.parametrize("seconds", [float("nan"), float("inf"), -1.0, 1e30])
def test_a_timeout_no_duration_can_hold_is_einval_not_a_panic(seconds):
    with pytest.raises(weida_nng.EINVAL):
        weida_nng.SocketOptions(recv_timeout=seconds)


def test_a_duration_that_is_not_a_number_is_a_type_error():
    with pytest.raises(TypeError):
        weida_nng.SocketOptions(recv_timeout="soon")
    with pytest.raises(TypeError):
        weida_nng.SocketOptions(recv_timeout=True)


def test_a_negative_close_budget_is_einval_not_a_panic():
    with pytest.raises(weida_nng.EINVAL):
        weida_nng.Context(close_budget=-1)


def test_a_context_of_no_worker_threads_is_refused_by_the_library():
    with pytest.raises(weida_nng.EINVAL):
        weida_nng.Context(worker_threads=0)


def test_an_endpoint_option_is_a_receive_limit_or_nothing():
    assert weida_nng.EndpointOptions().recv_max_size is None
    assert weida_nng.EndpointOptions(recv_max_size=64).recv_max_size == 64
    with pytest.raises(ValueError):
        weida_nng.EndpointOptions(recv_max_size=-1)
