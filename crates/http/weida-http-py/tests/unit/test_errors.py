"""The 14 variants of the Rust `Error` as exception classes: the family, the
mapping from what the library recorded, and the attributes every instance
carries."""

import pickle

import pytest

import weida_http
from weida_http import _errors
from weida_http._native import lib

# The Rust `Error` variants, by the class that carries each, in the library's
# code order (docs/c/http.md: codes 1 to 14).
VARIANTS = [
    "Io",
    "Runtime",
    "DecodeError",
    "EncodeError",
    "Tls",
    "Timeout",
    "ProtocolError",
    "Reset",
    "GoingAway",
    "ConnectionClosed",
    "TooLarge",
    "Unsupported",
    "Configuration",
    "InvalidUrl",
]

# What the C ABI adds: its own codes (R9).
ABI = ["InvalidArgument", "Closed", "Panic", "Interrupted"]


def family():
    """Every class below `HttpError`, transitively."""
    seen = set()
    todo = [weida_http.HttpError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_14_variants_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(VARIANTS) | set(ABI)


@pytest.mark.parametrize("name", VARIANTS + ABI)
def test_every_class_is_public_and_carries_its_name(name):
    cls = getattr(weida_http, name)
    assert issubclass(cls, weida_http.HttpError)
    raised = cls("why")
    assert raised.errno == name
    assert raised.cause == "why"
    assert str(raised) == "why"
    assert raised.condition is None and raised.os_errno is None
    assert raised.reason_code is None and raised.max is None


@pytest.mark.parametrize("name", ["EncodeError", "Configuration", "InvalidUrl", "InvalidArgument"])
def test_a_refusal_of_a_value_is_a_value_error_too(name):
    assert issubclass(getattr(weida_http, name), ValueError)


@pytest.mark.parametrize("name", ["Io", "Timeout", "Reset", "TooLarge", "ConnectionClosed", "DecodeError"])
def test_a_failure_of_the_exchange_is_not(name):
    assert not issubclass(getattr(weida_http, name), ValueError)


def test_every_code_of_the_header_has_a_class():
    codes = {name: getattr(lib, name) for name in dir(lib) if name.startswith("WEIDA_HTTP_E")}
    assert sorted(code for code in codes.values() if code < 100) == list(range(1, 15))
    for name, code in codes.items():
        assert _errors.class_of(code) is not weida_http.HttpError, name


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_http.TooLarge("past the cap")))
    assert type(revived) is weida_http.TooLarge
    assert revived.cause == "past the cap"


class TestMapping:
    """The class of a failure is chosen by the library's code."""

    @pytest.mark.parametrize(
        "constant, cls",
        [
            ("EIO", weida_http.Io),
            ("ETIMEOUT", weida_http.Timeout),
            ("EPROTOCOL", weida_http.ProtocolError),
            ("ERESET", weida_http.Reset),
            ("EGOING_AWAY", weida_http.GoingAway),
            ("ECONNECTION_CLOSED", weida_http.ConnectionClosed),
            ("ETOO_LARGE", weida_http.TooLarge),
            ("EUNSUPPORTED", weida_http.Unsupported),
            ("ECONFIGURATION", weida_http.Configuration),
            ("EINVALID_URL", weida_http.InvalidUrl),
            ("EAGAIN", weida_http.Timeout),
            ("EINTR", weida_http.Interrupted),
            ("EINVAL", weida_http.InvalidArgument),
            ("ECLOSED", weida_http.Closed),
            ("EPANIC", weida_http.Panic),
        ],
    )
    def test_a_code_is_its_class(self, constant, cls):
        assert _errors.class_of(getattr(lib, f"WEIDA_HTTP_{constant}")) is cls

    def test_a_code_the_header_does_not_have_is_the_base(self):
        failed = _errors.build(77, "unheard of")
        assert type(failed) is weida_http.HttpError
        assert failed.errno == "E77"

    def test_an_io_failure_keeps_the_os_error(self):
        failed = _errors.build(lib.WEIDA_HTTP_EIO, "refused", os_code=111)
        assert isinstance(failed, weida_http.Io) and failed.os_errno == 111

    def test_a_reset_keeps_the_code_and_a_too_large_the_cap(self):
        reset = _errors.build(lib.WEIDA_HTTP_ERESET, "reset", reason=8)
        assert isinstance(reset, weida_http.Reset) and reset.reason_code == 8
        large = _errors.build(lib.WEIDA_HTTP_ETOO_LARGE, "too large", maximum=4)
        assert isinstance(large, weida_http.TooLarge) and large.max == 4

    def test_the_condition_is_kept(self):
        failed = _errors.build(lib.WEIDA_HTTP_ETIMEOUT, "slow", condition="the TCP connect")
        assert failed.condition == "the TCP connect"


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_url_the_library_refuses_names_the_rule(self):
        with pytest.raises(weida_http.InvalidUrl) as failed:
            weida_http.Url("ftp://example.test/")
        assert failed.value.cause
        assert isinstance(failed.value, ValueError)

    def test_an_abi_code_reads_no_record(self):
        # An earlier failure of this thread must not leak into a code that
        # records nothing.
        with pytest.raises(weida_http.InvalidUrl):
            weida_http.Url("ftp://example.test/")
        failed = _errors.error(-lib.WEIDA_HTTP_ECLOSED)
        assert isinstance(failed, weida_http.Closed)
        assert "ftp" not in failed.cause

    def test_a_dropped_object_is_closed(self):
        client = weida_http.sync.Client()
        client.drop()
        with pytest.raises(weida_http.Closed):
            client.request("GET", "http://127.0.0.1:1/")
