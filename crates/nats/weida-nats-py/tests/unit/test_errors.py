"""The library's failures as exception classes: the family, the mapping from
what the library recorded, and the attributes every instance carries."""

import pickle

import pytest

import weida_nats
from weida_nats import _errors
from weida_nats._native import lib

# The variants of `weida_nats::Error`, in the library's order (codes 1 to 25).
LIBRARY = [
    "Io",
    "Runtime",
    "Decode",
    "Encode",
    "Protocol",
    "Server",
    "AuthenticationRequired",
    "NonceMissing",
    "Signature",
    "TlsRequired",
    "TlsUnsupported",
    "Tls",
    "PayloadTooLarge",
    "ControlLineTooLong",
    "HeadersUnsupported",
    "NoResponders",
    "RequestTimeout",
    "StaleConnection",
    "HandshakeTimeout",
    "WriteTimeout",
    "ConnectionGone",
    "TooManySubscriptions",
    "TooManyPendingRequests",
    "InvalidSubject",
    "Configuration",
]

# What the C ABI adds to the family the previous binding had: its own codes.
ABI = ["InvalidArgument", "Closed", "Panic", "Interrupted"]


def family():
    """Every class below `NatsError`, transitively."""
    seen, todo = set(), [weida_nats.NatsError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_librarys_enum_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(LIBRARY) | set(ABI)
    assert len(LIBRARY) == 25, "one class per variant of weida_nats::Error"


@pytest.mark.parametrize("name", LIBRARY + ABI)
def test_every_class_is_exported_and_derives_from_the_base(name):
    cls = getattr(weida_nats, name)
    assert issubclass(cls, weida_nats.NatsError)
    assert name in weida_nats.__all__
    assert cls.errno == name
    assert cls("why").errno == name


def test_the_two_failures_of_request_reply_are_distinct_classes():
    assert weida_nats.NoResponders is not weida_nats.RequestTimeout
    assert not issubclass(weida_nats.NoResponders, weida_nats.RequestTimeout)
    assert not issubclass(weida_nats.RequestTimeout, weida_nats.NoResponders)


def test_an_instance_carries_errno_cause_and_a_message():
    raised = weida_nats.PayloadTooLarge("17 octets is above the bound")
    assert raised.errno == "PayloadTooLarge"
    assert raised.cause == "17 octets is above the bound"
    assert str(raised) == "17 octets is above the bound"
    assert raised.condition is None
    assert raised.max is None
    assert raised.os_errno is None


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_nats.NoResponders("nobody")))
    assert type(revived) is weida_nats.NoResponders
    assert revived.cause == "nobody"


def test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error():
    assert issubclass(weida_nats.InvalidArgument, ValueError)
    assert issubclass(weida_nats.InvalidArgument, weida_nats.NatsError)


class TestMapping:
    """The class of a failure is chosen by the library's code."""

    @pytest.mark.parametrize("name", LIBRARY)
    def test_a_library_constant_is_the_class_of_its_name(self, name):
        # EIO -> Io, EAUTHENTICATION_REQUIRED -> AuthenticationRequired, ...
        constant = "WEIDA_NATS_E" + "".join(
            ("_" + c if c.isupper() and i else c).upper() for i, c in enumerate(name)
        )
        assert _errors.class_of(getattr(lib, constant)) is getattr(weida_nats, name), constant

    def test_the_codes_are_the_librarys_declaration_order(self):
        assert [_errors.class_of(code).__name__ for code in range(1, 26)] == LIBRARY

    def test_a_caller_s_own_wait_giving_up_is_a_request_timeout(self):
        # `EAGAIN` is not the library's `RequestTimeout` (a window that
        # closed) but means the same to the caller of a blocking receive.
        assert _errors.class_of(lib.WEIDA_NATS_EAGAIN) is weida_nats.RequestTimeout

    def test_the_other_abi_codes(self):
        assert _errors.class_of(lib.WEIDA_NATS_EINTR) is weida_nats.Interrupted
        assert _errors.class_of(lib.WEIDA_NATS_EINVAL) is weida_nats.InvalidArgument
        assert _errors.class_of(lib.WEIDA_NATS_ECLOSED) is weida_nats.Closed
        assert _errors.class_of(lib.WEIDA_NATS_EPANIC) is weida_nats.Panic

    def test_a_code_this_package_does_not_know_is_the_base_and_says_so(self):
        failed = _errors.build(4242, "from a newer library")
        assert type(failed) is weida_nats.NatsError
        assert failed.errno == "E4242"
        assert failed.cause == "from a newer library"

    def test_an_io_failure_carries_the_os_error(self):
        failed = _errors.build(lib.WEIDA_NATS_EIO, "refused", None, None, 111)
        assert isinstance(failed, weida_nats.Io)
        assert failed.os_errno == 111

    def test_the_bound_and_the_rule_are_attributes(self):
        failed = _errors.build(lib.WEIDA_NATS_EPAYLOAD_TOO_LARGE, "too large", None, 16)
        assert failed.max == 16
        failed = _errors.build(lib.WEIDA_NATS_EINVALID_SUBJECT, "bad", "an empty token")
        assert failed.condition == "an empty token"


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_refused_subject_carries_the_rule_it_broke(self):
        rc = lib.weida_nats_check_publish_subject(b"a..b")
        assert rc < 0
        with pytest.raises(weida_nats.InvalidSubject) as refused:
            _errors.check(rc)
        assert refused.value.cause
        assert refused.value.condition, "the library names the rule"

    def test_a_success_is_returned(self):
        assert _errors.check(lib.weida_nats_subject_matches(b"a.*", b"a.b")) == 1
        assert _errors.check(lib.weida_nats_subject_matches(b"a.*", b"a.b.c")) == 0

    def test_the_abi_codes_record_nothing_and_are_not_confused_with_an_earlier_failure(self):
        # An earlier failure of this thread leaves a record; the ABI's own
        # codes must not read it.
        lib.weida_nats_check_publish_subject(b"a..b")
        failed = _errors.error(-lib.WEIDA_NATS_EAGAIN)
        assert isinstance(failed, weida_nats.RequestTimeout)
        assert failed.condition is None
