"""NNG's errno vocabulary as exception classes: the family, the mapping from
what the library recorded, and the attributes every instance carries."""

import pickle

import pytest

import weida_nng
from weida_nng import _errors
from weida_nng._native import ffi, lib

# The 23 names of the previous binding, each its own class under `NngError`.
NNG = [
    "ESTATE",
    "ETIMEDOUT",
    "ECLOSED",
    "EMSGSIZE",
    "ECONNREFUSED",
    "ECONNABORTED",
    "ECONNRESET",
    "EUNREACHABLE",
    "EADDRINUSE",
    "EADDRINVAL",
    "ENOTSUP",
    "EINVAL",
    "EAGAIN",
    "EPROTO",
    "EPEERAUTH",
    "EPERM",
    "ENOENT",
    "EREADONLY",
    "EWRITEONLY",
    "ECANCELED",
    "EINTR",
    "ENOFILES",
    "ESYSERR",
]

# What the C ABI adds: its own codes that have no NNG name.
ABI = ["InvalidArgument", "Closed", "Panic"]


def family():
    """Every class below `NngError`, transitively."""
    seen, todo = set(), [weida_nng.NngError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_23_classes_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(NNG) | set(ABI)
    assert len(NNG) == 23


@pytest.mark.parametrize("name", NNG + ABI)
def test_a_class_is_named_for_its_errno_and_exported(name):
    cls = getattr(weida_nng, name)
    assert issubclass(cls, weida_nng.NngError)
    assert cls.errno == name
    assert name in weida_nng.__all__
    assert cls("why").errno == name


def test_an_instance_carries_errno_cause_and_a_message():
    raised = weida_nng.ESTATE("no request is outstanding")
    assert raised.errno == "ESTATE"
    assert raised.cause == "no request is outstanding"
    assert str(raised) == "no request is outstanding"
    assert raised.condition is None


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_nng.ETIMEDOUT("nothing came")))
    assert type(revived) is weida_nng.ETIMEDOUT
    assert revived.cause == "nothing came"


def test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error():
    assert issubclass(weida_nng.InvalidArgument, ValueError)
    assert issubclass(weida_nng.InvalidArgument, weida_nng.NngError)


class TestMapping:
    """The class of a failure is chosen by the library's code."""

    def test_the_four_names_that_read_like_an_abi_code_are_the_nng_names(self):
        assert _errors.class_of(lib.WEIDA_NNG_EOBJECT_CLOSED) is weida_nng.ECLOSED
        assert _errors.class_of(lib.WEIDA_NNG_EINVALID_VALUE) is weida_nng.EINVAL
        assert _errors.class_of(lib.WEIDA_NNG_EWOULD_BLOCK) is weida_nng.EAGAIN
        assert _errors.class_of(lib.WEIDA_NNG_EINTERRUPTED) is weida_nng.EINTR

    def test_the_abi_s_own_codes_are_not_those_four(self):
        assert _errors.class_of(lib.WEIDA_NNG_ECLOSED) is weida_nng.Closed
        assert _errors.class_of(lib.WEIDA_NNG_EINVAL) is weida_nng.InvalidArgument
        assert _errors.class_of(lib.WEIDA_NNG_EPANIC) is weida_nng.Panic
        assert _errors.class_of(lib.WEIDA_NNG_EINTR) is weida_nng.EINTR

    def test_a_caller_s_own_wait_giving_up_is_a_timeout(self):
        # The ABI's `EAGAIN` is not the library's `ETIMEDOUT` (a bound the
        # library kept ran out) but means the same to the caller of a
        # blocking receive.
        assert _errors.class_of(lib.WEIDA_NNG_EAGAIN) is weida_nng.ETIMEDOUT

    def test_every_variant_of_the_library_has_its_own_class(self):
        classes = [_errors.class_of(code) for code in range(1, 24)]
        assert len(set(classes)) == 23
        assert weida_nng.NngError not in classes

    def test_a_code_this_package_does_not_know_is_the_base_and_says_so(self):
        failed = _errors.build(4242, "from a newer library")
        assert type(failed) is weida_nng.NngError
        assert failed.errno == "E4242"
        assert failed.cause == "from a newer library"

    def test_the_library_s_message_loses_its_condition_prefix_in_the_cause(self):
        failed = _errors.build(lib.WEIDA_NNG_ESTATE, "NNG_ESTATE: no request is outstanding", "NNG_ESTATE")
        assert isinstance(failed, weida_nng.ESTATE)
        assert failed.cause == "no request is outstanding"
        assert failed.condition == "NNG_ESTATE"

    def test_nothing_is_stripped_that_is_not_the_prefix(self):
        failed = _errors.build(lib.WEIDA_NNG_EINVALID_VALUE, "max_ttl is zero", "NNG_EINVAL")
        assert failed.cause == "max_ttl is zero"

    def test_a_receive_that_would_block_is_nngs_eagain(self):
        failed = _errors.would_block()
        assert isinstance(failed, weida_nng.EAGAIN)
        assert not isinstance(failed, weida_nng.ETIMEDOUT)


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_refused_transport_carries_the_reason_and_its_nng_name(self):
        out = ffi.new("weida_nng_endpoint **")
        rc = lib.weida_nng_endpoint_parse(b"ws://127.0.0.1:1", out)
        assert rc < 0
        with pytest.raises(weida_nng.NngError) as refused:
            _errors.check(rc)
        failed = refused.value
        assert failed.condition and failed.condition.startswith("NNG_E")
        assert not failed.cause.startswith(failed.condition)
        assert failed.cause

    def test_a_success_is_returned(self):
        assert _errors.check(0) == 0
        assert _errors.check(7) == 7

    def test_the_abi_codes_record_nothing_and_are_not_confused_with_an_earlier_failure(self):
        # An earlier failure of this thread leaves a record; the ABI's own
        # codes must not read it.
        out = ffi.new("weida_nng_endpoint **")
        lib.weida_nng_endpoint_parse(b"ws://127.0.0.1:1", out)
        failed = _errors.error(-lib.WEIDA_NNG_EAGAIN)
        assert isinstance(failed, weida_nng.ETIMEDOUT)
        assert "ws" not in failed.cause
        assert failed.condition is None
