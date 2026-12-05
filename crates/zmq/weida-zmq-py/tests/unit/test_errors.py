"""libzmq's errno vocabulary as exception classes: the family, the mapping
from what the library recorded, and the attributes every instance carries."""

import pickle

import pytest

import weida_zmq
from weida_zmq import _errors
from weida_zmq._native import ffi, lib

ERRNO = [
    "EAGAIN", "EFSM", "ETERM", "EHOSTUNREACH", "EMFILE", "EINVAL", "EPROTONOSUPPORT", "ENOCOMPATPROTO",
    "EACCES", "EADDRINUSE", "EADDRNOTAVAIL", "ENOTSOCK", "EINTR", "EMTHREAD", "EMSGSIZE", "ENOTSUP",
    "ETIMEDOUT", "ENOENT", "EIO",
]  # fmt: skip

# What the C ABI adds to the family the previous binding had: its own codes.
ABI = ["InvalidArgument", "Closed", "Panic", "Interrupted"]


def family():
    """Every class below `ZmqError`, transitively."""
    seen, todo = set(), [weida_zmq.ZmqError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_19_errnos_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(ERRNO) | set(ABI)
    assert len(ERRNO) == 19, "the 19 classes of the previous binding, under one base"
    assert set(weida_zmq._errors.NAMES) == set(ERRNO)


@pytest.mark.parametrize("name", ERRNO)
def test_every_errno_is_a_class_under_the_base_named_for_it(name):
    cls = getattr(weida_zmq, name)
    assert issubclass(cls, weida_zmq.ZmqError)
    assert cls.errno == name
    assert cls("why").errno == name
    assert name in weida_zmq.__all__


def test_an_instance_carries_errno_and_cause():
    raised = weida_zmq.EFSM("a REQ socket must receive")
    assert raised.errno == "EFSM"
    assert raised.cause == "a REQ socket must receive"
    assert str(raised) == "a REQ socket must receive"


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_zmq.EHOSTUNREACH("no route")))
    assert type(revived) is weida_zmq.EHOSTUNREACH
    assert revived.cause == "no route"


def test_the_classes_are_distinct_and_derive_from_exception():
    assert weida_zmq.EAGAIN is not weida_zmq.ETERM
    assert issubclass(weida_zmq.EAGAIN, weida_zmq.ZmqError)
    assert issubclass(weida_zmq.ZmqError, Exception)


def test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error():
    assert issubclass(weida_zmq.InvalidArgument, ValueError)
    assert issubclass(weida_zmq.InvalidArgument, weida_zmq.ZmqError)


class TestMapping:
    """The class of a failure is chosen by the library's code."""

    def test_the_library_s_names_that_the_abi_renamed_map_back(self):
        # `EINVAL` and `EINTR` are the library's; the ABI's own codes of the same
        # names are the caller's mistake and a signal.
        assert _errors.class_of(lib.WEIDA_ZMQ_EINVALID_VALUE) is weida_zmq.EINVAL
        assert _errors.class_of(lib.WEIDA_ZMQ_EINTERRUPTED) is weida_zmq.EINTR
        assert _errors.class_of(lib.WEIDA_ZMQ_EINVAL) is weida_zmq.InvalidArgument
        assert _errors.class_of(lib.WEIDA_ZMQ_EINTR) is weida_zmq.Interrupted

    def test_every_code_of_the_library_has_its_class(self):
        for name in dir(lib):
            if name.startswith("WEIDA_ZMQ_E") and not name.startswith("WEIDA_ZMQ_EVENT") and getattr(lib, name) < lib.WEIDA_ZMQ_EAGAIN:
                assert _errors.class_of(getattr(lib, name)) is not weida_zmq.ZmqError, name

    def test_a_caller_s_own_wait_giving_up_is_an_eagain_that_says_so(self):
        failed = _errors.error(-lib.WEIDA_ZMQ_EAGAIN)
        assert isinstance(failed, weida_zmq.EAGAIN)

    def test_a_code_this_package_does_not_know_is_the_base_and_says_so(self):
        failed = _errors.build(4242, "from a newer library")
        assert type(failed) is weida_zmq.ZmqError
        assert failed.errno == "E4242"
        assert failed.cause == "from a newer library"


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_malformed_endpoint_is_the_librarys_einval_with_its_words(self):
        out = ffi.new("weida_zmq_endpoint **")
        rc = lib.weida_zmq_endpoint_parse(b"tcp://", out)
        assert rc == -lib.WEIDA_ZMQ_EINVALID_VALUE
        with pytest.raises(weida_zmq.EINVAL) as refused:
            _errors.check(rc)
        assert refused.value.cause

    def test_an_unsupported_transport_is_named(self):
        out = ffi.new("weida_zmq_endpoint **")
        with pytest.raises(weida_zmq.EPROTONOSUPPORT):
            _errors.check(lib.weida_zmq_endpoint_parse(b"udp://127.0.0.1:5555", out))

    def test_a_success_is_returned(self):
        assert _errors.check(0) == 0

    def test_the_library_s_eagain_is_told_from_the_callers_own(self):
        """`ZMQ_RCVTIMEO` running out is an answer; `timeout=` running out is
        the caller giving up, and only that one may be waited on again."""
        context = weida_zmq.sync.Context()
        options = weida_zmq.SocketOptions()
        options.set("ZMQ_RCVTIMEO", 0.0)
        sink = weida_zmq.sync.PullSocket(context, options)
        with pytest.raises(weida_zmq.EAGAIN) as library_says:
            sink.recv()
        assert not library_says.value.expired
        plain = weida_zmq.sync.PullSocket(context)
        with pytest.raises(weida_zmq.EAGAIN) as caller_says:
            plain.recv(timeout=0.0)
        assert caller_says.value.expired
