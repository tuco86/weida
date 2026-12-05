"""AMQP's error conditions and this client's failures as exception classes:
the family, the mapping from what the library recorded, and the attributes
every instance carries."""

import pickle

import pytest

import weida_amqp
from weida_amqp import _errors
from weida_amqp._native import lib

# One class per variant of the library's `Error`, in declaration order.
CLIENT = [
    "Io", "Runtime", "Decode", "Encode", "BadProtocolHeader", "SecurityLayerRequired", "VersionMismatch",
    "Sasl", "NoSharedSaslMechanism", "Tls", "Closed", "Local", "IdleTimeout", "WriteTimeout",
    "HandshakeTimeout", "ConnectionGone", "Configuration",
]  # fmt: skip

# What the C ABI adds to the family the previous binding had: its own codes.
ABI = ["Timeout", "Interrupted", "InvalidArgument", "HandleClosed", "Panic"]

CONDITIONS = {
    "InternalError": "amqp:internal-error",
    "NotFound": "amqp:not-found",
    "UnauthorizedAccess": "amqp:unauthorized-access",
    "DecodeError": "amqp:decode-error",
    "ResourceLimitExceeded": "amqp:resource-limit-exceeded",
    "NotAllowed": "amqp:not-allowed",
    "InvalidField": "amqp:invalid-field",
    "NotImplemented": "amqp:not-implemented",
    "ResourceLocked": "amqp:resource-locked",
    "PreconditionFailed": "amqp:precondition-failed",
    "ResourceDeleted": "amqp:resource-deleted",
    "IllegalState": "amqp:illegal-state",
    "FrameSizeTooSmall": "amqp:frame-size-too-small",
    "ConnectionForced": "amqp:connection:forced",
    "ConnectionFramingError": "amqp:connection:framing-error",
    "ConnectionRedirect": "amqp:connection:redirect",
    "SessionWindowViolation": "amqp:session:window-violation",
    "SessionErrantLink": "amqp:session:errant-link",
    "SessionHandleInUse": "amqp:session:handle-in-use",
    "SessionUnattachedHandle": "amqp:session:unattached-handle",
    "LinkDetachForced": "amqp:link:detach-forced",
    "LinkTransferLimitExceeded": "amqp:link:transfer-limit-exceeded",
    "LinkMessageSizeExceeded": "amqp:link:message-size-exceeded",
    "LinkRedirect": "amqp:link:redirect",
    "LinkStolen": "amqp:link:stolen",
    "TransactionUnknownId": "amqp:transaction:unknown-id",
    "TransactionRollback": "amqp:transaction:rollback",
    "TransactionTimeout": "amqp:transaction:timeout",
}


def family():
    """Every class below `AmqpError`, transitively."""
    seen, todo = set(), [weida_amqp.AmqpError]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls not in seen:
                seen.add(cls)
                todo.append(cls)
    return seen


def test_the_family_is_the_17_variants_the_28_conditions_and_the_abi_codes():
    assert {cls.__name__ for cls in family()} == set(CLIENT) | set(CONDITIONS) | set(ABI)
    assert len(CLIENT) + len(CONDITIONS) + 1 == 46, "the 45 subclasses and the base of the previous binding"


def test_the_condition_table_is_the_specifications():
    assert weida_amqp.CONDITIONS == CONDITIONS
    assert len(set(CONDITIONS.values())) == 28
    assert not set(CONDITIONS) & set(CLIENT), "one class would shadow the other"


@pytest.mark.parametrize("name, symbol", sorted(CONDITIONS.items()))
def test_a_condition_is_its_own_class(name, symbol):
    cls = getattr(weida_amqp, name)
    assert issubclass(cls, weida_amqp.AmqpError)
    assert cls.symbol == symbol
    assert cls.errno == name
    assert cls("why").cause == "why"


@pytest.mark.parametrize("name", CLIENT + ABI)
def test_a_failure_of_the_client_has_no_symbol(name):
    cls = getattr(weida_amqp, name)
    assert issubclass(cls, weida_amqp.AmqpError)
    assert not hasattr(cls, "symbol")
    assert cls("why").condition is None
    assert cls("why").reason_code is None


def test_an_instance_carries_errno_cause_and_a_message():
    raised = weida_amqp.NotFound("no such queue")
    assert raised.errno == "NotFound"
    assert raised.cause == "no such queue"
    assert str(raised) == "no such queue"


def test_an_exception_survives_pickling():
    # A failure crosses a process boundary when a pool worker raises it.
    revived = pickle.loads(pickle.dumps(weida_amqp.LinkStolen("attached again")))
    assert type(revived) is weida_amqp.LinkStolen
    assert revived.cause == "attached again"


def test_the_abi_codes_that_are_a_caller_s_mistake_are_a_value_error():
    assert issubclass(weida_amqp.InvalidArgument, ValueError)
    assert issubclass(weida_amqp.InvalidArgument, weida_amqp.AmqpError)


class TestMapping:
    """The class of a failure is chosen by the library's code and, where the
    code carries one, the condition the peer or this client closed with."""

    def test_a_condition_beats_the_variant_that_carried_it(self):
        for code in (lib.WEIDA_AMQP_ECONNECTION_CLOSED, lib.WEIDA_AMQP_ELOCAL):
            assert _errors.class_of(code, "amqp:link:stolen") is weida_amqp.LinkStolen
            assert _errors.class_of(code, "amqp:resource-limit-exceeded") is weida_amqp.ResourceLimitExceeded

    def test_a_vendor_condition_falls_back_to_the_variant(self):
        # A symbol outside the specification's table has no class of its own.
        assert _errors.class_of(lib.WEIDA_AMQP_ECONNECTION_CLOSED, "com.microsoft:timeout") is weida_amqp.Closed
        assert _errors.class_of(lib.WEIDA_AMQP_ELOCAL, "com.microsoft:timeout") is weida_amqp.Local
        failed = _errors.build(lib.WEIDA_AMQP_ECONNECTION_CLOSED, None, "closed: com.microsoft:timeout", "com.microsoft:timeout")
        assert failed.condition == "com.microsoft:timeout"

    def test_a_condition_means_nothing_to_a_failure_that_is_not_a_close(self):
        assert _errors.class_of(lib.WEIDA_AMQP_EIO, "amqp:link:stolen") is weida_amqp.Io

    def test_a_client_side_failure_keeps_its_variant_name(self):
        assert _errors.class_of(lib.WEIDA_AMQP_EHANDSHAKE_TIMEOUT, "open") is weida_amqp.HandshakeTimeout
        assert _errors.class_of(lib.WEIDA_AMQP_ECONNECTION_GONE, None) is weida_amqp.ConnectionGone
        failed = _errors.build(lib.WEIDA_AMQP_EHANDSHAKE_TIMEOUT, None, "timed out", "open")
        assert failed.condition == "open", "the step"

    def test_the_names_that_read_alike_stay_apart(self):
        # The peer closing the connection is not a handle that was dropped,
        # and a deadline of the library is not the caller's own wait giving up.
        assert _errors.class_of(lib.WEIDA_AMQP_ECONNECTION_CLOSED, None) is weida_amqp.Closed
        assert _errors.class_of(lib.WEIDA_AMQP_ECLOSED, None) is weida_amqp.HandleClosed
        assert _errors.class_of(lib.WEIDA_AMQP_EAGAIN, None) is weida_amqp.Timeout
        assert _errors.class_of(lib.WEIDA_AMQP_EHANDSHAKE_TIMEOUT, None) is weida_amqp.HandshakeTimeout
        assert _errors.class_of(lib.WEIDA_AMQP_ECONFIGURATION, None) is weida_amqp.Configuration
        assert _errors.class_of(lib.WEIDA_AMQP_EINVAL, None) is weida_amqp.InvalidArgument

    def test_a_refused_sasl_carries_its_code(self):
        failed = _errors.build(lib.WEIDA_AMQP_ESASL, lib.WEIDA_AMQP_SASL_CODE_AUTH, "refused")
        assert isinstance(failed, weida_amqp.Sasl)
        assert failed.reason_code == lib.WEIDA_AMQP_SASL_CODE_AUTH

    def test_a_code_this_package_does_not_know_is_the_base_and_says_so(self):
        failed = _errors.build(4242, None, "from a newer library")
        assert type(failed) is weida_amqp.AmqpError
        assert failed.errno == "E4242"
        assert failed.cause == "from a newer library"

    def test_an_io_failure_carries_the_os_error(self):
        failed = _errors.build(lib.WEIDA_AMQP_EIO, None, "refused", None, 111)
        assert isinstance(failed, weida_amqp.Io)
        assert failed.os_errno == 111

    def test_every_constant_of_the_header_has_a_class(self):
        # The import checks it; this says what the check is.
        codes = {
            getattr(lib, name)
            for name in dir(lib)
            if name.startswith("WEIDA_AMQP_E") and not name.startswith("WEIDA_AMQP_EXPIRY_")
        }
        assert codes == set(_errors._PLAIN)
        assert len(codes) == 17 + 5


class TestFromTheLibrary:
    """The record a failing call leaves on the calling thread, read right
    after it."""

    def test_a_refused_option_names_the_value(self):
        with pytest.raises(weida_amqp.Configuration) as refused:
            weida_amqp.sync.connect("127.0.0.1", 1, max_frame_size=511)
        assert "MIN-MAX-FRAME-SIZE" in refused.value.cause

    def test_a_success_is_returned(self):
        assert _errors.check(0) == 0
        assert _errors.check(1) == 1

    def test_the_abi_codes_record_nothing_and_are_not_confused_with_an_earlier_failure(self):
        # An earlier failure of this thread leaves a record; the ABI's own
        # codes must not read it.
        with pytest.raises(weida_amqp.Configuration):
            weida_amqp.sync.connect("127.0.0.1", 1, max_frame_size=511)
        failed = _errors.error(-lib.WEIDA_AMQP_EAGAIN)
        assert isinstance(failed, weida_amqp.Timeout)
        assert "MIN-MAX-FRAME-SIZE" not in failed.cause
