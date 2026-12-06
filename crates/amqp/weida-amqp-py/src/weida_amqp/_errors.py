"""AMQP's error conditions and this client's own failures, as exception classes.

Two vocabularies in one family, both under `AmqpError`:

    Exception
     └── AmqpError                       `except AmqpError` catches all
          ├── HandshakeTimeout           one class per failure of this client
          ├── Configuration              (one per `weida_amqp::Error` variant)
          ├── ...
          ├── LinkStolen                 and one per error condition the
          ├── ResourceLimitExceeded      specification names (28)
          └── ...

and every instance carries `errno` (the class name), `cause` (why, the
library's own text), `condition` (the `amqp:...` symbol as it appeared on the
wire, or the step a handshake timed out in; `None` where there is none) and
`reason_code` (the SASL code of a refused authentication, else `None`).

The library reports a failure as a negative code (`WEIDA_AMQP_E*`) plus a
record on the calling thread. **A condition wins** where the record carries one
of the specification's 28: `Closed` (the peer closed the connection) and
`Local` (this client closed with a condition) are how a condition reaches a
caller, and reporting them as such would throw away the only part a program can
branch on. A symbol outside the table (a broker's own `com.example:...`) leaves
the class of the code, with the symbol in `condition` and `cause`. A caller who
wants the coarse distinction catches `AmqpError`.

Both tables are checked at import: a `WEIDA_AMQP_E*` constant of the header with
no class here fails the import, so a failure the library gains cannot arrive
quietly as the base class. `CONDITIONS` maps each condition class name to its
symbol, because a Python name cannot contain a colon and a broker's
documentation is written in symbols.
"""

from typing import Dict, Optional, Type

from weida_amqp._native import ffi, lib

AGAIN = -lib.WEIDA_AMQP_EAGAIN
INTERRUPTED = -lib.WEIDA_AMQP_EINTR

# The codes of the library's own failures are 1..17; the ABI's are 100..104.
_FIRST_ABI_CODE = lib.WEIDA_AMQP_EAGAIN


class AmqpError(Exception):
    """A failed call. `errno` is the class name, `cause` the library's text,
    `condition` the AMQP condition symbol (or handshake step) where there is
    one, and `reason_code` the SASL code of a refused authentication."""

    errno: str = "AmqpError"
    reason_code: Optional[int] = None
    condition: Optional[str] = None
    os_errno: Optional[int] = None

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls.errno = cls.__name__

    def __init__(self, cause: str = "") -> None:
        super().__init__(cause)
        self.cause = cause


# What this client did: one class per variant of the library's `Error`.


class Io(AmqpError):
    """The transport failed; `os_errno` is the OS error when there was one."""


class Runtime(AmqpError):
    """The reactor or the resolver failed."""


class Decode(AmqpError):
    """A peer's octets, or a payload, could not be decoded."""


class Encode(AmqpError):
    """A message or a value could not be encoded."""


class BadProtocolHeader(AmqpError):
    """The peer answered the protocol header with another one."""


class SecurityLayerRequired(AmqpError):
    """The peer requires a security layer this client did not offer."""


class VersionMismatch(AmqpError):
    """The peer speaks another protocol version."""


class Sasl(AmqpError):
    """The SASL exchange failed; `reason_code` is the SASL code."""


class NoSharedSaslMechanism(AmqpError):
    """The peer offers no SASL mechanism this client's options allow."""


class Tls(AmqpError):
    """The TLS handshake failed."""


class Closed(AmqpError):
    """The peer closed the connection (with a condition outside the
    specification's table, or with none)."""


class Local(AmqpError):
    """This client closed the connection with a condition outside the
    specification's table."""


class IdleTimeout(AmqpError):
    """The peer sent nothing within its idle timeout."""


class WriteTimeout(AmqpError):
    """The peer stopped reading and the connection failed."""


class HandshakeTimeout(AmqpError):
    """A step of the handshake ran out of time; `condition` names the step."""


class ConnectionGone(AmqpError):
    """The connection's driver ended, so nothing can be asked of it."""


class Configuration(AmqpError):
    """The library refuses a value where it is configured, naming it."""


# What the C ABI adds to the family the previous binding had: its own codes.


class Timeout(AmqpError):
    """A wait of the caller's own ran out (`WEIDA_AMQP_EAGAIN`): the `timeout`
    of a blocking receive. It leaves the connection alone."""


class Interrupted(AmqpError):
    """`WEIDA_AMQP_EINTR`: a signal reached the waiting thread."""


class InvalidArgument(AmqpError, ValueError):
    """`WEIDA_AMQP_EINVAL`: a value the ABI refuses before the library sees it."""


class HandleClosed(AmqpError):
    """`WEIDA_AMQP_ECLOSED`: the object was dropped, spent or consumed. Not
    `Closed`, which is the peer closing the connection."""


class Panic(AmqpError):
    """`WEIDA_AMQP_EPANIC`: the library caught a panic."""


# What the peer said: one class per condition of Part 2 sections 2.8.15 to
# 2.8.18 and Part 4 section 4.5.8. The connection, session and link prefixes
# are kept, because `amqp:connection:forced` and `amqp:link:detach-forced`
# are different conditions with the same English word in them.


class InternalError(AmqpError):
    """`amqp:internal-error`: the peer failed in a way no other condition names."""

    symbol = "amqp:internal-error"


class NotFound(AmqpError):
    """`amqp:not-found`: the addressed node does not exist."""

    symbol = "amqp:not-found"


class UnauthorizedAccess(AmqpError):
    """`amqp:unauthorized-access`: the client may not do what it asked."""

    symbol = "amqp:unauthorized-access"


class DecodeError(AmqpError):
    """`amqp:decode-error`: the peer could not decode what it was sent."""

    symbol = "amqp:decode-error"


class ResourceLimitExceeded(AmqpError):
    """`amqp:resource-limit-exceeded`: a peer's resource limit was exceeded."""

    symbol = "amqp:resource-limit-exceeded"


class NotAllowed(AmqpError):
    """`amqp:not-allowed`: the request is not allowed on this node."""

    symbol = "amqp:not-allowed"


class InvalidField(AmqpError):
    """`amqp:invalid-field`: a field of a performative holds an invalid value."""

    symbol = "amqp:invalid-field"


class NotImplemented(AmqpError):
    """`amqp:not-implemented`: the peer does not implement what was asked."""

    symbol = "amqp:not-implemented"


class ResourceLocked(AmqpError):
    """`amqp:resource-locked`: the resource is locked by another client."""

    symbol = "amqp:resource-locked"


class PreconditionFailed(AmqpError):
    """`amqp:precondition-failed`: a precondition of the request does not hold."""

    symbol = "amqp:precondition-failed"


class ResourceDeleted(AmqpError):
    """`amqp:resource-deleted`: the resource was deleted."""

    symbol = "amqp:resource-deleted"


class IllegalState(AmqpError):
    """`amqp:illegal-state`: the request is illegal in the peer's state."""

    symbol = "amqp:illegal-state"


class FrameSizeTooSmall(AmqpError):
    """`amqp:frame-size-too-small`: the negotiated frame size is too small for a frame."""

    symbol = "amqp:frame-size-too-small"


class ConnectionForced(AmqpError):
    """`amqp:connection:forced`: an operator closed the connection."""

    symbol = "amqp:connection:forced"


class ConnectionFramingError(AmqpError):
    """`amqp:connection:framing-error`: a frame could not be parsed."""

    symbol = "amqp:connection:framing-error"


class ConnectionRedirect(AmqpError):
    """`amqp:connection:redirect`: the container is elsewhere."""

    symbol = "amqp:connection:redirect"


class SessionWindowViolation(AmqpError):
    """`amqp:session:window-violation`: a transfer exceeded the session window."""

    symbol = "amqp:session:window-violation"


class SessionErrantLink(AmqpError):
    """`amqp:session:errant-link`: a link was attached to an unknown or ended session."""

    symbol = "amqp:session:errant-link"


class SessionHandleInUse(AmqpError):
    """`amqp:session:handle-in-use`: an attach used a handle that is already in use."""

    symbol = "amqp:session:handle-in-use"


class SessionUnattachedHandle(AmqpError):
    """`amqp:session:unattached-handle`: a frame named a handle with no attached link."""

    symbol = "amqp:session:unattached-handle"


class LinkDetachForced(AmqpError):
    """`amqp:link:detach-forced`: an operator detached the link."""

    symbol = "amqp:link:detach-forced"


class LinkTransferLimitExceeded(AmqpError):
    """`amqp:link:transfer-limit-exceeded`: the link's transfer limit was exceeded."""

    symbol = "amqp:link:transfer-limit-exceeded"


class LinkMessageSizeExceeded(AmqpError):
    """`amqp:link:message-size-exceeded`: a message exceeded the link's maximum message size."""

    symbol = "amqp:link:message-size-exceeded"


class LinkRedirect(AmqpError):
    """`amqp:link:redirect`: the link's node is elsewhere."""

    symbol = "amqp:link:redirect"


class LinkStolen(AmqpError):
    """`amqp:link:stolen`: another attach took the link's name."""

    symbol = "amqp:link:stolen"


class TransactionUnknownId(AmqpError):
    """`amqp:transaction:unknown-id`: the transaction id is not known."""

    symbol = "amqp:transaction:unknown-id"


class TransactionRollback(AmqpError):
    """`amqp:transaction:rollback`: the transaction was rolled back."""

    symbol = "amqp:transaction:rollback"


class TransactionTimeout(AmqpError):
    """`amqp:transaction:timeout`: the transaction timed out."""

    symbol = "amqp:transaction:timeout"


CONDITIONS: Dict[str, str] = {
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

_BY_SYMBOL: Dict[str, Type[AmqpError]] = {symbol: globals()[name] for name, symbol in CONDITIONS.items()}

# The variant each library code stands for.
_PLAIN: Dict[int, Type[AmqpError]] = {
    lib.WEIDA_AMQP_EIO: Io,
    lib.WEIDA_AMQP_ERUNTIME: Runtime,
    lib.WEIDA_AMQP_EDECODE: Decode,
    lib.WEIDA_AMQP_EENCODE: Encode,
    lib.WEIDA_AMQP_EBAD_PROTOCOL_HEADER: BadProtocolHeader,
    lib.WEIDA_AMQP_ESECURITY_LAYER_REQUIRED: SecurityLayerRequired,
    lib.WEIDA_AMQP_EVERSION_MISMATCH: VersionMismatch,
    lib.WEIDA_AMQP_ESASL: Sasl,
    lib.WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM: NoSharedSaslMechanism,
    lib.WEIDA_AMQP_ETLS: Tls,
    lib.WEIDA_AMQP_ECONNECTION_CLOSED: Closed,
    lib.WEIDA_AMQP_ELOCAL: Local,
    lib.WEIDA_AMQP_EIDLE_TIMEOUT: IdleTimeout,
    lib.WEIDA_AMQP_EWRITE_TIMEOUT: WriteTimeout,
    lib.WEIDA_AMQP_EHANDSHAKE_TIMEOUT: HandshakeTimeout,
    lib.WEIDA_AMQP_ECONNECTION_GONE: ConnectionGone,
    lib.WEIDA_AMQP_ECONFIGURATION: Configuration,
    # The ABI's own codes: `EAGAIN` is the caller's wait giving up.
    lib.WEIDA_AMQP_EAGAIN: Timeout,
    lib.WEIDA_AMQP_EINTR: Interrupted,
    lib.WEIDA_AMQP_EINVAL: InvalidArgument,
    lib.WEIDA_AMQP_ECLOSED: HandleClosed,
    lib.WEIDA_AMQP_EPANIC: Panic,
}

# The codes through which a peer's condition reaches a caller.
_CARRIES_CONDITION = (lib.WEIDA_AMQP_ECONNECTION_CLOSED, lib.WEIDA_AMQP_ELOCAL)


def _check_constants() -> None:
    """Every error constant of the header has a class."""
    for name in dir(lib):
        if name.startswith("WEIDA_AMQP_E") and not name.startswith("WEIDA_AMQP_EXPIRY_"):
            if getattr(lib, name) not in _PLAIN:
                raise ImportError(f"{name} = {getattr(lib, name)} has no exception class")


_check_constants()


def class_of(code: int, condition: Optional[str] = None) -> Type[AmqpError]:
    """The class for the positive library code `code` and the AMQP condition
    symbol it came with (`None` for none)."""
    if code in _CARRIES_CONDITION and condition is not None:
        known = _BY_SYMBOL.get(condition)
        if known is not None:
            return known
    return _PLAIN.get(code, AmqpError)


def _string(ptr) -> Optional[str]:
    if ptr == ffi.NULL:
        return None
    return ffi.string(ptr).decode("utf-8", "replace")


def build(
    code: int,
    reason: Optional[int],
    cause: str,
    condition: Optional[str] = None,
    os_code: int = 0,
) -> AmqpError:
    """The exception for a failure recorded as these values."""
    cls = class_of(code, condition)
    error = cls(cause)
    if cls is AmqpError:
        error.errno = f"E{code}"
    error.condition = condition
    if code == lib.WEIDA_AMQP_ESASL and reason is not None:
        error.reason_code = reason
    if cls is Io and os_code:
        error.os_errno = os_code
    return error


def error(rc: int) -> AmqpError:
    """The exception for the failure `rc` (negative) that the call just made
    on this thread recorded. The record is the thread's, so this is called
    right after the failing call and before another one."""
    code = -rc
    if code >= _FIRST_ABI_CODE:
        # The ABI's codes record nothing: reading the record would show an
        # earlier failure of this thread.
        return build(code, None, _string(lib.weida_amqp_strerror(rc)) or "")
    return build(
        code,
        lib.weida_amqp_last_error_reason(),
        _string(lib.weida_amqp_last_error_message()) or _string(lib.weida_amqp_strerror(rc)) or "",
        _string(lib.weida_amqp_last_error_condition()),
        lib.weida_amqp_last_error_os_code(),
    )


def check(rc: int) -> int:
    """Raises for a negative status, reading the record of the failing call
    on this thread right after it; returns a non-negative one."""
    if rc < 0:
        raise error(rc)
    return rc


def closed() -> HandleClosed:
    """The refusal of a call on an object that was dropped, raised without
    calling C (`_wait.Owner`)."""
    return HandleClosed("the object was dropped")
