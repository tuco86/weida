"""The option table, and setting an option by libzmq's own name.

`weida_zmq.OPTIONS` is all 98 rows of `weida-zmq`'s table as Python objects,
and `weida_zmq.option("ZMQ_SNDHWM")` looks one up. A caller porting a
`zmq_setsockopt` call asks the module and gets an answer, honoured under this
name or refused for one of five reasons, instead of reading a release note:
**honoured or refused, never silently ignored**.

Refused means refused where it is set: `SocketOptions.set("ZMQ_TOS", 1)`
raises `EINVAL` at that line, with the table's reason in the message.

Every duration in this module is a number of **seconds**, and `None` is
libzmq's sentinel (its `-1` for "wait forever", its `0` for "no limit", "no
backoff", "the OS default"), which row of the table it is named in each row's
binding. libzmq spells those as milliseconds in an `int` with three different
meanings for two magic numbers; a port from `pyzmq` divides by a thousand
once, at the call it is porting.
"""

from typing import Dict, List, Optional, Tuple

from weida_zmq._convert import binary, byte_args, c_string, seconds, text
from weida_zmq._errors import EINVAL, ZmqError, check
from weida_zmq._identity import CurveKey, RoutingId
from weida_zmq._native import ffi, lib

_REASONS = {
    lib.WEIDA_ZMQ_REFUSAL_NO_TRANSPORT: "no transport",
    lib.WEIDA_ZMQ_REFUSAL_DRAFT_ONLY: "draft only",
    lib.WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD: "deprecated in favour of ZAP",
    lib.WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD: "replaced by a weida-runtime construct",
    lib.WEIDA_ZMQ_REFUSAL_ABSENT: "absent",
}


class ZmqOption:
    """One row of libzmq's option table, and what this library does with it."""

    __slots__ = ("name", "scope", "honoured", "binding", "reason", "refusal")

    def __init__(self, index: int) -> None:
        name = text(lib.weida_zmq_option_name, index)
        assert name is not None
        #: libzmq's own name, `ZMQ_SNDHWM` and the like.
        self.name: str = name
        #: `"socket"` for `zmq_setsockopt`, `"context"` for `zmq_ctx_set`.
        self.scope: str = "context" if lib.weida_zmq_option_scope(index) == lib.WEIDA_ZMQ_SCOPE_CONTEXT else "socket"
        #: Whether this library implements the option.
        self.honoured: bool = bool(lib.weida_zmq_option_honoured(index))
        #: What it is bound to here, for an honoured option.
        self.binding: Optional[str] = None
        #: Which of the five reasons a refusal is, as a short tag:
        #: `"no transport"`, `"draft only"`, `"deprecated in favour of ZAP"`,
        #: `"replaced by a weida-runtime construct"` or `"absent"`.
        self.reason: Optional[str] = None
        #: The whole refusal in words, which is what the exception carries.
        self.refusal: Optional[str] = None
        if self.honoured:
            self.binding = text(lib.weida_zmq_option_binding, index)
        else:
            self.reason = _REASONS[lib.weida_zmq_option_refusal_kind(index)]
            self.refusal = text(lib.weida_zmq_option_refusal, index)

    def __repr__(self) -> str:
        if self.honoured:
            return f"<weida_zmq.ZmqOption {self.name} honoured: {self.binding}>"
        return f"<weida_zmq.ZmqOption {self.name} refused: {self.refusal}>"


#: Every row of the table, in the library's own order.
OPTIONS: Tuple[ZmqOption, ...] = tuple(ZmqOption(index) for index in range(lib.weida_zmq_option_count()))
_BY_NAME: Dict[str, ZmqOption] = {row.name: row for row in OPTIONS}


def option(name: str) -> Optional[ZmqOption]:
    """One row by libzmq's name, or `None` for a name the table does not
    have, which includes the read-only options, since those are not settable
    in libzmq either."""
    return _BY_NAME.get(name)


def _verdict(name: str, wanted: str) -> ZmqOption:
    """The row for `name`, refusing a name that is refused, absent, or in the
    other scope."""
    row = _BY_NAME.get(name)
    if row is None:
        raise EINVAL(
            f"{name} is not an option this library records; weida_zmq.OPTIONS is the whole table, "
            "and libzmq's read-only options are not in it because they are not set"
        )
    if not row.honoured:
        # The library's own answer, which names the option and the reason.
        check(lib.weida_zmq_socket_options_set(SocketOptions()._ptr, c_string("name", name), 1))
        raise EINVAL(row.refusal or name)  # a refused row never succeeds; this is for the type checker
    # `ZMQ_LINGER` is the one honoured row whose scope in libzmq is the
    # socket and whose home here is the context: the close budget spans a
    # context's shutdown, which is what it bounds.
    scope = "context" if row.name == "ZMQ_LINGER" else row.scope
    if scope != wanted:
        if scope == "context":
            raise EINVAL(
                f"{name} is a context option here; set it on ContextOptions and pass that to Context(options=...)"
            )
        raise EINVAL(f"{name} is a socket option; set it on SocketOptions and pass that to the socket's constructor")
    return row


def _count(name: str, value) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise EINVAL(f"{name} takes a non-negative whole number")
    return value


def _flag(name: str, value) -> int:
    if not isinstance(value, bool):
        raise EINVAL(f"{name} takes True or False")
    return int(value)


def _switch(name: str, value) -> int:
    """libzmq's three-valued switch, `ZMQ_TCP_KEEPALIVE`'s: `None` or `-1`
    leaves the setting to the operating system, `0` or `False` is off, `1` or
    `True` is on."""
    if value is None:
        return -1
    if isinstance(value, int) and value in (-1, 0, 1):
        return int(value)
    raise EINVAL(f"{name} takes None or -1, False or 0, True or 1")


def _duration(name: str, value, none: int) -> int:
    """Seconds as the table's milliseconds, `None` as the row's sentinel."""
    if value is None:
        return none
    try:
        return round(seconds(name, value) * 1000)
    except (TypeError, ZmqError):
        raise EINVAL(f"{name} takes a finite, non-negative number of seconds, or None") from None


def _whole_seconds(name: str, value) -> int:
    """`ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`: whole seconds, `None` for -1."""
    if value is None:
        return -1
    try:
        checked = seconds(name, value)
    except (TypeError, ZmqError):
        raise EINVAL(f"{name} takes whole seconds, or None") from None
    if checked != int(checked):
        raise EINVAL(f"{name} takes whole seconds, not {value}")
    return int(checked)


def _octets(name: str, value) -> bytes:
    """Octets, from `bytes`, from a `bytearray`, from the identity type the
    option's own row is about (`CurveKey` for the CURVE options,
    `RoutingId` for `ZMQ_ROUTING_ID`), or from a `str`: a 40-character Z85
    key is the form a configuration file holds, and `str` is how Python holds
    it."""
    if isinstance(value, CurveKey):
        return value.bytes
    if isinstance(value, RoutingId):
        return value.bytes
    if isinstance(value, str):
        return value.encode()
    try:
        return binary(name, value)
    except TypeError:
        raise EINVAL(f"{name} takes bytes") from None


def _text(name: str, value) -> bytes:
    if not isinstance(value, str):
        raise EINVAL(f"{name} takes a str")
    return value.encode()


# Each honoured socket row: how its value is converted, and whether the C
# setter takes a number (`set`) or bytes (`set_bytes`). `test_options.py`
# walks every row, so a row added to the library that is missing here fails
# there rather than in a user's port of a C program.
_MS_NEG = lambda name, value: _duration(name, value, -1)  # noqa: E731 - a sentinel of -1
_MS_ZERO = lambda name, value: _duration(name, value, 0)  # noqa: E731 - a sentinel of 0

_NUMBERS = {
    "ZMQ_SNDHWM": _count,
    "ZMQ_RCVHWM": _count,
    "ZMQ_MAXMSGSIZE": _count,
    "ZMQ_BACKLOG": _count,
    "ZMQ_SNDTIMEO": _MS_NEG,
    "ZMQ_RCVTIMEO": _MS_NEG,
    "ZMQ_RECONNECT_IVL": _MS_NEG,
    "ZMQ_RECONNECT_IVL_MAX": _MS_ZERO,
    "ZMQ_HANDSHAKE_IVL": _MS_ZERO,
    "ZMQ_CONNECT_TIMEOUT": _MS_ZERO,
    "ZMQ_HEARTBEAT_IVL": _MS_ZERO,
    "ZMQ_HEARTBEAT_TIMEOUT": _MS_ZERO,
    "ZMQ_HEARTBEAT_TTL": _MS_ZERO,
    "ZMQ_TCP_KEEPALIVE": _switch,
    "ZMQ_TCP_KEEPALIVE_IDLE": _whole_seconds,
    "ZMQ_TCP_KEEPALIVE_INTVL": _whole_seconds,
    "ZMQ_TCP_KEEPALIVE_CNT": lambda name, value: -1 if value is None else _count(name, value),
}
for _name in (
    "ZMQ_IMMEDIATE ZMQ_ROUTER_MANDATORY ZMQ_ROUTER_HANDOVER ZMQ_PROBE_ROUTER ZMQ_REQ_CORRELATE "
    "ZMQ_REQ_RELAXED ZMQ_XPUB_VERBOSE ZMQ_XPUB_VERBOSER ZMQ_XPUB_MANUAL ZMQ_PLAIN_SERVER "
    "ZMQ_CURVE_SERVER ZMQ_ZAP_ENFORCE_DOMAIN"
).split():
    _NUMBERS[_name] = _flag

_BYTES = {
    "ZMQ_ROUTING_ID": _octets,
    "ZMQ_IDENTITY": _octets,
    "ZMQ_XPUB_WELCOME_MSG": _octets,
    "ZMQ_CURVE_PUBLICKEY": _octets,
    "ZMQ_CURVE_SECRETKEY": _octets,
    "ZMQ_CURVE_SERVERKEY": _octets,
    "ZMQ_PLAIN_USERNAME": _text,
    "ZMQ_PLAIN_PASSWORD": _text,
    "ZMQ_ZAP_DOMAIN": _text,
}

# Held by the options and applied to the socket once it exists: libzmq's two
# subscription options are honoured by a method here rather than by a field.
_SUBSCRIPTIONS = ("ZMQ_SUBSCRIBE", "ZMQ_UNSUBSCRIBE")


class SocketOptions:
    """What a socket is configured with, by libzmq's option names.

    ```python
    options = weida_zmq.SocketOptions()
    options.set("ZMQ_RCVTIMEO", 0.25)
    options.set("ZMQ_ROUTING_ID", b"worker-3")
    worker = weida_zmq.DealerSocket(context, options)
    ```

    The object may be changed after a socket was made from it and used for
    another one: a socket takes a copy.
    """

    def __init__(self) -> None:
        out = ffi.new("weida_zmq_socket_options **")
        check(lib.weida_zmq_socket_options_new(out))
        self._ptr = ffi.gc(out[0], lib.weida_zmq_socket_options_drop)
        #: `ZMQ_SUBSCRIBE`/`ZMQ_UNSUBSCRIBE`, `(prefix, True)` or `(prefix,
        #: False)`: applied when the socket is built, and refused there for a
        #: socket type that has no subscriptions, as libzmq refuses them.
        self.subscriptions: List[Tuple[bytes, bool]] = []
        self._shown: Dict[str, object] = {}

    def set(self, name: str, value) -> None:
        """Sets one option by libzmq's name.

        Raises `EINVAL` **here**, not later, for an option this library
        refuses (with the table's reason), for a context option, for a name
        libzmq does not have, and for a value the option cannot take."""
        _verdict(name, "socket")
        if name in _SUBSCRIPTIONS:
            self.subscriptions.append((_octets(name, value), name == "ZMQ_SUBSCRIBE"))
            return
        if name in _NUMBERS:
            number = _NUMBERS[name](name, value)
            check(lib.weida_zmq_socket_options_set(self._ptr, c_string("name", name), number))
        elif name in _BYTES:
            data, length = byte_args(_BYTES[name](name, value))
            check(lib.weida_zmq_socket_options_set_bytes(self._ptr, c_string("name", name), data, length))
        else:
            raise EINVAL(
                f"{name} is honoured by this library but not through SocketOptions.set; "
                f"weida_zmq.option({name!r}).binding names where it lives"
            )
        self._shown[name] = value

    def __repr__(self) -> str:
        shown = {
            "sndhwm": self._shown.get("ZMQ_SNDHWM", lib.WEIDA_ZMQ_DEFAULT_SNDHWM),
            "rcvhwm": self._shown.get("ZMQ_RCVHWM", lib.WEIDA_ZMQ_DEFAULT_RCVHWM),
            "maxmsgsize": self._shown.get("ZMQ_MAXMSGSIZE", lib.WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE),
        }
        return "<weida_zmq.SocketOptions " + " ".join(f"{key}={value}" for key, value in shown.items()) + ">"


class ContextOptions:
    """What a context is configured with, by libzmq's option names.

    Two rows live here: `ZMQ_MAX_SOCKETS`, which is a context option in
    libzmq too, and `ZMQ_LINGER`, which libzmq puts on the socket and this
    library implements as the context's **finite** close budget.
    """

    def __init__(self) -> None:
        self.max_sockets: Optional[int] = None
        self.close_budget: Optional[float] = None

    def set(self, name: str, value) -> None:
        """Sets one option by libzmq's name, refusing here rather than later."""
        _verdict(name, "context")
        if name == "ZMQ_MAX_SOCKETS":
            self.max_sockets = _count(name, value)
        elif name == "ZMQ_LINGER":
            # libzmq's -1 is "wait forever"; this library has no such value,
            # which is the whole point of the deviation.
            if value is None:
                raise EINVAL(
                    "ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this library "
                    "deliberately changed, so None is not a value it takes"
                )
            try:
                self.close_budget = seconds(name, value)
            except (TypeError, ZmqError):
                raise EINVAL(f"{name} takes a finite, non-negative number of seconds") from None
        else:
            raise EINVAL(
                f"{name} is honoured by this library but not through ContextOptions.set; "
                f"weida_zmq.option({name!r}).binding names where it lives"
            )

    def __repr__(self) -> str:
        sockets = self.max_sockets if self.max_sockets is not None else lib.WEIDA_ZMQ_DEFAULT_MAX_SOCKETS
        budget = self.close_budget if self.close_budget is not None else lib.WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS / 1000
        return f"<weida_zmq.ContextOptions max_sockets={sockets} close_budget={budget}>"
