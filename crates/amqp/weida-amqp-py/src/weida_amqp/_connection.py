"""The connection, the session and the link, for both surfaces.

# Three objects, and one place for what they do

Everything that starts an operation, decodes its result or reads a getter is
here, once; `sync` and `asyncio` add the methods that wait (`op.result()`
against `await op.result_async()`), so the surfaces cannot disagree about what
an operation does or means.

# The reactor is the connection's

`connect` makes a context (the library's reactor) with `worker_threads`
threads and connects on it. The caller never sees it: no asyncio loop drives
it and none is needed. The connection keeps it alive, and the reactor shuts
down in the background once the connection and everything made from it
(sessions, links, ops) are gone.

# Reading while an operation runs

A link and a session take their events through one exclusive lease, so the
library's accessors (`credit`, `negotiated`, `state`, `windows`, ...) answer
`EAGAIN` while an operation of the same object runs, instead of waiting behind
it. `Read` tries again until the operation is over, a millisecond apart.
"""

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from weida_amqp._convert import c_string, integer, millis, optional_c_string, text
from weida_amqp._errors import AGAIN, Configuration, check
from weida_amqp._events import DeliveryStream
from weida_amqp._handle import Handle
from weida_amqp._native import ffi, lib
from weida_amqp._ops import (
    ACCEPT,
    ATTACH,
    BEGIN,
    CLOSE,
    CLOSED,
    CONNECT,
    DETACH,
    DRAIN,
    END,
    FLOW,
    GRANT_CREDIT,
    MODIFY,
    REJECT,
    RELEASE,
    REPLENISH,
    SEND,
    SETTLE,
    SETTLED,
    STOP,
    Op,
)
from weida_amqp._values import (
    TLS_MODES,
    Credit,
    Message,
    Negotiated,
    Outcome,
    Source,
    Target,
    TlsClient,
    Windows,
    _choice,
    _made,
    _name_of,
    _strings,
    _configured,
    build_outcome,
    receiver_settle_mode,
    sender_settle_mode,
)
from weida_amqp._wait import held

_U16 = 0xFFFF
_U32 = 0xFFFFFFFF
_U64 = 0xFFFFFFFFFFFFFFFF
_I64_MAX = 2**63 - 1

# How long a read that answered `EAGAIN` waits before it asks again.
_RETRY = 0.001

CONNECTION_STATES: Dict[str, int] = {
    "open": lib.WEIDA_AMQP_CONNECTION_STATE_OPEN,
    "closing": lib.WEIDA_AMQP_CONNECTION_STATE_CLOSING,
    "closed": lib.WEIDA_AMQP_CONNECTION_STATE_CLOSED,
    "failed": lib.WEIDA_AMQP_CONNECTION_STATE_FAILED,
}
SESSION_STATES: Dict[str, int] = {
    "beginning": lib.WEIDA_AMQP_SESSION_STATE_BEGINNING,
    "begun": lib.WEIDA_AMQP_SESSION_STATE_BEGUN,
    "ending": lib.WEIDA_AMQP_SESSION_STATE_ENDING,
    "discarding": lib.WEIDA_AMQP_SESSION_STATE_DISCARDING,
    "ended": lib.WEIDA_AMQP_SESSION_STATE_ENDED,
}
LINK_STATES: Dict[str, int] = {
    "attaching": lib.WEIDA_AMQP_LINK_STATE_ATTACHING,
    "attached": lib.WEIDA_AMQP_LINK_STATE_ATTACHED,
    "detaching": lib.WEIDA_AMQP_LINK_STATE_DETACHING,
    "detached": lib.WEIDA_AMQP_LINK_STATE_DETACHED,
}
ROLES: Dict[str, int] = {
    "sender": lib.WEIDA_AMQP_ROLE_SENDER,
    "receiver": lib.WEIDA_AMQP_ROLE_RECEIVER,
}


class Read:
    """A read of the library that answers `EAGAIN` while an operation of the
    same object runs: `sync()` and `await wait()` ask again until it answers.
    `call` returns the status and writes what it reads, `finish` turns the
    status into the value."""

    __slots__ = ("_call", "_finish")

    def __init__(self, call: Callable[[], int], finish: Callable[[int], Any]) -> None:
        self._call = call
        self._finish = finish

    def sync(self) -> Any:
        while True:
            rc = self._call()
            if rc != AGAIN:
                break
            time.sleep(_RETRY)
        return self._finish(check(rc))

    async def wait(self) -> Any:
        while True:
            rc = self._call()
            if rc != AGAIN:
                break
            await asyncio.sleep(_RETRY)
        return self._finish(check(rc))


def _read_out(getter, handle: Handle, ctype: str, finish: Callable[[Any, int], Any]) -> Read:
    """A `Read` of `getter(handle, out)` for an out-parameter of `ctype`."""
    out = ffi.new(ctype + " *")
    return Read(lambda: held(getter, handle, out), lambda rc: finish(out[0], rc))


def _condition_text(ptr) -> str:
    """A condition handle as the text its `Display` has: `name` or
    `name: description`. Released."""
    try:
        name = text(lib.weida_amqp_condition_name, ptr) or ""
        if lib.weida_amqp_condition_has_description(ptr):
            return f"{name}: {text(lib.weida_amqp_condition_description, ptr)}"
        return name
    finally:
        lib.weida_amqp_condition_drop(ptr)


def _take_condition(getter, ptr) -> Optional[str]:
    out = ffi.new("weida_amqp_condition **")
    if check(getter(ptr, out)) != 1:
        return None
    return _condition_text(out[0])


def _opt_ms(name: str, value: Optional[float]) -> Optional[int]:
    return None if value is None else millis(name, value)


def start_connect(
    host: str,
    port: int,
    *,
    container_id: str,
    hostname: Optional[str],
    max_frame_size: Optional[int],
    channel_max: Optional[int],
    idle_time_out: Optional[float],
    sasl_user: Optional[str],
    sasl_password: Optional[str],
    sasl_anonymous: bool,
    sasl_external: Any,
    handshake_timeout: Optional[float],
    worker_threads: int,
    tls: Optional[TlsClient],
    tls_mode: Optional[str],
    tls_server_name: Optional[str],
    offered_capabilities,
    desired_capabilities,
    close_budget: Optional[float],
    write_timeout: Optional[float],
    max_resolved_addresses: Optional[int],
) -> Tuple[Op, Handle]:
    """Checks the arguments, makes the context and starts the connect. The
    op and the context handle are the caller's."""
    c_string("host", host)
    integer("port", port, _U16)
    c_string("container_id", container_id)
    if hostname is not None:
        c_string("hostname", hostname)
    threads = integer("worker_threads", worker_threads, _U64, 1)
    if tls is not None and not isinstance(tls, TlsClient):
        raise TypeError("tls is a weida_amqp.TlsClient")
    if tls_mode is not None:
        _choice("a TLS mode", TLS_MODES, tls_mode)
    if tls_server_name is not None:
        c_string("tls_server_name", tls_server_name)
    mechanisms = [
        name
        for name, chosen in (
            ("ANONYMOUS", bool(sasl_anonymous)),
            ("PLAIN", sasl_user is not None or sasl_password is not None),
            ("EXTERNAL", sasl_external is not None and sasl_external is not False),
        )
        if chosen
    ]
    if len(mechanisms) > 1:
        raise Configuration(
            f"{' and '.join(mechanisms)} are different SASL mechanisms; "
            "AMQP chooses one and does not negotiate: sasl_anonymous, a username with a password, "
            "or sasl_external are two different mechanisms"
        )
    if mechanisms == ["PLAIN"] and (sasl_user is None or sasl_password is None):
        raise Configuration(
            "PLAIN needs both a username and a password; "
            f"got user={sasl_user is not None} password={sasl_password is not None}"
        )
    if mechanisms == ["PLAIN"]:
        c_string("sasl_user", sasl_user)
        c_string("sasl_password", sasl_password)
    authzid = None
    if mechanisms == ["EXTERNAL"] and sasl_external is not True:
        authzid = c_string("sasl_external", sasl_external)
    idle = None
    if idle_time_out is not None:
        # Zero means unset on the wire, so it means unset here: a caller
        # writing 0 is asking for no idle timeout, not for one of zero
        # milliseconds.
        idle = millis("idle_time_out", idle_time_out) or -1
    handshake = _opt_ms("handshake_timeout", handshake_timeout)
    budget = _opt_ms("close_budget", close_budget)
    write = _opt_ms("write_timeout", write_timeout)
    offered = _strings("offered_capabilities", offered_capabilities)
    desired = _strings("desired_capabilities", desired_capabilities)
    resolved = None if max_resolved_addresses is None else integer("max_resolved_addresses", max_resolved_addresses, _U64)
    frame = None if max_frame_size is None else integer("max_frame_size", max_frame_size, _U32)
    channels = None if channel_max is None else integer("channel_max", channel_max, _U16)

    options = _made(lib.weida_amqp_connection_options_new, "weida_amqp_connection_options *", c_string("container_id", container_id))

    def settings(options) -> None:
        check(lib.weida_amqp_connection_options_set_hostname(options, optional_c_string("hostname", hostname)))
        if frame is not None:
            check(lib.weida_amqp_connection_options_set_max_frame_size(options, frame))
        if channels is not None:
            check(lib.weida_amqp_connection_options_set_channel_max(options, channels))
        if idle is not None:
            check(lib.weida_amqp_connection_options_set_idle_time_out_ms(options, idle))
        if handshake is not None:
            check(lib.weida_amqp_connection_options_set_handshake_timeout_ms(options, handshake))
        if budget is not None:
            check(lib.weida_amqp_connection_options_set_close_budget_ms(options, budget))
        if write is not None:
            check(lib.weida_amqp_connection_options_set_write_timeout_ms(options, write))
        if resolved is not None:
            check(lib.weida_amqp_connection_options_set_max_resolved_addresses(options, resolved))
        for capability in offered:
            check(lib.weida_amqp_connection_options_add_offered_capability(options, c_string("capability", capability)))
        for capability in desired:
            check(lib.weida_amqp_connection_options_add_desired_capability(options, c_string("capability", capability)))
        if mechanisms == ["ANONYMOUS"]:
            check(lib.weida_amqp_connection_options_set_sasl_anonymous(options))
        elif mechanisms == ["PLAIN"]:
            check(
                lib.weida_amqp_connection_options_set_sasl_plain(
                    options, c_string("sasl_user", sasl_user), c_string("sasl_password", sasl_password)
                )
            )
        elif mechanisms == ["EXTERNAL"]:
            check(
                lib.weida_amqp_connection_options_set_sasl_external(
                    options, ffi.NULL if authzid is None else ffi.new("char[]", authzid)
                )
            )
        if tls is not None:
            with tls._native() as terms:
                check(lib.weida_amqp_connection_options_set_tls(options, terms))
            if tls_mode is None:
                # `amqps`: TLS from the first octet, as on port 5671.
                check(lib.weida_amqp_connection_options_set_tls_mode(options, lib.WEIDA_AMQP_TLS_MODE_DIRECT))
        if tls_mode is not None:
            check(lib.weida_amqp_connection_options_set_tls_mode(options, TLS_MODES[tls_mode]))
        if tls_server_name is not None:
            check(lib.weida_amqp_connection_options_set_tls_server_name(options, c_string("tls_server_name", tls_server_name)))
        # Refused where it is configured, before a socket is opened.
        check(lib.weida_amqp_connection_options_validate(options))

    _configured(options, lib.weida_amqp_connection_options_drop, settings)
    try:
        out = ffi.new("weida_amqp_context **")
        check(lib.weida_amqp_context_owned(threads, out))
        context = Handle(out[0], lib.weida_amqp_context_drop)
        op = held(Op.start, CONNECT, context, c_string("host", host), port, options)
    finally:
        lib.weida_amqp_connection_options_drop(options)
    return op, context


class ConnectionBase(Handle):
    """One connection: the getters, and the start and decoding of every
    operation."""

    # The classes `begin` makes; the surface fills them in.
    _session_class: type

    def __init__(self, ptr, context: Handle) -> None:
        super().__init__(ptr, lib.weida_amqp_connection_drop, context)

    def remote(self) -> Dict[str, Any]:
        """What the peer said in its `open`, as a dict. Read rather than
        assumed: `max_frame_size` here is the number this client's frames
        are bounded by, and `channel_max` the number that decides how many
        sessions it may begin."""
        out = ffi.new("weida_amqp_remote_open **")
        check(held(lib.weida_amqp_connection_remote, self, out))
        remote = out[0]
        try:
            idle = lib.weida_amqp_remote_open_idle_time_out_ms(remote)
            return {
                "container_id": text(lib.weida_amqp_remote_open_container_id, remote),
                "hostname": text(lib.weida_amqp_remote_open_hostname, remote),
                "max_frame_size": lib.weida_amqp_remote_open_max_frame_size(remote),
                "channel_max": lib.weida_amqp_remote_open_channel_max(remote),
                "idle_time_out": None if idle < 0 else idle / 1000.0,
                "offered_capabilities": [
                    text(lib.weida_amqp_remote_open_offered_capability_at, remote, index) or ""
                    for index in range(lib.weida_amqp_remote_open_offered_capability_count(remote))
                ],
                "desired_capabilities": [
                    text(lib.weida_amqp_remote_open_desired_capability_at, remote, index) or ""
                    for index in range(lib.weida_amqp_remote_open_desired_capability_count(remote))
                ],
                "outgoing_frame_size": lib.weida_amqp_remote_open_outgoing_frame_size(remote),
            }
        finally:
            lib.weida_amqp_remote_open_drop(remote)

    def _state(self):
        out = ffi.new("weida_amqp_state **")
        check(held(lib.weida_amqp_connection_state, self, out))
        return out[0]

    def state(self) -> str:
        """`open`, `closing`, `closed` or `failed`, as one word."""
        ptr = self._state()
        try:
            return _name_of(CONNECTION_STATES, lib.weida_amqp_state_kind(ptr))
        finally:
            lib.weida_amqp_state_drop(ptr)

    def is_usable(self) -> bool:
        """Whether a session may still be begun on this connection."""
        ptr = self._state()
        try:
            return bool(lib.weida_amqp_state_is_usable(ptr))
        finally:
            lib.weida_amqp_state_drop(ptr)

    def _begin_op(
        self,
        incoming_window: Optional[int],
        outgoing_window: Optional[int],
        handle_max: Optional[int],
        offered_capabilities,
        desired_capabilities,
    ) -> Op:
        offered = _strings("offered_capabilities", offered_capabilities)
        desired = _strings("desired_capabilities", desired_capabilities)
        incoming = None if incoming_window is None else integer("incoming_window", incoming_window, _U32)
        outgoing = None if outgoing_window is None else integer("outgoing_window", outgoing_window, _U32)
        handles = None if handle_max is None else integer("handle_max", handle_max, _U32)
        if incoming is None and outgoing is None and handles is None and not offered and not desired:
            return held(Op.start, BEGIN, self, ffi.NULL)
        options = _made(lib.weida_amqp_session_options_new, "weida_amqp_session_options *")

        def settings(options) -> None:
            if incoming is not None:
                check(lib.weida_amqp_session_options_set_incoming_window(options, incoming))
            if outgoing is not None:
                check(lib.weida_amqp_session_options_set_outgoing_window(options, outgoing))
            if handles is not None:
                check(lib.weida_amqp_session_options_set_handle_max(options, handles))
            for capability in offered:
                check(lib.weida_amqp_session_options_add_offered_capability(options, c_string("capability", capability)))
            for capability in desired:
                check(lib.weida_amqp_session_options_add_desired_capability(options, c_string("capability", capability)))

        _configured(options, lib.weida_amqp_session_options_drop, settings)
        try:
            return held(Op.start, BEGIN, self, options)
        finally:
            lib.weida_amqp_session_options_drop(options)

    def _session(self, outs: tuple):
        return self._session_class(outs[0], self)

    def _close_op(self, condition: Optional[str], description: Optional[str]) -> Op:
        return held(
            Op.start,
            CLOSE,
            self,
            optional_c_string("condition", condition),
            optional_c_string("description", description),
        )

    def _closed_op(self) -> Op:
        return held(Op.start, CLOSED, self)

    @staticmethod
    def _closed_text(outs: tuple) -> str:
        """Why the connection left `open`, as one line."""
        ptr = outs[0]
        try:
            kind = _name_of(CONNECTION_STATES, lib.weida_amqp_state_kind(ptr))
            if kind == "closed":
                condition = _take_condition(lib.weida_amqp_state_condition, ptr)
                return "closed" if condition is None else f"closed: {condition}"
            if kind == "failed":
                return f"failed: {text(lib.weida_amqp_state_failure, ptr) or ''}"
            return kind
        finally:
            lib.weida_amqp_state_drop(ptr)

    def __repr__(self) -> str:
        if self._pointer_closed:
            return "<Connection dropped>"
        return f"<Connection {self.state()}>"


def _link_options(
    name: str,
    role: str,
    address: Optional[str],
    snd_settle_mode: Optional[str],
    rcv_settle_mode: Optional[str],
    max_message_size: Optional[int],
    dynamic: bool,
    source: Optional[Source],
    target: Optional[Target],
):
    """The C link options of an attach, validated.

    `role` decides which terminus the address goes in, and that is not a
    convenience: "the link is always considered to be between the source as
    described by the sender and the target as described by the receiver", so a
    sender names a target and a receiver names a source. The terminus of the
    other end is the library's default unless one is given."""
    c_string("name", name)
    if not isinstance(role, str) or role not in ROLES:
        raise Configuration(f"{role!r} is not a role; Part 2 section 2.7.3 names two: sender, receiver")
    if address is not None:
        c_string("address", address)
    if source is not None and not isinstance(source, Source):
        raise TypeError("source is a weida_amqp.Source")
    if target is not None and not isinstance(target, Target):
        raise TypeError("target is a weida_amqp.Target")
    sending = role == "sender"
    own = target if sending else source
    if own is not None and (address is not None or dynamic):
        raise ValueError("address and dynamic name the terminus of this end, which was given as a terminus too")
    if own is None:
        # A dynamic terminus asks the peer to create a node and report its
        # address, so the address a caller gave is not the one it will use.
        node = (Target if sending else Source)(None if dynamic else address, dynamic=dynamic)
    else:
        node = own
    snd = None if snd_settle_mode is None else sender_settle_mode(snd_settle_mode)
    rcv = None if rcv_settle_mode is None else receiver_settle_mode(rcv_settle_mode)
    size = None if max_message_size is None else integer("max_message_size", max_message_size, _I64_MAX)
    out = ffi.new("weida_amqp_link_options **")
    with node._native() as terminus:
        check(
            (lib.weida_amqp_link_options_sender if sending else lib.weida_amqp_link_options_receiver)(
                c_string("name", name), terminus, out
            )
        )

    def settings(options) -> None:
        other = source if sending else target
        if other is not None:
            with other._native() as terminus:
                check((lib.weida_amqp_link_options_set_source if sending else lib.weida_amqp_link_options_set_target)(options, terminus))
        if snd is not None:
            check(lib.weida_amqp_link_options_set_snd_settle_mode(options, snd))
        if rcv is not None:
            check(lib.weida_amqp_link_options_set_rcv_settle_mode(options, rcv))
        if size is not None:
            check(lib.weida_amqp_link_options_set_max_message_size(options, size))
        check(lib.weida_amqp_link_options_validate(options))

    return _configured(out[0], lib.weida_amqp_link_options_drop, settings)


class SessionBase(Handle):
    """One session: the getters, and the start and decoding of every
    operation."""

    # The class `attach` makes; the surface fills it in.
    _link_class: type

    def __init__(self, ptr, connection: ConnectionBase) -> None:
        super().__init__(ptr, lib.weida_amqp_session_drop, connection)

    def _outgoing_channel(self) -> int:
        return held(lib.weida_amqp_session_outgoing_channel, self)

    def _incoming_channel(self) -> Read:
        return _read_out(
            lib.weida_amqp_session_incoming_channel, self, "uint16_t", lambda value, rc: value if rc == 1 else None
        )

    def _windows(self) -> Read:
        return _read_out(lib.weida_amqp_session_windows, self, "weida_amqp_windows *", lambda ptr, rc: Windows._take(ptr))

    def _state(self) -> Read:
        def finish(ptr, rc) -> str:
            try:
                return _name_of(SESSION_STATES, lib.weida_amqp_session_state_kind(ptr))
            finally:
                lib.weida_amqp_session_state_drop(ptr)

        return _read_out(lib.weida_amqp_session_get_state, self, "weida_amqp_session_state *", finish)

    def _may_send(self) -> Read:
        return Read(lambda: held(lib.weida_amqp_session_may_send, self), lambda rc: bool(rc))

    def _attach_op(
        self,
        name: str,
        role: str,
        address: Optional[str],
        snd_settle_mode: Optional[str],
        rcv_settle_mode: Optional[str],
        max_message_size: Optional[int],
        dynamic: bool,
        source: Optional[Source],
        target: Optional[Target],
    ) -> Op:
        options = _link_options(
            name, role, address, snd_settle_mode, rcv_settle_mode, max_message_size, dynamic, source, target
        )
        try:
            return held(Op.start, ATTACH, self, options)
        finally:
            lib.weida_amqp_link_options_drop(options)

    def _link(self, outs: tuple):
        return self._link_class(outs[0], self)

    def _flow_op(self, echo: bool) -> Op:
        return held(Op.start, FLOW, self, 1 if echo else 0)

    def _end_op(self, condition: Optional[str], description: Optional[str]) -> Op:
        return held(
            Op.start,
            END,
            self,
            optional_c_string("condition", condition),
            optional_c_string("description", description),
        )

    def __repr__(self) -> str:
        return "<Session>"


class LinkBase(DeliveryStream):
    """One link: the getters, and the start and decoding of every operation.

    A link is also the stream of its deliveries (`DeliveryStream`)."""

    def __init__(self, ptr, session: SessionBase) -> None:
        super().__init__(ptr, session)
        # Outcomes a cancelled `settled` took, for the `settled` that asks
        # for that delivery next.
        self._restored: Dict[int, Outcome] = {}

    # -- getters

    def _name(self) -> str:
        return held(text, lib.weida_amqp_link_name, self) or ""

    def _role(self) -> str:
        return _name_of(ROLES, held(lib.weida_amqp_link_role, self))

    def _output_handle(self) -> int:
        return held(lib.weida_amqp_link_output_handle, self)

    def _input_handle(self) -> Read:
        return _read_out(lib.weida_amqp_link_input_handle, self, "uint32_t", lambda value, rc: value if rc == 1 else None)

    def _negotiated(self) -> Read:
        return _read_out(
            lib.weida_amqp_link_negotiated,
            self,
            "weida_amqp_negotiated *",
            lambda ptr, rc: Negotiated._take(ptr) if rc == 1 else None,
        )

    def _credit(self) -> Read:
        return _read_out(lib.weida_amqp_link_credit, self, "weida_amqp_credit *", lambda ptr, rc: Credit._take(ptr))

    def _state(self) -> Read:
        def finish(ptr, rc) -> str:
            try:
                return _name_of(LINK_STATES, lib.weida_amqp_link_state_kind(ptr))
            finally:
                lib.weida_amqp_link_state_drop(ptr)

        return _read_out(lib.weida_amqp_link_get_state, self, "weida_amqp_link_state *", finish)

    def _may_send(self) -> Read:
        return Read(lambda: held(lib.weida_amqp_link_may_send, self), lambda rc: bool(rc))

    def _unsettled(self) -> Read:
        def finish(ptr, rc) -> List[Tuple[int, bytes, Optional[str], Optional[str], bool]]:
            try:
                pending: List[Tuple[int, bytes, Optional[str], Optional[str], bool]] = []
                for index in range(lib.weida_amqp_unsettled_len(ptr)):
                    entry = ffi.new("weida_amqp_pending **")
                    check(lib.weida_amqp_unsettled_at(ptr, index, entry))
                    try:
                        pending.append(
                            (
                                lib.weida_amqp_pending_delivery_id(entry[0]),
                                _tag(lib.weida_amqp_pending_delivery_tag, entry[0]),
                                _outcome_name(lib.weida_amqp_pending_ours, entry[0]),
                                _outcome_name(lib.weida_amqp_pending_theirs, entry[0]),
                                bool(lib.weida_amqp_pending_settled_here(entry[0])),
                            )
                        )
                    finally:
                        lib.weida_amqp_pending_drop(entry[0])
                return pending
            finally:
                lib.weida_amqp_unsettled_drop(ptr)

        return _read_out(lib.weida_amqp_link_unsettled, self, "weida_amqp_unsettled *", finish)

    # -- operations

    def _grant_credit_op(self, credit: int) -> Op:
        return held(Op.start, GRANT_CREDIT, self, integer("credit", credit, _U32))

    def _drain_op(self) -> Op:
        return held(Op.start, DRAIN, self)

    def _stop_op(self) -> Op:
        return held(Op.start, STOP, self)

    def _replenish_op(self) -> Op:
        return held(Op.start, REPLENISH, self)

    def _accept_op(self, delivery_id: int) -> Op:
        return held(Op.start, ACCEPT, self, integer("delivery_id", delivery_id, _U32))

    def _release_op(self, delivery_id: int) -> Op:
        return held(Op.start, RELEASE, self, integer("delivery_id", delivery_id, _U32))

    def _reject_op(self, delivery_id: int, condition: Optional[str], description: Optional[str]) -> Op:
        integer("delivery_id", delivery_id, _U32)
        return held(
            Op.start,
            REJECT,
            self,
            delivery_id,
            optional_c_string("condition", condition),
            optional_c_string("description", description),
        )

    def _modify_op(self, delivery_id: int, delivery_failed: Optional[bool], undeliverable_here: Optional[bool]) -> Op:
        integer("delivery_id", delivery_id, _U32)
        return held(
            Op.start,
            MODIFY,
            self,
            delivery_id,
            -1 if delivery_failed is None else int(bool(delivery_failed)),
            -1 if undeliverable_here is None else int(bool(undeliverable_here)),
        )

    def _settle_op(
        self,
        first: int,
        last: int,
        outcome: str,
        condition: Optional[str],
        description: Optional[str],
        delivery_failed: Optional[bool],
        undeliverable_here: Optional[bool],
        message_annotations: Optional[dict],
    ) -> Op:
        integer("first", first, _U32)
        integer("last", last, _U32)
        handle = build_outcome(outcome, condition, description, delivery_failed, undeliverable_here, message_annotations)
        try:
            return held(Op.start, SETTLE, self, first, last, handle)
        finally:
            lib.weida_amqp_outcome_drop(handle)

    def _settled_op(self, delivery_id: int) -> Op:
        return held(Op.start, SETTLED, self, integer("delivery_id", delivery_id, _U32))

    def _salvage_outcome(self, delivery_id: int) -> Callable[[tuple], None]:
        """What a cancelled `settled` does with an outcome it took: keeps it
        for the next `settled` of that delivery."""

        def keep(written: tuple) -> None:
            if written[0] != ffi.NULL:
                self._restored[delivery_id] = Outcome._take(written[0])

        return keep

    def _send_op(self, message: Message) -> Op:
        with message._native() as native:
            return held(Op.start, SEND, self, native)

    @staticmethod
    def _message(body, fields: Dict[str, Any]) -> Message:
        """The message of a `send`: `body` is the body of a new `Message`
        built with `fields`, or one already built."""
        if isinstance(body, Message):
            if fields:
                raise TypeError("a Message is sent as it is; its fields are not given again")
            return body
        return Message(body, **fields)

    @staticmethod
    def _sent(outs: tuple) -> Tuple[int, bytes, int, bool]:
        """`(delivery_id, delivery_tag, frames, settled)` of a finished send,
        and the handle released."""
        ptr = outs[0]
        try:
            return (
                lib.weida_amqp_sent_delivery_id(ptr),
                _tag(lib.weida_amqp_sent_delivery_tag, ptr),
                lib.weida_amqp_sent_frames(ptr),
                bool(lib.weida_amqp_sent_settled(ptr)),
            )
        finally:
            lib.weida_amqp_sent_drop(ptr)

    def _detach_op(self, closed: bool, condition: Optional[str], description: Optional[str]) -> Op:
        return held(
            Op.start,
            DETACH,
            self,
            1 if closed else 0,
            optional_c_string("condition", condition),
            optional_c_string("description", description),
        )

    def __repr__(self) -> str:
        return "<Link>"


def _tag(getter, ptr) -> bytes:
    length = ffi.new("size_t *")
    data = getter(ptr, length)
    return b"" if data == ffi.NULL else bytes(ffi.buffer(data, length[0]))


def _outcome_name(getter, ptr) -> Optional[str]:
    out = ffi.new("weida_amqp_outcome **")
    if check(getter(ptr, out)) != 1:
        return None
    try:
        return ffi.string(lib.weida_amqp_outcome_name(out[0])).decode()
    finally:
        lib.weida_amqp_outcome_drop(out[0])


__all__ = [
    "ConnectionBase",
    "LinkBase",
    "Read",
    "SessionBase",
    "start_connect",
]
