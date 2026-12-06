"""The connection, for both surfaces.

# Where the reactor comes from

A NATS connection is not a context: it is one socket with a driver behind it.
The library's context is the reactor, and this package offers the three ways
to reach one that mean something to a Python process:

| Python | What it is for |
| --- | --- |
| `await weida_nats.connect(host, port)` | The default: the connection owns a reactor of `worker_threads` threads (one is enough for a driver whose work is a socket and a timer), and no asyncio loop drives it. |
| `await Connection.connect_sharing(other, host, port)` | A second connection on the first one's reactor: two connections to two clusters over one thread pool. |
| `await Connection.connect_current(host, port)` | Always raises `Runtime`: `libweida_nats` owns its reactor and has no constructor that joins an ambient one, and a plain Python process has none to join. Kept so a caller that tried it learns why. |

There is no `Connection()` constructor: connecting reads the server's `INFO`
and answers it, so it is a coroutine, and a `__new__` that dialled would be a
constructor that blocks an event loop.

# What keeps the reactor alive

The context handle is the parent of every connection made on it, and the
connection is the parent of every subscription and refusal reader made from
it: a program that keeps a subscription and drops the connection object is a
program whose messages must keep arriving.

# No protocol behaviour lives here

Everything that starts an operation, decodes its result or reads a getter is
here, once; `sync` and `asyncio` add the methods that wait (`op.result()`
against `await op.result_async()`), so the surfaces cannot disagree about what
an operation does. Subject validation, `INFO.max_payload`, the inbox, the
mandatory request window, the 503-versus-timeout distinction, queue groups and
every bound are the library's, called and never re-derived.
"""

from typing import Any, Dict, List, Optional, Tuple

from weida_nats import _options
from weida_nats._convert import MAX_QUEUE, binary, byte_args, c_string, integer, millis, subject
from weida_nats._errors import Runtime, check
from weida_nats._handle import Handle
from weida_nats._native import ffi, lib
from weida_nats._nonce import Serving
from weida_nats._ops import (
    CLOSE,
    CLOSED,
    CONNECT,
    CONNECT_TLS,
    FLUSH,
    LAME_DUCK_NOTICE,
    PUBLISH,
    PUBLISH_WITH,
    REQUEST,
    REQUEST_MANY,
    SUBSCRIBE,
    SUBSCRIBE_WITH_QUEUE_GROUP,
    Op,
)
from weida_nats._values import Message, RemoteInfo, State, TlsConfig, headers_native, headers_of
from weida_nats._wait import held


def new_core(worker_threads: int) -> Handle:
    """A context owning a reactor of `worker_threads` threads. The reactor is
    the library's and the caller never sees it. It shuts down in the
    background once the context and every connection, subscription and op made
    from it are gone, so dropping the context first is fine."""
    threads = integer("worker_threads", worker_threads, 2**64 - 1)
    out = ffi.new("weida_nats_context **")
    check(lib.weida_nats_context_owned(threads, out))
    return Handle(out[0], lib.weida_nats_context_drop)


def no_ambient_reactor() -> Runtime:
    """The failure of `Connection.connect_current`."""
    return Runtime("there is no ambient reactor: a connection owns its own, or shares another's")


def start_connect(
    core: Handle, host: str, port: int, tls: Optional[TlsConfig], options: Dict[str, Any]
) -> Tuple[Op, Optional[Serving]]:
    """Starts a connect on `core`'s reactor. The options are read and
    validated first, so a refusal arrives before anything is dialled."""
    c_host = c_string("host", host)
    c_port = integer("port", port, 65535)
    if tls is not None and not isinstance(tls, TlsConfig):
        raise TypeError("tls is a weida_nats.TlsConfig")
    native, signer = _options.native(options)
    serving = None if signer is None else Serving(signer)
    queue = ffi.NULL if serving is None else serving.queue
    try:
        if tls is None:
            op = held(Op.start, CONNECT, core, c_host, c_port, native, queue)
        else:
            with tls._native() as terms:
                op = held(Op.start, CONNECT_TLS, core, c_host, c_port, native, terms, queue)
    except BaseException:
        if serving is not None:
            serving.drop()
        raise
    return op, serving


def _replies(ptr) -> List[Message]:
    """The messages of a `request_many`, in the order they arrived, and the
    list dropped."""
    try:
        messages = []
        for index in range(lib.weida_nats_replies_len(ptr)):
            out = ffi.new("weida_nats_message **")
            check(lib.weida_nats_replies_at(ptr, index, out))
            messages.append(Message._take(out[0]))
        return messages
    finally:
        lib.weida_nats_replies_drop(ptr)


class ConnectionBase(Handle):
    """One connection to one server: the getters, and the start and decoding
    of every operation."""

    # The classes the surface fills in.
    _subscription_class: type
    _refusals_class: type

    def __init__(self, ptr, core: Handle) -> None:
        super().__init__(ptr, lib.weida_nats_connection_drop, core)

    # -- getters ----------------------------------------------------------

    def info(self) -> RemoteInfo:
        """The server's `INFO`, as it now stands. A later `INFO` merges into
        this rather than replacing it, so a topology notice that mentions no
        `max_payload` does not change one."""
        out = ffi.new("weida_nats_info **")
        check(held(lib.weida_nats_connection_info, self, out))
        return RemoteInfo._take(out[0])

    def max_payload(self) -> int:
        """`INFO.max_payload`: the largest publication this server accepts.
        The check against it is the library's, before anything is written;
        this is here to be read, not to be re-applied."""
        out = ffi.new("uint64_t *")
        check(held(lib.weida_nats_connection_max_payload, self, out))
        return out[0]

    def headers_supported(self) -> bool:
        """Whether headers were negotiated, which is what `HPUB` needs."""
        return bool(check(held(lib.weida_nats_connection_headers_supported, self)))

    def is_lame_duck(self) -> bool:
        """Whether the server has said it is draining (`INFO.ldm`)."""
        return bool(check(held(lib.weida_nats_connection_is_lame_duck, self)))

    def state(self) -> State:
        """Where this connection is, now."""
        out = ffi.new("weida_nats_state **")
        check(held(lib.weida_nats_connection_state, self, out))
        return State._take(out[0])

    def refusals(self):
        """A reader of the refusals the server sends from now on: the `-ERR`s
        that leave the connection alone (a publish or subscription outside the
        user's permissions, a malformed subject, the subscription limit).
        Publishing succeeds when the operation was queued, and nothing more:
        this is where an application learns that a publish was not accepted."""
        out = ffi.new("weida_nats_refusals **")
        check(held(lib.weida_nats_connection_refusals, self, out))
        return self._refusals_class(out[0], self)

    # -- starts -----------------------------------------------------------

    def _publish_op(self, subject_: Any, payload: Any) -> Op:
        c_subject = subject("subject", subject_)
        data, length = byte_args(binary("payload", payload))
        return held(Op.start, PUBLISH, self, c_subject, data, length)

    def _publish_with_op(self, subject_: Any, reply_to: Any, headers: Any, payload: Any) -> Op:
        c_subject = subject("subject", subject_)
        c_reply = ffi.NULL if reply_to is None else ffi.new("char[]", subject("reply_to", reply_to))
        pairs = None if headers is None else headers_of(headers)
        data, length = byte_args(b"" if payload is None else binary("payload", payload))
        if pairs is None:
            return held(Op.start, PUBLISH_WITH, self, c_subject, c_reply, ffi.NULL, data, length)
        with headers_native(pairs) as block:
            return held(Op.start, PUBLISH_WITH, self, c_subject, c_reply, block, data, length)

    def _subscribe_op(self, subject_: Any) -> Op:
        return held(Op.start, SUBSCRIBE, self, subject("subject", subject_))

    def _subscribe_with_queue_group_op(self, subject_: Any, queue_group: Any) -> Op:
        return held(
            Op.start,
            SUBSCRIBE_WITH_QUEUE_GROUP, self, subject("subject", subject_), subject("queue_group", queue_group)
        )

    def _request_op(self, subject_: Any, payload: Any, timeout: float) -> Op:
        c_subject = subject("subject", subject_)
        data, length = byte_args(binary("payload", payload))
        window = millis("timeout", timeout)
        return held(Op.start, REQUEST, self, c_subject, data, length, window)

    def _request_many_op(self, subject_: Any, payload: Any, timeout: float, max_replies: int) -> Op:
        c_subject = subject("subject", subject_)
        data, length = byte_args(binary("payload", payload))
        window = millis("timeout", timeout)
        most = integer("max_replies", max_replies, MAX_QUEUE)
        return held(Op.start, REQUEST_MANY, self, c_subject, data, length, window, most)

    def _flush_op(self) -> Op:
        return held(Op.start, FLUSH, self)

    def _close_op(self) -> Op:
        return held(Op.start, CLOSE, self)

    def _lame_duck_notice_op(self) -> Op:
        return held(Op.start, LAME_DUCK_NOTICE, self)

    def _closed_op(self) -> Op:
        return held(Op.start, CLOSED, self)

    # -- decodes ----------------------------------------------------------

    def _subscription(self, outs: tuple):
        return self._subscription_class(outs[0], self)

    @staticmethod
    def _message(outs: tuple) -> Message:
        return Message._take(outs[0])

    @staticmethod
    def _messages(outs: tuple) -> List[Message]:
        return _replies(outs[0])

    @staticmethod
    def _notified(outs: tuple) -> bool:
        return bool(outs[0])

    @staticmethod
    def _ended(outs: tuple) -> State:
        return State._take(outs[0])

    def _repr(self, module: str, extra: str = "") -> str:
        state = self.state()
        shown = f"failed: {state.why}" if state.name == "failed" else state.name
        return f"<{module}.Connection {shown} max_payload={self.max_payload()}{extra}>"
