"""The context, the sockets and their contexts, for both surfaces.

# What is shared

`Context` owns the reactor, a socket is one of the eleven protocols (or a raw
one) on it, and `req`, `rep`, `surveyor` and `respondent` sockets hand out
contexts of their own, each one transaction. The two surfaces differ only in how
they wait: everything that starts an operation, decodes its result or reads a
getter is here, once, and `sync` and `asyncio` add the methods that wait
(`op.result()` against `await op.result_async()`), so the surfaces cannot
disagree about what an operation does.

The socket classes are built from small mixins named for what a protocol can
do (`Sends`, `Receives`, `TryReceives`, ...): the eleven types of NNG are
eleven choices from that list, the way `docs/c/nng.md` lists them.

# A receive is a try

The library's receive is a try (R3a) with a readiness descriptor: a take that
gives up stays in flight in the handle and the next call resumes it. What
Python can still lose is a take that finished in the instant its waiter was
cancelled; those messages are kept in `_kept` and handed out first by the next
receive, so a cancelled receive gives the message back (for every protocol: a
REQ's reply or a REP's request is already the library's by then, and handing it
out first keeps the transaction in the state the library left it).
"""

import collections
from typing import Any, Deque, List, Optional, Tuple

from weida_nng import _ops
from weida_nng._convert import binary, byte_args, c_string, integer, millis, text
from weida_nng._errors import AGAIN, ECLOSED, ENOTSUP, ESTATE, Closed, check, would_block
from weida_nng._handle import Handle
from weida_nng._native import ffi, lib
from weida_nng._ops import Op
from weida_nng._pipes import PipeEventsBase, pipe_infos
from weida_nng._values import PROTOCOL_NAMES, PROTOCOLS, Broadcast, EndpointOptions, Message, SocketOptions, body_of
from weida_nng._wait import call_sync

_U64 = 0xFFFFFFFFFFFFFFFF
# How long an unanswered `add_pre` question waits by default: the handshake
# timeout's default, which is what a pending connection may take anyway.
_DEFAULT_BOUND = lib.WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS / 1000


class ContextBase:
    """A context owning a reactor. The reactor is the library's and the caller
    never sees it: no asyncio loop drives it, and none is needed. It shuts down
    in the background once the context and every socket, context and op made
    from it are gone, so dropping the context first is fine.

    `max_sockets` is how many sockets the context admits at once,
    `worker_threads` the reactor's threads and `close_budget` how long
    `shutdown` waits for the open sockets, in seconds (finite by default, where
    `nng_close` waits for its own drain)."""

    def __init__(
        self,
        *,
        max_sockets: Optional[int] = None,
        worker_threads: Optional[int] = None,
        close_budget: Optional[float] = None,
    ) -> None:
        if max_sockets is not None:
            integer("max_sockets", max_sockets, _U64)
        if worker_threads is not None:
            integer("worker_threads", worker_threads, _U64)
        budget = None if close_budget is None else millis("close_budget", close_budget)
        config = ffi.new("weida_nng_context_config **")
        check(lib.weida_nng_context_config_new(config))
        try:
            if max_sockets is not None:
                check(lib.weida_nng_context_config_set_max_sockets(config[0], max_sockets))
            if worker_threads is not None:
                check(lib.weida_nng_context_config_set_worker_threads(config[0], worker_threads))
            if budget is not None:
                check(lib.weida_nng_context_config_set_close_budget_ms(config[0], budget))
            out = ffi.new("weida_nng_context **")
            check(lib.weida_nng_context_owned_with(config[0], out))
        finally:
            lib.weida_nng_context_config_drop(config[0])
        self._core = Handle(out[0], lib.weida_nng_context_drop)
        self._max_sockets = lib.weida_nng_context_max_sockets(out[0])
        self._worker_threads = lib.weida_nng_context_worker_threads(out[0])
        self._close_budget = lib.weida_nng_context_close_budget_us(out[0]) / 1_000_000
        self._shut = False
        self._outstanding: Optional[int] = None

    @classmethod
    def owned(cls, **kwargs):
        """The same as the constructor, spelled for a reader who wants to see
        which of NNG's contexts is in use."""
        return cls(**kwargs)

    @classmethod
    def current(cls, **kwargs):
        """Always raises `ESTATE`: `libweida_nng` owns its reactor and has no
        constructor that joins an ambient one, and a plain Python process has
        none to join. Kept so a caller that tried it learns why."""
        raise ESTATE("there is no ambient reactor: a Context owns its own")

    @classmethod
    def sharing(cls, other: "ContextBase", **kwargs):
        """Always raises `ENOTSUP`: a second context on `other`'s reactor, with
        its own `inproc://` namespace and ceiling, is a constructor the C ABI
        does not have (one reactor per context, plan README rule 5)."""
        raise ENOTSUP("libweida_nng has no constructor that shares another context's reactor: a Context owns its own")

    @property
    def max_sockets(self) -> int:
        """How many sockets this context may hold at once."""
        return self._max_sockets

    @property
    def worker_threads(self) -> int:
        """The reactor's worker threads."""
        return self._worker_threads

    @property
    def close_budget(self) -> float:
        """How long `shutdown` waits, in seconds."""
        return self._close_budget

    @property
    def socket_count(self) -> int:
        """Sockets currently open on this context."""
        return lib.weida_nng_context_socket_count(self._core._p())

    @property
    def closed(self) -> bool:
        """Whether `shutdown` has begun."""
        return self._shut or bool(lib.weida_nng_context_is_closed(self._core._p()))

    def _shutdown_op(self) -> Optional[Op]:
        """Starts the shutdown, which **consumes** the context handle (R6):
        the call neither uses nor drops it afterwards. `None` when it was run
        already; the answer is `_outstanding`."""
        if self._shut:
            if self._outstanding is None:
                raise Closed("the context is shutting down")
            return None
        self._shut = True
        ptr = self._core._p()
        try:
            return Op.start(_ops.SHUTDOWN, ptr)
        finally:
            self._core._spent()

    def _finished(self, results: tuple) -> int:
        self._outstanding = int(results[0])
        return self._outstanding

    def _check_open(self) -> Any:
        """The C context, for a socket to be made on; `ECLOSED` once shut."""
        if self._shut:
            raise ECLOSED("this context has been shut down")
        return self._core._p()


class Receives:
    """What a try handle (a socket or a context) needs to be received from, for
    both surfaces: the attempt, the kept message, the decode. The class names
    its C functions by `_c(name)` and may take extra values before the
    message (`_RECV_PRE`, a raw socket's pipe)."""

    _RECV_PRE: Tuple[str, ...] = ()

    def fileno(self) -> int:
        """The receive readiness descriptor (R11)."""
        out = ffi.new("int64_t *")
        check(self._c("recv_fd")(self._p(), out))  # type: ignore[attr-defined]
        return out[0]

    def _recv_attempt(self):
        before = tuple(ffi.new(ctype) for ctype in self._RECV_PRE)
        out = ffi.new("weida_nng_message **")
        ptr = self._p()  # type: ignore[attr-defined]
        receive = self._c("recv")
        return before, out, (lambda ms: receive(ptr, ms, *before, out))

    def _finish(self, before, ptr) -> Any:
        """What a receive answers for the message `ptr` (which is dropped)."""
        return body_of(ptr)

    def _keep(self, before, ptr) -> None:
        """Keeps a message that was taken as its waiter went away."""
        if ptr != ffi.NULL:
            self._kept.append((tuple(value[0] for value in before), ffi.gc(ptr, lib.weida_nng_message_drop)))  # type: ignore[attr-defined]

    def _kept_message(self) -> Tuple[bool, Any]:
        try:
            before, ptr = self._kept.popleft()  # type: ignore[attr-defined]
        except IndexError:
            return False, None
        ffi.gc(ptr, None)
        return True, self._finish(before, ptr)

    def _received(self, before, out) -> Any:
        return self._finish(tuple(value[0] for value in before), out[0])

    def _recv_blocking(self) -> Any:
        """Blocks until a message arrives or the socket's `recv_timeout` ends
        the wait (`ETIMEDOUT`). Ctrl-C ends it."""
        done, kept = self._kept_message()
        if done:
            return kept
        before, out, attempt = self._recv_attempt()
        call_sync(attempt, None)
        return self._received(before, out)

    async def _recv_async(self) -> Any:
        """`_recv_blocking` on the running loop, through the descriptor.
        Cancelling it loses nothing."""
        from weida_nng._wait import proactor

        done, kept = self._kept_message()
        if done:
            return kept
        before, out, attempt = self._recv_attempt()
        loop = _running_loop()
        try:
            if proactor(loop):
                from weida_nng._pipes import _in_thread

                await _in_thread(loop, attempt)
            else:
                await self._waiters().wait(attempt)  # type: ignore[attr-defined]
        except BaseException:
            # The take may have finished in the instant of the cancel.
            self._keep(before, out[0])
            raise
        return self._received(before, out)


def _running_loop():
    import asyncio

    return asyncio.get_running_loop()


class TryReceives(Receives):
    """`recv_nowait`: the message if one is queued, `EAGAIN` if none is."""

    def recv_nowait(self):
        """The message if one is queued, `EAGAIN` if none is. A message given
        back by a cancelled receive is the next one."""
        done, kept = self._kept_message()
        if done:
            return kept
        before, out, attempt = self._recv_attempt()
        rc = attempt(0)
        if rc == AGAIN:
            raise would_block()
        check(rc)
        return self._received(before, out)


class ContextHandle(Receives, Handle):
    """One `nng_ctx`: a transaction of its own on a socket, a REQ's request, a
    REP's received request, a survey with its own deadline. Dropping it is
    `nng_ctx_close`."""

    _KIND = ""

    def __init__(self, ptr, parent: object, kind: Optional[str] = None) -> None:
        self._kind = kind or self._KIND
        super().__init__(ptr, getattr(lib, f"weida_nng_{self._kind}_ctx_drop"), parent)
        self._kept: Deque[Any] = collections.deque()

    def _c(self, name: str):
        return getattr(lib, f"weida_nng_{self._kind}_ctx_{name}")

    @property
    def id(self) -> int:
        """`nng_ctx_id()`: this context's number within its socket."""
        return self._c("id")(self._p())

    def _send_op(self, body) -> Op:
        data, length = byte_args(binary("body", body))
        return Op.start(_ops.context_send(self._kind), self._p(), data, length)

    def __repr__(self) -> str:
        return f"<weida_nng.{type(self).__name__} id={self.id}>"


class EndpointBase(Handle):
    """The surface every socket has: opening it, dialling and listening, its
    pipes and its close. The class names its type by `_TYPE` (`"req"`, ...,
    `"raw"`), and the C functions follow from it."""

    _TYPE = ""
    _OPEN = "new"
    # What a socket calls itself (`socket.protocol`).
    _CLASS_NAME = ""

    def __init__(self, context: ContextBase, options: Optional[SocketOptions] = None, *extra: int) -> None:
        if not isinstance(context, ContextBase):
            raise TypeError("context is a weida_nng.Context")
        if options is not None and not isinstance(options, SocketOptions):
            raise TypeError("options is a weida_nng.SocketOptions")
        self._context = context
        out = ffi.new(f"weida_nng_{self._TYPE}_socket **")
        opener = getattr(lib, f"weida_nng_{self._TYPE}_socket_{self._OPEN}")
        ctx = context._check_open()
        if options is None:
            check(opener(ctx, *extra, ffi.NULL, out))
        else:
            with options._native() as native:
                check(opener(ctx, *extra, native, out))
        super().__init__(out[0], self._c("drop"), context._core)
        self._kept: Deque[Any] = collections.deque()
        self._gate: Optional[PipeEventsBase] = None
        if options is not None and options.subscribe:
            try:
                self._subscribe_all(options.subscribe)
            except BaseException:
                self.drop()
                raise

    def _c(self, name: str):
        return getattr(lib, f"weida_nng_{self._TYPE}_socket_{name}")

    def _subscribe_all(self, prefixes) -> None:
        raise ENOTSUP(
            f"NNG_OPT_SUB_SUBSCRIBE is a SUB option and a {type(self).__name__} has no subscriptions"
        )

    @property
    def protocol(self) -> str:
        """The SP protocol this socket speaks, as NNG names it (`"req"`,
        `"pair0"`, ...)."""
        return PROTOCOL_NAMES[self._c("protocol")(self._p())]

    @property
    def pipe_count(self) -> int:
        """Pipes this socket can talk to right now."""
        return self._c("pipe_count")(self._p())

    def pipes(self) -> Tuple[Any, ...]:
        """A snapshot of this socket's pipes, in id order, as `PipeInfo`."""
        out = ffi.new("weida_nng_pipe_infos **")
        check(self._c("pipe_infos")(self._p(), out))
        return pipe_infos(out[0])

    def close(self) -> None:
        """`nng_close`: stops dialling and accepting, closes every pipe and
        discards what is queued. Idempotent."""
        check(self._c("close")(self._p()))

    def drop(self) -> None:
        gate, self._gate = self._gate, None
        if gate is not None:
            gate.close()
        super().drop()

    def _dial_op(self, url: str, options: Optional[EndpointOptions]) -> Op:
        return self._endpoint_op(_ops.dial, url, options)

    def _listen_op(self, url: str, options: Optional[EndpointOptions]) -> Op:
        return self._endpoint_op(_ops.listen, url, options)

    def _endpoint_op(self, spec, url: str, options: Optional[EndpointOptions]) -> Op:
        if options is not None and not isinstance(options, EndpointOptions):
            raise TypeError("options is a weida_nng.EndpointOptions")
        address = c_string("url", url)
        if options is None:
            return Op.start(spec(self._TYPE, False), self._p(), address)
        with options._native() as native:
            return Op.start(spec(self._TYPE, True), self._p(), address, native)

    @staticmethod
    def _dialled(results: tuple) -> str:
        """The URL of a finished dial; the dialler handle is dropped (dropping
        it does not stop the dialler)."""
        ptr = results[0]
        try:
            return text(lib.weida_nng_dialer_url, ptr) or ""
        finally:
            lib.weida_nng_dialer_drop(ptr)

    @staticmethod
    def _listening(results: tuple) -> str:
        """The endpoint actually bound by a finished listen, the only way to
        learn the port behind a `:0`."""
        ptr = results[0]
        try:
            return text(lib.weida_nng_listener_url, ptr) or ""
        finally:
            lib.weida_nng_listener_drop(ptr)

    def dial_nowait(self, url: str) -> str:
        """`NNG_FLAG_NONBLOCK`: creates the dialler, returns at once and
        retries in the background with the reconnect backoff. Returns the URL."""
        out = ffi.new("weida_nng_dialer **")
        check(self._c("dial_nonblocking")(self._p(), c_string("url", url), out))
        return self._dialled((out[0],))

    _events_class: type

    def pipe_events(self, *, bound: Optional[float] = None):
        """Installs a pipe-event queue on this socket and returns it: the stream
        of `add_pre` (a connection wants to become a pipe: answer it with
        `accept()` or `reject()`), `add_post` and `rem_post` events, as
        `PipeEvent`.

        `bound` is how long an unanswered question waits before the library
        rejects the pipe (seconds; the handshake timeout's default). The queue
        must be iterated by its own task or thread, not by the one that awaits
        a dial or a listen on this socket. `ESTATE` where this socket has one
        already: `close()` it first."""
        if self._gate is not None:
            raise ESTATE("this socket has a pipe-event queue already: close() it first")
        gate = self._events_class(_DEFAULT_BOUND if bound is None else bound, self)
        try:
            self._install_gate(gate)
        except BaseException:
            gate.drop()
            raise
        return gate

    def _install_gate(self, gate: PipeEventsBase) -> None:
        """Installs `gate`'s queue as this socket's pipe-event callback."""
        check(self._c("notify")(self._p(), gate._p()))
        gate._detach = self._remove_gate
        self._gate = gate

    def _remove_gate(self) -> None:
        self._gate = None
        if self._ptr is not None:
            self._c("notify")(self._ptr, ffi.NULL)

    def __repr__(self) -> str:
        return f"<weida_nng.{type(self).__name__} {self.protocol} pipes={self.pipe_count}>"


class Sends:
    """A protocol whose send waits for room: REQ, REP, PUSH, PAIR,
    SURVEYOR and RESPONDENT."""

    def _send_op(self, body) -> Op:
        data, length = byte_args(binary("body", body))
        return Op.start(_ops.send(self._TYPE), self._p(), data, length)  # type: ignore[attr-defined]


class TrySends(Sends):
    """`send_nowait` for the protocols that can say no at once."""

    def send_nowait(self, body) -> None:
        """Queues the message if a peer can take it now, and reports
        `ETIMEDOUT` if none can: NNG's own answer to a non-blocking send with
        no eligible peer."""
        data, length = byte_args(binary("body", body))
        check(self._c("try_send")(self._p(), data, length))  # type: ignore[attr-defined]


class Broadcasts:
    """PUB and BUS: never wait, and report what became of the copies."""

    def _broadcast(self, body) -> Broadcast:
        data, length = byte_args(binary("body", body))
        queued, dropped = ffi.new("size_t *"), ffi.new("size_t *")
        check(self._c("send")(self._p(), data, length, queued, dropped))  # type: ignore[attr-defined]
        return Broadcast(queued[0], dropped[0])

    def send_nowait(self, body) -> Broadcast:
        """The same as `send`, without the coroutine on the asyncio surface,
        since a broadcast never waits."""
        return self._broadcast(body)


class Subscribes:
    """SUB: filtering at the receiver, where SP puts it."""

    def _subscribe_all(self, prefixes) -> None:
        for prefix in prefixes:
            self.subscribe(prefix)

    def subscribe(self, prefix) -> None:
        """Subscribes to a byte prefix. The empty prefix admits everything.

        The match happens **here**, at the receiver, which is where SP puts it:
        a publisher sends every publication to every subscriber and this
        socket drops what it did not ask for."""
        data, length = byte_args(binary("prefix", prefix))
        check(self._c("subscribe")(self._p(), data, length))  # type: ignore[attr-defined]

    def unsubscribe(self, prefix) -> None:
        """Cancels one subscription. `ENOENT` if it was never made."""
        data, length = byte_args(binary("prefix", prefix))
        check(self._c("unsubscribe")(self._p(), data, length))  # type: ignore[attr-defined]

    @property
    def subscriptions(self) -> List[bytes]:
        """Every prefix this socket currently holds."""
        out = ffi.new("weida_nng_subscriptions **")
        check(self._c("subscriptions")(self._p(), out))  # type: ignore[attr-defined]
        try:
            length = ffi.new("size_t *")
            prefixes = []
            for index in range(lib.weida_nng_subscriptions_len(out[0])):
                pointer = lib.weida_nng_subscriptions_at(out[0], index, length)
                prefixes.append(ffi.buffer(pointer, length[0])[:] if pointer != ffi.NULL else b"")
            return prefixes
        finally:
            lib.weida_nng_subscriptions_drop(out[0])

    @property
    def discarded(self) -> int:
        """Publications this socket threw away: filtered out, or dropped
        because its queue was full."""
        return self._c("discarded")(self._p())  # type: ignore[attr-defined]


class DropsRequests:
    """REP and RESPONDENT: requests or surveys the socket discarded."""

    @property
    def dropped(self) -> int:
        """Requests (surveys) this socket received and had to discard."""
        return self._c("dropped")(self._p())  # type: ignore[attr-defined]


class DiscardsLate:
    """SURVEYOR: responses that arrived after their survey ended."""

    @property
    def discarded_late(self) -> int:
        """Responses discarded because their survey's deadline had passed."""
        return self._c("discarded_late")(self._p())  # type: ignore[attr-defined]


class DropsOverTtl:
    """PAIR v1: messages past the hop limit."""

    @property
    def dropped_over_ttl(self) -> int:
        """Messages dropped because they had travelled more than `max_ttl` hops."""
        return self._c("dropped_over_ttl")(self._p())  # type: ignore[attr-defined]



class WithContexts:
    """REQ, REP, SURVEYOR and RESPONDENT: `nng_ctx_open`, a transaction of this
    socket's own."""

    _CONTEXT_KIND = ""
    _context_class: type

    def context(self):
        """Opens a transaction of its own on this socket.

        The socket's bare `send` and `recv` are one implicit context, as NNG's
        are; this is how a caller gets a second, a tenth, and the parallelism
        they are for. Dropping it is `nng_ctx_close`."""
        out = ffi.new(f"weida_nng_{self._CONTEXT_KIND}_ctx **")
        check(self._c("context")(self._p(), out))  # type: ignore[attr-defined]
        return self._context_class(out[0], self, self._CONTEXT_KIND)  # type: ignore[attr-defined]


class RawBase(EndpointBase):
    """A raw socket: the protocol header is the application's. It takes and
    gives `Message` values (header and body) and names a pipe by its id."""

    _TYPE = "raw"
    _OPEN = "open"

    def __init__(self, context: ContextBase, protocol, options: Optional[SocketOptions] = None) -> None:
        if isinstance(protocol, str):
            if protocol not in PROTOCOLS:
                raise ValueError(f"protocol is one of {sorted(PROTOCOLS)}, not {protocol!r}")
            protocol = PROTOCOLS[protocol]
        elif protocol not in PROTOCOL_NAMES:
            raise ValueError(f"protocol is one of {sorted(PROTOCOLS)}, not {protocol!r}")
        super().__init__(context, options, protocol)

    def _send_message(self, spec, *leading, message: Message) -> Op:
        if not isinstance(message, Message):
            raise TypeError("message is a weida_nng.Message")
        with message._native() as native:
            return Op.start(spec, self._p(), *leading, native)

    def _send_op(self, message: Message) -> Op:
        return self._send_message(_ops.RAW_SEND, message=message)

    def _send_to_op(self, pipe: int, message: Message) -> Op:
        integer("pipe", pipe, 0xFFFFFFFF)
        return self._send_message(_ops.RAW_SEND_TO, pipe, message=message)

    def send_to_all(self, message: Message) -> Broadcast:
        """Sends a copy to every pipe and reports what became of them. Never
        waits."""
        return self._to_all(None, message)

    def send_to_all_excluding(self, pipe: int, message: Message) -> Broadcast:
        """`send_to_all` to every pipe but `pipe`, which is what a forwarder
        wants for a message it just received on it."""
        integer("pipe", pipe, 0xFFFFFFFF)
        return self._to_all(pipe, message)

    def _to_all(self, pipe: Optional[int], message: Message) -> Broadcast:
        if not isinstance(message, Message):
            raise TypeError("message is a weida_nng.Message")
        queued, dropped = ffi.new("size_t *"), ffi.new("size_t *")
        with message._native() as native:
            if pipe is None:
                check(self._c("send_to_all")(self._p(), native, queued, dropped))
            else:
                check(self._c("send_to_all_excluding")(self._p(), pipe, native, queued, dropped))
        return Broadcast(queued[0], dropped[0])


class RawReceives(Receives):
    """A raw receive: the pipe the message came in on, and the message with the
    header the protocol put in front of it, as `(pipe, Message)`."""

    _RECV_PRE = ("uint32_t *",)

    def _finish(self, before, ptr):
        return before[0], Message._take(ptr)


def _device_op(first: RawBase, second: RawBase) -> Op:
    for socket in (first, second):
        if not isinstance(socket, RawBase):
            raise TypeError("device forwards between two RawSocket objects")
    return Op.start(_ops.DEVICE, first._p(), second._p())

