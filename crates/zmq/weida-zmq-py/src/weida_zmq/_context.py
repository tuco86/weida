"""The context: the reactor, the `inproc://` namespace and the socket ceiling.

Decision 0013 section 4.4 gives the context three constructors, differing only
in where the reactor comes from. Over the C ABI a context always owns its
reactor (`weida_zmq_context_owned`: a C caller has no Tokio runtime to borrow
or to hand over), so:

| Python | What it is |
| --- | --- |
| `Context()` / `Context.owned()` | The context owns a reactor sized by `worker_threads`, and no asyncio loop is involved in driving it. |
| `Context.current()` | The *ambient* reactor of a Rust host. A Python process has none, so this raises `EMTHREAD`, as the previous binding did in every Python process. |
| `Context.sharing(other)` | A second context with its own `inproc://` namespace and its own socket ceiling. It runs on **its own** reactor of `other`'s worker count, not on `other`'s: sharing a reactor between contexts is a later, additive step of the C ABI (plans/protocol-libraries/README.md, rule 5). |

A context object is a handle: `Context` objects are not shared with each
other, and the sockets made from one keep its reactor alive.
"""

from typing import Optional

from weida_zmq._convert import seconds
from weida_zmq._errors import EINVAL, EMTHREAD, check
from weida_zmq._handle import Handle
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Op, Spec
from weida_zmq._options import ContextOptions
from weida_zmq._wait import held

SHUTDOWN = Spec("weida_zmq_context_shutdown_op", "weida_zmq_context_shutdown", ("uint64_t *",))


def _config(options: Optional[ContextOptions], max_sockets, worker_threads, close_budget):
    """The C configuration for these arguments, or `None` for the defaults:
    the option table first, the keyword arguments over it (two spellings of
    the same three numbers, and the one written at the call site wins)."""
    if options is not None and not isinstance(options, ContextOptions):
        raise TypeError("options is a ContextOptions")
    if options is not None:
        if max_sockets is None:
            max_sockets = options.max_sockets
        if close_budget is None:
            close_budget = options.close_budget
    if max_sockets is None and worker_threads is None and close_budget is None:
        return None
    out = ffi.new("weida_zmq_context_config **")
    check(lib.weida_zmq_context_config_new(out))
    config = ffi.gc(out[0], lib.weida_zmq_context_config_drop)
    for name, value, setter in (
        ("max_sockets", max_sockets, lib.weida_zmq_context_config_set_max_sockets),
        ("worker_threads", worker_threads, lib.weida_zmq_context_config_set_worker_threads),
    ):
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise EINVAL(f"{name} must be a non-negative whole number, not {value!r}")
        check(setter(config, value))
    if close_budget is not None:
        budget = seconds("close_budget", close_budget)
        check(lib.weida_zmq_context_config_set_close_budget_ms(config, round(budget * 1000)))
    return config


class ContextBase(Handle):
    """A context that owns its reactor. `Context` of the asyncio surface and
    `sync.Context` are this with the waiting added."""

    def __init__(
        self,
        *,
        options: Optional[ContextOptions] = None,
        max_sockets: Optional[int] = None,
        worker_threads: Optional[int] = None,
        close_budget: Optional[float] = None,
    ) -> None:
        """`close_budget` is `ZMQ_LINGER` as a number of seconds, and it is
        **finite by default** (one second) where libzmq's is infinite: one of
        this library's two deliberate differences from libzmq, readable here
        as `Context().close_budget`. Every value is refused where it is
        given: `max_sockets=0` is `EINVAL`, not a context that holds none."""
        config = _config(options, max_sockets, worker_threads, close_budget)
        out = ffi.new("weida_zmq_context **")
        check(lib.weida_zmq_context_owned(ffi.NULL if config is None else config, out))
        super().__init__(out[0], lib.weida_zmq_context_drop)

    @classmethod
    def owned(cls, **arguments):
        """The same as `Context(...)`, spelled for a reader who wants to see
        which of the three constructors is in use."""
        return cls(**arguments)

    @classmethod
    def current(cls, **_arguments):
        """A context on the **ambient** reactor. A Python process has none,
        so this says so with libzmq's name for it."""
        raise EMTHREAD(
            "there is no ambient reactor in a Python process; a Context owns its own "
            "(use Context() or Context.sharing(other))"
        )

    @classmethod
    def sharing(cls, other: "ContextBase", *, options=None, max_sockets=None, close_budget=None):
        """A second context with its own `inproc://` namespace and its own
        socket ceiling, which is what a process wants when it isolates two
        subsystems from each other's `inproc://` names. It runs on a reactor
        of its own with `other`'s worker threads (see the module
        documentation)."""
        if not isinstance(other, ContextBase):
            raise TypeError("sharing takes the Context to isolate from")
        return cls(
            options=options,
            max_sockets=max_sockets,
            worker_threads=other.worker_threads,
            close_budget=close_budget,
        )

    @property
    def max_sockets(self) -> int:
        """`ZMQ_MAX_SOCKETS`: how many sockets this context may hold at once."""
        return held(lib.weida_zmq_context_max_sockets, self)

    @property
    def worker_threads(self) -> int:
        """The reactor's worker threads, which replace `ZMQ_IO_THREADS`."""
        return held(lib.weida_zmq_context_worker_threads, self)

    @property
    def close_budget(self) -> float:
        """`ZMQ_LINGER` as a finite budget, in seconds."""
        return held(lib.weida_zmq_context_close_budget_ms, self) / 1000

    @property
    def socket_count(self) -> int:
        """Sockets currently open on this context."""
        return held(lib.weida_zmq_context_socket_count, self)

    @property
    def terminated(self) -> bool:
        """Whether `shutdown` has begun."""
        return bool(held(lib.weida_zmq_context_is_terminated, self))

    def _shutdown_op(self) -> Op:
        """`zmq_ctx_term` with a bound: admits no further socket, then waits
        at most `close_budget` for the open ones to be closed. The op is
        started on a clone of the handle, which the C call consumes, so the
        context object stays usable for what still works."""
        clone = ffi.new("weida_zmq_context **")
        check(held(lib.weida_zmq_context_clone, self, clone))
        return Op.start(SHUTDOWN, clone[0])

    def __repr__(self) -> str:
        if self._pointer_closed:
            return f"<weida_zmq.{self._surface()}Context dropped>"
        ending = " terminated" if self.terminated else ""
        return f"<weida_zmq.{self._surface()}Context sockets={self.socket_count} max_sockets={self.max_sockets}{ending}>"

    def _surface(self) -> str:
        return ""
