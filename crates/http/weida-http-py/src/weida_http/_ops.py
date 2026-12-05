"""Ops (R3b): the start function of an operation returns an op, and the op
is waited for once, blocking or on the running event loop, then dropped.

An operation is named once, by the stem its C op functions share
(`weida_http_<stem>_op_wait`, `_op_fd`, `_op_drop`), its start function and
the C types its wait writes.
"""

from typing import Callable, Optional, Tuple

from weida_http._errors import check
from weida_http._native import ffi, lib
from weida_http._wait import Waiters, call_async, call_sync


class Spec:
    """The C functions of one kind of op and the types its wait writes."""

    def __init__(self, stem: str, start: str, outs: Tuple[str, ...] = ()) -> None:
        self.type = f"weida_http_{stem}_op"
        self.start = getattr(lib, f"weida_http_{start}")
        self.wait = getattr(lib, f"{self.type}_wait")
        self.fd = getattr(lib, f"{self.type}_fd")
        self.drop = getattr(lib, f"{self.type}_drop")
        self.outs = outs


REQUEST = Spec("client_request", "client_request", ("weida_http_response **",))
OPEN = Spec("client_open", "client_open", ("weida_http_open_request **",))
OPEN_WRITE = Spec("open_request_write", "open_request_write")
OPEN_FINISH = Spec("open_request_finish", "open_request_finish", ("weida_http_response **",))
OPEN_FINISH_TRAILERS = Spec("open_request_finish", "open_request_finish_with_trailers", ("weida_http_response **",))
COLLECT = Spec("body_reader_collect", "body_reader_collect", ("weida_http_chunk **",))
BIND_TCP = Spec("server_bind_tcp", "server_bind_tcp", ("uint16_t *", "weida_http_text **"))
BIND_TLS = Spec("server_bind_tls", "server_bind_tls", ("uint16_t *", "weida_http_text **"))
BIND_QUIC = Spec("server_bind_quic", "server_bind_quic", ("uint16_t *", "weida_http_text **"))
CLOSE = Spec("server_close", "server_close")
RESPOND = Spec("responder_respond", "responder_respond", ("weida_http_body_writer **",))
RESPOND_BYTES = Spec("responder_respond_bytes", "responder_respond_bytes")
WRITE = Spec("body_writer_write", "body_writer_write")
FINISH = Spec("body_writer_finish", "body_writer_finish")
FINISH_TRAILERS = Spec("body_writer_finish", "body_writer_finish_with_trailers")


class Op:
    """One started op. Its result is taken once, by `result` or
    `result_async`, which drop the op; dropping an op that did not finish
    aborts it."""

    def __init__(self, spec: Spec, ptr) -> None:
        self._spec = spec
        self._ptr = ptr
        self._held: object = None

    @classmethod
    def start(cls, spec: Spec, *args) -> "Op":
        """Calls `spec`'s start function, which takes the op's out-parameter
        last."""
        out = ffi.new(spec.type + " **")
        check(spec.start(*args, out))
        return cls(spec, out[0])

    def hold(self, thing: object) -> None:
        """Keeps `thing` alive as long as the op: what the op was started
        from and must not outlive (a responder)."""
        self._held = thing

    def _attempt(self) -> Tuple[Callable[[int], int], tuple]:
        outs = tuple(ffi.new(ctype) for ctype in self._spec.outs)
        wait, ptr = self._spec.wait, self._ptr
        return (lambda ms: wait(ptr, ms, *outs)), outs

    def result(self, timeout: Optional[float] = None) -> tuple:
        """Blocks until the op finished and returns what its wait wrote, one
        value per out-parameter. `timeout` (seconds) raises `Timeout` and
        aborts the op when it ran out. Ctrl-C ends the wait."""
        attempt, outs = self._attempt()
        try:
            call_sync(attempt, timeout)
            return tuple(out[0] for out in outs)
        finally:
            self._drop()

    async def result_async(self) -> tuple:
        """`result` on the running loop, through the op's descriptor.
        Cancelling it drops the op."""
        attempt, outs = self._attempt()
        waiters = Waiters(self._fd)
        try:
            await call_async(waiters, attempt, self._drop)
            return tuple(out[0] for out in outs)
        finally:
            waiters.close()
            self._drop()

    def _fd(self) -> int:
        out = ffi.new("int64_t *")
        check(self._spec.fd(self._ptr, out))
        return out[0]

    def _drop(self) -> None:
        ptr, self._ptr = self._ptr, None
        if ptr is not None:
            self._spec.drop(ptr)
