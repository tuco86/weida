"""Pipes: what is known of each connection, and the stream of their events.

A pipe is not an object here (the library's `Pipe` is the queue pair a session
drives, and the application names a pipe by its id); what a caller can ask is
`PipeInfo`, a snapshot copied out of the library, and what it can watch is
`PipeEvents`, the stream of the three events a socket tells of its pipes.

`PipeEvents` is the library's pipe-event queue (R3a, R11). A synchronous
callback cannot cross a C ABI, so `AddPre`, the event whose answer decides
whether a connection becomes a pipe, arrives as an item the application
**answers**: `event.accept()` lets the pipe in, `event.reject(cause)` closes the
connection. `AddPost` and `RemPost` are told, not asked. Whoever iterates the
stream answers: a task that awaits a dial or a listen and is also the only one
that could answer deadlocks it until the question's bound rejects the pipe, so
the stream is iterated by its own task (asyncio) or thread (blocking).
"""

import asyncio
import collections
import threading
from typing import Any, Deque, Optional, Tuple

from weida_nng._convert import c_string, millis, text
from weida_nng._errors import AGAIN, Closed, check
from weida_nng._handle import Handle
from weida_nng._native import ffi, lib
from weida_nng._values import PROTOCOL_NAMES, _Value
from weida_nng._wait import SLICE_MS, call_sync, proactor

_ROLES = {lib.WEIDA_NNG_ROLE_DIAL: "dial", lib.WEIDA_NNG_ROLE_LISTEN: "listen"}
_KINDS = {
    lib.WEIDA_NNG_PIPE_EV_ADD_PRE: "add_pre",
    lib.WEIDA_NNG_PIPE_EV_ADD_POST: "add_post",
    lib.WEIDA_NNG_PIPE_EV_REM_POST: "rem_post",
}


class PipeInfo(_Value):
    """What is known of one pipe, copied out of the library when it arrived.

    `id` names the pipe; `role` is `"dial"` or `"listen"`; `peer` is the peer's
    protocol name where the handshake told it; `url` is the endpoint the pipe
    belongs to; `local_addr` and `remote_addr` are the transport's own
    addresses where it has them. `uid` and `gid` are what the kernel said about
    the peer of an `ipc://` pipe at connect time (what an allow-list
    authorizes on) and `pid` the peer process, **an observation, never a basis
    for authorization**; all three are `None` on any other transport. On a
    `tls+tcp://` pipe `tls_verified` says whether the peer presented a
    certificate that validated (`None` on any other transport), and
    `tls_common_name` and `tls_alt_names` are what it carried, **for display,
    not for matching**. No attribute is a sender identity: SP has none."""

    __slots__ = (
        "id",
        "role",
        "peer",
        "url",
        "local_addr",
        "remote_addr",
        "uid",
        "gid",
        "pid",
        "tls_verified",
        "tls_common_name",
        "tls_alt_names",
    )

    def __init__(self, **fields: Any) -> None:
        self._fill(**fields)

    @classmethod
    def _take(cls, ptr) -> "PipeInfo":
        """Copies a pipe info out and drops it."""
        try:
            protocol = ffi.new("int *")
            peer = None
            if lib.weida_nng_pipe_info_peer(ptr, protocol) == 1:
                peer = PROTOCOL_NAMES.get(protocol[0])
            url = None
            endpoint = ffi.new("weida_nng_endpoint **")
            if lib.weida_nng_pipe_info_endpoint(ptr, endpoint) == 0:
                try:
                    url = text(lib.weida_nng_endpoint_url, endpoint[0])
                finally:
                    lib.weida_nng_endpoint_drop(endpoint[0])
            uid, gid, pid = ffi.new("uint32_t *"), ffi.new("uint32_t *"), ffi.new("uint32_t *")
            has_credentials = lib.weida_nng_pipe_info_credentials(ptr, uid, gid) == 1
            has_pid = lib.weida_nng_pipe_info_credentials_pid(ptr, pid) == 1
            verified = ffi.new("int *")
            is_tls = lib.weida_nng_pipe_info_tls_verified(ptr, verified) == 1
            alt_names = tuple(
                text(lib.weida_nng_pipe_info_tls_alt_name, ptr, index) or ""
                for index in range(lib.weida_nng_pipe_info_tls_alt_name_count(ptr))
            )
            return cls(
                id=lib.weida_nng_pipe_info_id(ptr),
                role=_ROLES.get(lib.weida_nng_pipe_info_role(ptr)),
                peer=peer,
                url=url,
                local_addr=text(lib.weida_nng_pipe_info_local_addr, ptr),
                remote_addr=text(lib.weida_nng_pipe_info_remote_addr, ptr),
                uid=uid[0] if has_credentials else None,
                gid=gid[0] if has_credentials else None,
                pid=pid[0] if has_pid else None,
                tls_verified=bool(verified[0]) if is_tls else None,
                tls_common_name=text(lib.weida_nng_pipe_info_tls_common_name, ptr),
                tls_alt_names=alt_names,
            )
        finally:
            lib.weida_nng_pipe_info_drop(ptr)

    def __repr__(self) -> str:
        return f"<weida_nng.PipeInfo id={self.id} role={self.role} url={self.url!r}>"


def pipe_infos(ptr) -> Tuple[PipeInfo, ...]:
    """A snapshot of a socket's pipes in id order, from a `weida_nng_pipe_infos`
    handle, which is dropped."""
    try:
        out = ffi.new("weida_nng_pipe_info **")
        infos = []
        for index in range(lib.weida_nng_pipe_infos_len(ptr)):
            check(lib.weida_nng_pipe_infos_at(ptr, index, out))
            infos.append(PipeInfo._take(out[0]))
        return tuple(infos)
    finally:
        lib.weida_nng_pipe_infos_drop(ptr)


class PipeEvent:
    """One event of a socket's pipes. `kind` is `"add_pre"` (a connection
    wants to become a pipe: **answer it**), `"add_post"` (the pipe is in the
    socket) or `"rem_post"` (it is gone, for a pipe that was admitted); `pipe`
    is its `PipeInfo`.

    An `add_pre` event is answered once, by `accept()` or `reject(cause)`.
    Letting it go unanswered (its last reference dropped, or its queue's bound
    running out) rejects the pipe: a gate that cannot answer fails closed."""

    def __init__(self, kind: str, pipe: PipeInfo, ptr=None) -> None:
        self.kind = kind
        self.pipe = pipe
        self._ptr = None if ptr is None else ffi.gc(ptr, lib.weida_nng_pipe_event_drop)

    @property
    def answered(self) -> bool:
        """Whether this event needs no more answer: not an `add_pre`, or
        answered."""
        return self._ptr is None

    def _answer(self, rc: int) -> None:
        ptr, self._ptr = self._ptr, None
        if ptr is None:
            raise Closed("the event was answered already, or asks no question")
        try:
            check(rc)
        finally:
            ffi.gc(ptr, None)
            lib.weida_nng_pipe_event_drop(ptr)

    def accept(self) -> None:
        """Lets the pipe into the socket. `Closed` where the event was answered
        already or its bound expired."""
        if self._ptr is None:
            raise Closed("the event was answered already, or asks no question")
        self._answer(lib.weida_nng_pipe_event_accept(self._ptr))

    def reject(self, cause: Optional[str] = None) -> None:
        """Closes the connection, telling the peer nothing (SP has no way to say
        more). `cause` becomes the text of the `EPEERAUTH` the failed dial or
        listen reports."""
        if self._ptr is None:
            raise Closed("the event was answered already, or asks no question")
        argument = ffi.NULL if cause is None else ffi.new("char[]", c_string("cause", cause))
        self._answer(lib.weida_nng_pipe_event_reject(self._ptr, argument))

    def __repr__(self) -> str:
        return f"<weida_nng.PipeEvent {self.kind} pipe={self.pipe.id}>"


def decode(ptr) -> PipeEvent:
    """Copies an event handle out. An `add_pre` event keeps its handle, which
    is what answers it; the others are told and are done with."""
    kind = _KINDS.get(lib.weida_nng_pipe_event_kind(ptr))
    info = ffi.new("weida_nng_pipe_info **")
    try:
        check(lib.weida_nng_pipe_event_info(ptr, info))
    except BaseException:
        lib.weida_nng_pipe_event_drop(ptr)
        raise
    pipe = PipeInfo._take(info[0])
    if kind == "add_pre":
        return PipeEvent(kind, pipe, ptr)
    lib.weida_nng_pipe_event_drop(ptr)
    return PipeEvent(kind or "unknown", pipe)


class PipeEventsBase(Handle):
    """The pipe-event queue with the waits both surfaces build on. A take that
    finishes in the instant its waiter is cancelled is kept and handed out
    first by the next call."""

    _fd_of = lib.weida_nng_pipe_queue_fd

    def __init__(self, bound: float, socket: object) -> None:
        out = ffi.new("weida_nng_pipe_queue **")
        check(lib.weida_nng_pipe_queue_new(millis("bound", bound), out))
        super().__init__(out[0], lib.weida_nng_pipe_queue_drop, socket)
        self._kept: Deque[PipeEvent] = collections.deque()
        self._detach = None

    @property
    def dropped(self) -> int:
        """The told events (`add_post`, `rem_post`) not queued because the queue
        held `WEIDA_NNG_PIPE_QUEUE_CAPACITY` of them unread."""
        return lib.weida_nng_pipe_queue_dropped(self._p())

    def close(self) -> None:
        """Removes the gate from its socket, then drops the queue: a queue
        dropped while installed would reject every new pipe."""
        if self._ptr is None:
            return
        detach, self._detach = self._detach, None
        if detach is not None:
            detach()
        self.drop()

    def _attempt(self):
        out = ffi.new("weida_nng_pipe_event **")
        ptr = self._p()
        return out, (lambda ms: lib.weida_nng_pipe_queue_recv(ptr, ms, out))

    def _next(self, timeout: Optional[float]) -> PipeEvent:
        """The next event, blocking for at most `timeout` seconds (`None` waits
        forever). `ETIMEDOUT` when none came."""
        if self._kept:
            return self._kept.popleft()
        out, attempt = self._attempt()
        call_sync(attempt, timeout)
        return decode(out[0])

    async def _next_async(self) -> PipeEvent:
        """`_next` on the running loop, through the queue's descriptor.
        Cancelling it loses nothing."""
        if self._kept:
            return self._kept.popleft()
        out, attempt = self._attempt()
        loop = asyncio.get_running_loop()
        try:
            if proactor(loop):
                await _in_thread(loop, attempt)
            else:
                await self._waiters().wait(attempt)
        except asyncio.CancelledError:
            if self._ptr is None:
                # `close()` ends the waiters of the queue by cancelling them:
                # a stream that was closed under a waiting iteration is over,
                # which is not the cancellation of the task awaiting it.
                raise Closed("the queue was closed") from None
            self._keep_taken(out)
            raise
        except BaseException:
            self._keep_taken(out)
            raise
        return decode(out[0])

    def _keep_taken(self, out) -> None:
        """Keeps an event that was taken in the instant its waiter went away."""
        if out[0] != ffi.NULL:
            self._kept.append(decode(out[0]))


async def _in_thread(loop: asyncio.AbstractEventLoop, attempt) -> None:
    """The wait of a loop that cannot watch a descriptor (the Windows Proactor
    loop): short tries in an executor thread, which a cancel ends within one
    slice. A cancel waits for the thread to end, not for the executor's future
    (which a cancel completes at once), so a take that finished meanwhile is in
    the caller's `out` when it looks."""
    stop = threading.Event()
    ended: "asyncio.Future[None]" = loop.create_future()

    def settle(failure: Optional[BaseException]) -> None:
        if not ended.done():
            if failure is None:
                ended.set_result(None)
            else:
                ended.set_exception(failure)

    def run() -> None:
        failure = None
        try:
            while not stop.is_set():
                rc = attempt(SLICE_MS)
                if rc != AGAIN:
                    check(rc)
                    break
        except BaseException as raised:  # noqa: BLE001 - handed to the awaiting task
            failure = raised
        try:
            loop.call_soon_threadsafe(settle, failure)
        except RuntimeError:
            pass  # the loop closed: nobody is awaiting

    loop.run_in_executor(None, run)
    try:
        await asyncio.shield(ended)
    except asyncio.CancelledError:
        stop.set()
        try:
            await ended
        except Exception:  # noqa: BLE001 - the wait failed as it was cancelled; the cancel wins
            pass
        raise
