"""Enhanced authentication (4.12): the server's AUTH rounds, answered by the
caller's `authenticator`.

The Rust library calls an `Authenticator` synchronously from its connection
loop; a C ABI takes no callback, so the rounds arrive as a request queue
(docs/c/mqtt.md, "The authentication queue"). The queue must be served
*while the operation that needs it is awaited*: a connect that only waits on
its own descriptor deadlocks until the queue's bound refuses the request. This
module is that serving, for both surfaces:

- blocking: one `weida_mqtt_poll` on the op's descriptor and the queue's, the
  handler running on the calling thread;
- asyncio: the queue's descriptor on the loop beside the op's, one task per
  request, so a coroutine handler can await.

An **authenticator** is a callable taking an `AuthRequest` (on the asyncio
surface it may be a coroutine function). It answers by returning the bytes to
send, which for a `"finish"` request (the server's final data, to verify) is
`b""` to accept; by calling `request.respond(data)` itself; or by refusing
with `request.refuse()`, by returning `None`, or by raising: the connect then
fails with `AuthenticationFailed`, chained to the exception the handler
raised.
"""

import asyncio
import functools
import inspect
from typing import Any, Awaitable, Callable, Optional, Set, Union

from weida_mqtt._convert import binary, byte_args, raw
from weida_mqtt._errors import AGAIN, INTERRUPTED, MqttError, check, error
from weida_mqtt._handle import Handle
from weida_mqtt._native import ffi, lib
from weida_mqtt._wait import SLICE_MS, WINDOWS, held, proactor, run_in_thread, run_signal_handlers
from weida_mqtt._wait import call_async as _call_async

# How long a request waits for its answer before the library refuses it. The
# connect itself is bounded by `connect_timeout`, which ends the exchange
# first unless it was raised.
BOUND_MS = 30_000


class AuthRequest:
    """One AUTH round the server asked the client to answer.

    `kind` is `"challenge"` (the server continues the exchange; the answer
    becomes the client's Authentication Data) or `"finish"` (the server's
    final data, which the client verifies: any answer accepts the server,
    `refuse()` refuses it). `data` is the server's Authentication Data, or
    `None` when it sent none: the first request of a re-authentication is a
    `"challenge"` with `data` `None`, because the client speaks first, and its
    answer is the client's initial Authentication Data.
    """

    def __init__(self, ptr) -> None:
        self._ptr = ffi.gc(ptr, lib.weida_mqtt_auth_request_drop)
        self._answered = False

    @property
    def kind(self) -> str:
        if lib.weida_mqtt_auth_request_kind(self._ptr) == lib.WEIDA_MQTT_AUTH_CHALLENGE:
            return "challenge"
        return "finish"

    @property
    def data(self) -> Optional[bytes]:
        return raw(lib.weida_mqtt_auth_request_data, self._ptr)

    def respond(self, data=b"") -> None:
        """Answers, once. Raises `Closed` where the request was already
        answered or its bound expired."""
        pointer, length = byte_args(binary("data", data))
        check(lib.weida_mqtt_auth_request_answer(self._ptr, pointer, length))
        self._answered = True

    def refuse(self) -> None:
        """Refuses: the connect (or the re-authentication) fails with
        `AuthenticationFailed`."""
        check(lib.weida_mqtt_auth_request_refuse(self._ptr))
        self._answered = True

    def __repr__(self) -> str:
        return f"AuthRequest({self.kind})"


Authenticator = Callable[[AuthRequest], Union[None, bytes, Awaitable[Optional[bytes]]]]


class Serving:
    """The queue of one connection and the handler that answers it. A queue
    serves its connection for as long as the connection lives, because
    `reauthenticate` asks it again, so a `Client` keeps its `Serving`."""

    def __init__(self, authenticator: Authenticator) -> None:
        if not callable(authenticator):
            raise TypeError("authenticator is a callable taking an AuthRequest")
        out = ffi.new("weida_mqtt_auth_queue **")
        check(lib.weida_mqtt_auth_queue_new(BOUND_MS, out))
        self._queue = Handle(out[0], lib.weida_mqtt_auth_queue_drop)
        self._authenticator = authenticator
        # The exception the authenticator raised, which the failed connect is
        # chained to.
        self.failure: Optional[BaseException] = None
        # The loop a blocking wait in an executor thread hands coroutines to.
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    @property
    def queue(self) -> Handle:
        """The queue's handle, for the connect that takes it (`held`)."""
        return self._queue

    def fileno(self) -> int:
        out = ffi.new("int64_t *")
        check(held(lib.weida_mqtt_auth_queue_fd, self._queue, out))
        return out[0]

    def _take(self) -> Optional[AuthRequest]:
        """The next request, or `None` when none is waiting."""
        out = ffi.new("weida_mqtt_auth_request **")
        rc = held(lib.weida_mqtt_auth_queue_recv, self._queue, 0, out)
        if rc == AGAIN:
            return None
        check(rc)
        return AuthRequest(out[0])

    def _conclude(self, request: AuthRequest, result: Any) -> None:
        """Answers a request the handler returned `result` for, unless the
        handler answered it itself."""
        if request._answered:
            return
        if isinstance(result, (bytes, bytearray, memoryview)):
            request.respond(result)
        else:
            request.refuse()

    def _failed(self, request: AuthRequest, raised: BaseException) -> None:
        self.failure = raised
        if not request._answered:
            request.refuse()

    def _serve(self, request: AuthRequest) -> None:
        """Blocking: runs the handler on this thread."""
        try:
            result = self._authenticator(request)
            if inspect.isawaitable(result):
                if self._loop is None:
                    if inspect.iscoroutine(result):
                        result.close()
                    raise TypeError("an asynchronous authenticator needs weida_mqtt.asyncio")
                result = asyncio.run_coroutine_threadsafe(_await(result), self._loop).result()
            self._conclude(request, result)
        except Exception as raised:  # noqa: BLE001 - the connect fails, chained to it
            self._failed(request, raised)

    async def _serve_async(self, request: AuthRequest) -> None:
        """On the loop: awaits a coroutine handler."""
        try:
            result = self._authenticator(request)
            if inspect.isawaitable(result):
                result = await result
            self._conclude(request, result)
        except Exception as raised:  # noqa: BLE001 - the connect fails, chained to it
            self._failed(request, raised)

    def _chained(self, failed: MqttError) -> MqttError:
        if self.failure is not None:
            failed.__cause__ = self.failure
        return failed

    def call_sync(self, attempt: Callable[[int], int], fd_of: Callable[[], int]) -> int:
        """`_wait.call_sync` of `attempt` that serves the queue meanwhile."""
        items = ffi.new("weida_mqtt_poll_item[2]")
        for item, fd in ((items[0], fd_of()), (items[1], self.fileno())):
            item.fd = fd
            item.events = lib.WEIDA_MQTT_POLLIN
        while True:
            while (request := self._take()) is not None:
                self._serve(request)
            rc = attempt(0)
            if rc != AGAIN:
                if rc < 0:
                    raise self._chained(error(rc))
                return rc
            polled = lib.weida_mqtt_poll(items, 2, SLICE_MS if WINDOWS else -1)
            if polled == INTERRUPTED:
                run_signal_handlers()
                continue
            check(polled)

    async def call_async(
        self,
        waiters,
        attempt: Callable[[int], int],
        on_cancel: Callable[[], None],
        fd_of: Callable[[], int],
    ) -> int:
        """`_wait.call_async` of `attempt` that serves the queue meanwhile."""
        loop = asyncio.get_running_loop()
        if proactor(loop):
            # The loop cannot watch a descriptor: the blocking wait runs in a
            # thread of its own and hands coroutines back to the loop.
            self._loop = loop
            try:
                return await run_in_thread(functools.partial(self.call_sync, attempt, fd_of))
            except asyncio.CancelledError:
                on_cancel()
                raise
            finally:
                self._loop = None
        tasks: Set["asyncio.Task[None]"] = set()

        def readable() -> None:
            while (request := self._take()) is not None:
                task = loop.create_task(self._serve_async(request))
                tasks.add(task)
                task.add_done_callback(tasks.discard)

        fd = self.fileno()
        loop.add_reader(fd, readable)
        try:
            return await _call_async(waiters, attempt, on_cancel)
        except MqttError as failed:
            raise self._chained(failed)
        finally:
            loop.remove_reader(fd)
            for task in tasks:
                task.cancel()


async def _await(awaitable: Awaitable[Any]) -> Any:
    return await awaitable
