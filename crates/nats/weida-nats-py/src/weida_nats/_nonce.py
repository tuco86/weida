"""Nonce signing: the server's nonce, answered by the caller's `signer`.

The Rust library calls a `Signer` synchronously on the handshake; a C ABI takes
no callback, so the request arrives as a queue (docs/c/nats.md, "The nonce
queue"). The queue must be served *while the connect that needs it is
awaited*: a connect that only waits on its own descriptor deadlocks until the
queue's bound refuses the request. This module is that serving, for both
surfaces:

- blocking: one `weida_nats_poll` on the op's descriptor and the queue's, the
  signer running on the calling thread;
- asyncio: the queue's descriptor on the loop beside the op's, one task per
  request, so a coroutine function can be a signer.

A **signer** is a callable taking the server's nonce as `bytes`, unchanged (on
the asyncio surface it may be a coroutine function). The signing is the
caller's: an NKey signature is Ed25519 over the nonce with the user's seed, and
a messaging library that held a private key and chose an algorithm would be
making the application's security decision for it. It answers with the
base64url signature as `str`, or a `(signature, public_key)` pair, which is
what an NKey `CONNECT` needs since it carries the public key the server
verifies against. An exception, or an answer of any other shape, refuses the
request: the connect fails with `Signature`, chained to what the signer raised.
"""

import asyncio
import functools
import inspect
from typing import Any, Awaitable, Callable, Optional, Set, Tuple, Union

from weida_nats._convert import c_string, raw
from weida_nats._errors import AGAIN, INTERRUPTED, NatsError, check, error
from weida_nats._handle import Handle
from weida_nats._native import ffi, lib
from weida_nats._wait import SLICE_MS, WINDOWS, held, proactor, run_in_thread, run_signal_handlers
from weida_nats._wait import call_async as _call_async

# How long a request waits for its answer before the library refuses it. The
# connect itself is bounded by `handshake_timeout`, which ends the exchange
# first unless it was raised.
BOUND_MS = 30_000

Answer = Union[str, Tuple[str, str]]
Signer = Callable[[bytes], Union[Answer, Awaitable[Answer]]]


def _answer_of(result: Any) -> Tuple[str, Optional[str]]:
    """`(signature, public_key)` of what a signer returned, or a `TypeError`."""
    if isinstance(result, str):
        return result, None
    if (
        isinstance(result, tuple)
        and len(result) == 2
        and isinstance(result[0], str)
        and isinstance(result[1], str)
    ):
        return result[0], result[1]
    raise TypeError(
        "a signer returns the base64url signature as str, or a (signature, public_key) "
        f"pair; it returned {result!r}"
    )


class Serving:
    """The queue of one connect and the signer that answers it."""

    def __init__(self, signer: Signer) -> None:
        if not callable(signer):
            raise TypeError("a signer is called with the server's nonce as bytes, so it must be callable")
        out = ffi.new("weida_nats_nonce_queue **")
        check(lib.weida_nats_nonce_queue_new(BOUND_MS, out))
        self._queue = Handle(out[0], lib.weida_nats_nonce_queue_drop)
        self._signer = signer
        # What the signer raised or returned wrongly, which the failed connect
        # is chained to.
        self.failure: Optional[BaseException] = None
        # The loop a blocking wait in an executor thread hands coroutines to.
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    @property
    def queue(self) -> Handle:
        """The queue's handle, for the connect that takes it (`held`)."""
        return self._queue

    def drop(self) -> None:
        """Releases the queue: what still waits on it is refused."""
        self._queue.drop()

    def fileno(self) -> int:
        out = ffi.new("int64_t *")
        check(held(lib.weida_nats_nonce_queue_fd, self._queue, out))
        return out[0]

    def _take(self):
        """The next request, or `None` when none is waiting."""
        out = ffi.new("weida_nats_nonce_request **")
        rc = held(lib.weida_nats_nonce_queue_recv, self._queue, 0, out)
        if rc == AGAIN:
            return None
        check(rc)
        return ffi.gc(out[0], lib.weida_nats_nonce_request_drop)

    def _conclude(self, request, result: Any) -> None:
        signature, public_key = _answer_of(result)
        key = ffi.NULL if public_key is None else c_string("public_key", public_key)
        check(lib.weida_nats_nonce_request_answer(request, c_string("signature", signature), key))

    def _failed(self, request, raised: BaseException) -> None:
        self.failure = raised
        lib.weida_nats_nonce_request_refuse(request)

    def _serve(self, request) -> None:
        """Blocking: runs the signer on this thread."""
        try:
            result = self._signer(raw(lib.weida_nats_nonce_request_nonce, request) or b"")
            if inspect.isawaitable(result):
                if self._loop is None:
                    if inspect.iscoroutine(result):
                        result.close()
                    raise TypeError("an asynchronous signer needs weida_nats.connect, not weida_nats.sync")
                result = asyncio.run_coroutine_threadsafe(_await(result), self._loop).result()
            self._conclude(request, result)
        except Exception as raised:  # noqa: BLE001 - the connect fails, chained to it
            self._failed(request, raised)

    async def _serve_async(self, request) -> None:
        """On the loop: awaits a coroutine signer."""
        try:
            result = self._signer(raw(lib.weida_nats_nonce_request_nonce, request) or b"")
            if inspect.isawaitable(result):
                result = await result
            self._conclude(request, result)
        except Exception as raised:  # noqa: BLE001 - the connect fails, chained to it
            self._failed(request, raised)

    def _chained(self, failed: NatsError) -> NatsError:
        if self.failure is not None:
            failed.__cause__ = self.failure
        return failed

    def call_sync(self, attempt: Callable[[int], int], fd_of: Callable[[], int]) -> int:
        """`_wait.call_sync` of `attempt` that serves the queue meanwhile."""
        items = ffi.new("weida_nats_poll_item[2]")
        for item, fd in ((items[0], fd_of()), (items[1], self.fileno())):
            item.fd = fd
            item.events = lib.WEIDA_NATS_POLLIN
        while True:
            while (request := self._take()) is not None:
                self._serve(request)
            rc = attempt(0)
            if rc != AGAIN:
                if rc < 0:
                    raise self._chained(error(rc))
                return rc
            polled = lib.weida_nats_poll(items, 2, SLICE_MS if WINDOWS else -1)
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
        except NatsError as failed:
            raise self._chained(failed)
        finally:
            loop.remove_reader(fd)
            for task in tasks:
                task.cancel()


async def _await(awaitable: Awaitable[Any]) -> Any:
    return await awaitable
