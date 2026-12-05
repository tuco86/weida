"""`weida_zmq.sync`: ZeroMQ for a Python program with no event loop.

```python
from weida_zmq import sync

context = sync.Context()
server = sync.RepSocket(context)
server.bind("tcp://127.0.0.1:5555")
while True:
    request = server.recv()
    server.send(b"World")
```

It implements nothing: every operation is the one `weida_zmq.asyncio` starts,
waited for by blocking the calling thread instead of awaiting, so REQ's
alternation, the mute actions, the routing table and the timeouts are decided
once, in the library, and the two surfaces cannot disagree. The classes a
caller *passes* are the same objects in both surfaces (`Multipart`,
`SocketOptions`, `ContextOptions`) and so are the ones it gets back (`Sent`,
`Published`, `Discarded`); only the context and the sockets differ, because
only they can: they block where their asyncio counterparts return a coroutine.

The GIL is released while blocked, so one thread waiting in `recv` does not
stop another, and the usual shape of a synchronous ZeroMQ program, one thread
per socket, which is libzmq's own thread rule, is two threads and not one.

# What ends a wait that has no deadline

A `recv()` or a blocking `send()` with no timeout waits for as long as the
peer does. Two things end it, and neither needs the peer:

- **Ctrl-C.** On the main thread the wait is interrupted by the signal, so
  `KeyboardInterrupt` arrives, and the message that had not come stays where
  it was. Any other thread cannot receive a signal.
- **`close()` from another thread.** The thread that is parked gets
  `ENOTSOCK`, which is what a call on a closed socket gets anywhere, and
  `close()` returns once the socket is closed rather than after the next
  message. The parked call looks every `SLICE` seconds, so that is how long
  it takes.
"""

import time
from typing import Callable, Optional

from weida_zmq._context import ContextBase
from weida_zmq._convert import binary, byte_args, c_string, timeout as checked_timeout
from weida_zmq._errors import ENOTSOCK, check, is_busy
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Op, Spec, sliced
from weida_zmq._sockets import SOCKETS, SocketBase, endpoint_text
from weida_zmq._values import Discarded, Multipart, Published, Sent, from_c, to_c

__all__ = ["Context"] + [shape.name for shape in SOCKETS]


class _Blocking:
    """What a socket of this surface does with a C call that may find the
    socket held by an op in flight: call again once it is released."""

    _closed = False

    def _check_open(self) -> None:
        """Ends a wait that `close()` made pointless."""
        if self._closed:
            raise ENOTSOCK("the socket was closed while this call was waiting")

    def _ready(self, call: Callable[[], int]) -> int:
        delay = 0.0
        while True:
            self._check_open()
            rc = call()
            if not is_busy(rc):
                return check(rc)
            time.sleep(delay)
            delay = min(max(delay * 2, 0.0005), 0.01)

    def _start(self, spec: Spec, *args) -> Op:
        out = ffi.new(spec.type + " **")
        self._ready(lambda: spec.start(*args, out))
        return Op(spec, out[0])

    def _take(self, limit: Optional[float]) -> Multipart:
        self._check_open()
        kept = self._kept_message()
        if kept is not None:
            return kept
        out, attempt = self._recv_attempt()
        sliced(attempt, limit, self._check_open)
        return from_c(out[0])


class _Recv:
    def recv(self, *, timeout: Optional[float] = None) -> Multipart:
        """Receives the next message, blocking until one arrives.

        Bounded by `ZMQ_RCVTIMEO`, or by `timeout` seconds when one is given.
        The GIL is released while waiting. Ctrl-C ends the wait on the main
        thread, and `close()` from another thread ends it with `ENOTSOCK`."""
        return self._take(checked_timeout(timeout))

    def recv_nowait(self) -> Multipart:
        """`ZMQ_DONTWAIT`: the message if one is queued, `EAGAIN` if not."""
        self._check_open()
        return self._take_now()


class _Transmit:
    def send(self, message, *, timeout: Optional[float] = None) -> None:
        """Sends a message, blocking until it is queued.

        Bounded by `ZMQ_SNDTIMEO`, or by `timeout` seconds when one is given.
        The GIL is released while waiting. Ctrl-C ends the wait on the main
        thread, and `close()` from another thread ends it with `ENOTSOCK`."""
        limit = checked_timeout(timeout)
        handle = to_c(message)
        op = self._start(self._spec("send"), self._p(), handle)
        op.result(limit, self._check_open)

    def send_nowait(self, message) -> None:
        """`ZMQ_DONTWAIT`: queues the message or reports `EAGAIN`."""
        self._check_open()
        check(self._fn("try_send")(self._p(), to_c(message)))


class _Report:
    def send(self, message) -> Sent:
        """Sends a message and reports what became of it: this socket type
        drops at the high-water mark rather than blocking, and waits only
        where `ZMQ_ROUTER_MANDATORY` says to, a wait that ends as `recv`'s
        does."""
        handle = to_c(message)
        op = self._start(self._spec("send", ("int *",)), self._p(), handle)
        (sent,) = op.result(None, self._check_open)
        return Sent(sent == lib.WEIDA_ZMQ_SENT_QUEUED)


class _ReportNow:
    def send_nowait(self, message) -> Sent:
        """`ZMQ_DONTWAIT`, with the same report. A REP socket has no such
        form: its reply is delivered to the peer that asked or discarded
        because that peer is gone, so it never waits for room."""
        self._check_open()
        sent = ffi.new("int *")
        check(self._fn("try_send")(self._p(), to_c(message), sent))
        return Sent(sent[0] == lib.WEIDA_ZMQ_SENT_QUEUED)


class _Publish:
    def send(self, message) -> Published:
        """Publishes a message to every matching subscriber. A publisher never
        blocks, so there is nothing to bound. An XSUB's `send` is this too:
        what an XSUB sends upstream is a subscription as often as a
        message."""
        handle, out = to_c(message), ffi.new("weida_zmq_published *")
        self._ready(lambda: self._fn(self._publishes_as)(self._p(), handle, out))
        return Published._of(out[0])

    def send_nowait(self, message) -> Published:
        """`send` that reports `EAGAIN` instead of waiting for a send that
        holds the socket."""
        self._check_open()
        out = ffi.new("weida_zmq_published *")
        check(self._fn(self._publishes_as)(self._p(), to_c(message), out))
        return Published._of(out[0])


class _Subscribe:
    def subscribe(self, prefix) -> None:
        """Subscribes to a prefix. An empty prefix matches everything.

        Subscriptions are additive and **not** idempotent: two subscriptions
        to one prefix need two cancellations."""
        data, length = byte_args(binary("prefix", prefix))
        self._ready(lambda: self._fn("subscribe")(self._p(), data, length))

    def unsubscribe(self, prefix) -> None:
        """Cancels one subscription to a prefix."""
        data, length = byte_args(binary("prefix", prefix))
        self._ready(lambda: self._fn("unsubscribe")(self._p(), data, length))


_MIXINS = {
    "recv": _Recv,
    "transmit": _Transmit,
    "report": _Report,
    "report_now": _ReportNow,
    "publish": _Publish,
    "subscribe": _Subscribe,
}


class _Socket(SocketBase, _Blocking):
    """A socket: the endpoint surface every socket type has."""

    _surface = "sync."

    def bind(self, endpoint: str) -> str:
        """Binds an endpoint and returns the one actually bound."""
        op = self._start(self._spec("bind", ("weida_zmq_endpoint **",)), self._p(), c_string("endpoint", endpoint))
        (bound,) = op.result(None, self._check_open)
        return endpoint_text(bound)

    def connect(self, endpoint: str) -> None:
        """Connects an endpoint, dialling behind it."""
        name = c_string("endpoint", endpoint)
        self._ready(lambda: self._fn("connect")(self._p(), name))

    def unbind(self, endpoint: str) -> None:
        """Stops accepting on an endpoint."""
        name = c_string("endpoint", endpoint)
        self._ready(lambda: self._fn("unbind")(self._p(), name))

    def disconnect(self, endpoint: str) -> Discarded:
        """Disconnects an endpoint and reports what its queues held."""
        name, out = c_string("endpoint", endpoint), ffi.new("weida_zmq_discarded *")
        self._ready(lambda: self._fn("disconnect")(self._p(), name, out))
        return Discarded(out.outgoing, out.incoming)

    def last_endpoint(self) -> Optional[str]:
        """`ZMQ_LAST_ENDPOINT`."""
        out = ffi.new("weida_zmq_endpoint **")
        found = self._ready(lambda: self._fn("last_endpoint")(self._p(), out))
        return endpoint_text(out[0]) if found == 1 else None

    def close(self) -> None:
        """`zmq_close`.

        Ends a `recv()` or `send()` that another thread is parked in, which
        raises `ENOTSOCK` there, and returns once the socket is closed."""
        self._closed = True
        while True:
            rc = self._fn("close")(self._p())
            if not is_busy(rc):
                check(rc)
                return
            time.sleep(0.001)


def _build(shape):
    mixins = tuple(_MIXINS[flag] for flag in shape.flags if flag != "split")
    members = {
        "__doc__": shape.doc,
        "__module__": "weida_zmq.sync",
        "__qualname__": shape.name,
        "_stem": shape.stem,
        "_kind": shape.kind,
        "_shape": shape,
        "_publishes_as": shape.publishes_as,
    }
    if "recv" in shape.flags:
        members["_fd_of"] = getattr(lib, f"weida_zmq_{shape.stem}_fd")
    return type(shape.name, mixins + (_Socket,), members)


globals().update({shape.name: _build(shape) for shape in SOCKETS})


class Context(ContextBase):
    """A context that owns its reactor, for a caller with no loop."""

    def shutdown(self) -> int:
        """`zmq_ctx_term`, with a bound: returns how many sockets were still
        open when the close budget ran out."""
        (outstanding,) = self._shutdown_op().result()
        return int(outstanding)

    def _surface(self) -> str:
        return "sync."
