"""`zmq_proxy` and `zmq_proxy_steerable`, over the sockets of this package.

The loop itself is the library's: both directions, one message at a time, a
capture socket that gets a copy of every message, and
PAUSE/RESUME/TERMINATE/STATISTICS on a control socket. None of it is written
twice: this module's whole job is to get a Python socket object into
`weida_zmq_proxy`, as the type-erased device end the C library makes of it.
"""

from typing import Tuple

from weida_zmq._errors import check
from weida_zmq._native import ffi, lib
from weida_zmq._ops import Op, Spec
from weida_zmq._sockets import SocketBase
from weida_zmq._values import ProxyStatistics

_STATISTICS = ("weida_zmq_proxy_statistics *",)
PROXY = Spec("weida_zmq_proxy_op", "weida_zmq_proxy", _STATISTICS)
STEERABLE = Spec("weida_zmq_proxy_op", "weida_zmq_proxy_steerable", _STATISTICS)

# The control words, so that a caller sends libzmq's own octets rather than a
# string it guessed.
CONTROL_PAUSE = ffi.string(lib.weida_zmq_steer_command(lib.WEIDA_ZMQ_STEER_PAUSE))
CONTROL_RESUME = ffi.string(lib.weida_zmq_steer_command(lib.WEIDA_ZMQ_STEER_RESUME))
CONTROL_TERMINATE = ffi.string(lib.weida_zmq_steer_command(lib.WEIDA_ZMQ_STEER_TERMINATE))
CONTROL_STATISTICS = ffi.string(lib.weida_zmq_steer_command(lib.WEIDA_ZMQ_STEER_STATISTICS))


def device_of(socket) -> object:
    """A socket of this package as a device end.

    REQ and REP are not device ends: the alternation is the application's to
    drive, so a proxy between them would be driving two state machines nobody
    owns. The library does not implement them as devices and libzmq's own
    devices refuse them too, so the refusal is a `TypeError` at the call
    rather than an `ENOTSUP` at the first message."""
    shape = getattr(type(socket), "_shape", None)
    if not isinstance(socket, SocketBase) or shape is None or not shape.device:
        raise TypeError(
            "a device end is a DealerSocket, RouterSocket, PubSocket, SubSocket, XPubSocket, XSubSocket, "
            "PushSocket, PullSocket or PairSocket; REQ and REP drive an alternation only the application "
            "can drive, so they are not device ends"
        )
    return socket._device()


def start(frontend, backend, capture=None, control=None):
    """Starts the device and returns `(op, ends)`: the op, and the device
    ends it runs over, which must stay alive until it is waited for."""
    front, back = device_of(frontend), device_of(backend)
    capture_end = ffi.NULL if capture is None else device_of(capture)
    out = ffi.new("weida_zmq_proxy_op **")
    if control is None:
        spec, ends = PROXY, (front, back, capture_end)
        check(lib.weida_zmq_proxy(front, back, capture_end, out))
    else:
        control_end = device_of(control)
        spec, ends = STEERABLE, (front, back, capture_end, control_end)
        check(lib.weida_zmq_proxy_steerable(front, back, capture_end, control_end, out))
    return Op(spec, out[0]), ends


def statistics(out: Tuple) -> ProxyStatistics:
    """The counters a device's op wrote."""
    return ProxyStatistics(out[0])
