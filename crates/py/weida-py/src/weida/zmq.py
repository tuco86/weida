"""The zmq protocol library under weida's namespace: `weida.zmq` is `weida_zmq`.

Install it with `pip install "weida[zmq]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_zmq import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_zmq":
        raise
    raise ImportError(
        'weida.zmq needs the weida-zmq package: pip install "weida[zmq]"'
    ) from error
