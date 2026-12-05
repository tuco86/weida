"""The nats protocol library under weida's namespace: `weida.nats` is `weida_nats`.

Install it with `pip install "weida[nats]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_nats import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_nats":
        raise
    raise ImportError(
        'weida.nats needs the weida-nats package: pip install "weida[nats]"'
    ) from error
