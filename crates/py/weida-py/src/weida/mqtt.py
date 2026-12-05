"""The mqtt protocol library under weida's namespace: `weida.mqtt` is `weida_mqtt`.

Install it with `pip install "weida[mqtt]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_mqtt import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_mqtt":
        raise
    raise ImportError(
        'weida.mqtt needs the weida-mqtt package: pip install "weida[mqtt]"'
    ) from error
