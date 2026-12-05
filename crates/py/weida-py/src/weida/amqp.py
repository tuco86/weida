"""The amqp protocol library under weida's namespace: `weida.amqp` is `weida_amqp`.

Install it with `pip install "weida[amqp]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_amqp import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_amqp":
        raise
    raise ImportError(
        'weida.amqp needs the weida-amqp package: pip install "weida[amqp]"'
    ) from error
