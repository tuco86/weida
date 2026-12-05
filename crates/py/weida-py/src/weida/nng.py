"""The nng protocol library under weida's namespace: `weida.nng` is `weida_nng`.

Install it with `pip install "weida[nng]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_nng import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_nng":
        raise
    raise ImportError(
        'weida.nng needs the weida-nng package: pip install "weida[nng]"'
    ) from error
