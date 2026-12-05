"""The http protocol library under weida's namespace: `weida.http` is `weida_http`.

Install it with `pip install "weida[http]"`; both packages then share one
native library (`weida-native-full`).
"""

try:
    from weida_http import *  # noqa: F401,F403
except ModuleNotFoundError as error:
    if error.name != "weida_http":
        raise
    raise ImportError(
        'weida.http needs the weida-http package: pip install "weida[http]"'
    ) from error
