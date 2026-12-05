"""`weida`, `weida-native-full` and `weida-http` in one environment: both
packages open the one `libweida_full` (the loader rule, plans/protocol-libraries
README section 1), and use it.

Run by `combine.sh` from a fresh virtualenv that holds only the three wheels.
"""

import asyncio
import os
import sys

import weida
import weida._load
import weida._native
import weida._version
import weida.http
import weida_http
import weida_native_full

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_http.library_path() == full, (weida_http.library_path(), full)
print(f"weida and weida_http both load {full}")

# `weida.http` is the protocol module under weida's namespace.
assert weida.http.Client is weida_http.Client
assert weida.http.Fields is weida_http.Fields

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and an HTTP server answering an HTTP
# client in one process.
assert weida.version() == weida_http.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
assert weida_http.Status.OK.is_success


async def http_on_a_loop() -> None:
    server = weida_http.Server()
    address = await server.bind_tcp("127.0.0.1:0")

    async def serve() -> None:
        async for exchange in server:
            await exchange.respond(200, {"content-type": "text/plain"}, b"hello")

    task = asyncio.ensure_future(serve())
    response = await weida_http.Client().request("GET", f"http://127.0.0.1:{address.port}/")
    assert response.status == 200 and await response.read(100) == b"hello"
    await server.close()
    await task


asyncio.run(http_on_a_loop())
runtime.shutdown(10.0)
print("combination: ok")
