"""`weida`, `weida-native-full` and `weida-nng` in one environment: both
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
import weida.nng
import weida_native_full
import weida_nng

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_nng.library_path() == full, (weida_nng.library_path(), full)
print(f"weida and weida_nng both load {full}")

# `weida.nng` is the protocol module under weida's namespace.
assert weida.nng.SocketOptions is weida_nng.SocketOptions
assert weida.nng.Context is weida_nng.Context

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and an SP exchange in one process.
assert weida.version() == weida_nng.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
context = weida_nng.sync.Context(worker_threads=1)
assert repr(context).startswith("<weida_nng.sync.Context")
runtime.shutdown(10.0)


async def nng_on_a_loop() -> None:
    asyncio_context = weida_nng.Context(worker_threads=1)
    puller = weida_nng.PullSocket(asyncio_context)
    pusher = weida_nng.PushSocket(asyncio_context)
    await pusher.dial(await puller.listen("inproc://combination"))
    await pusher.send(b"over libweida_full")
    assert await puller.recv() == b"over libweida_full"
    await asyncio_context.shutdown()


asyncio.run(nng_on_a_loop())
print("combination: ok")
