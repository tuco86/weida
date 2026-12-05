"""`weida`, `weida-native-full` and `weida-zmq` in one environment: both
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
import weida.zmq
import weida_native_full
import weida_zmq

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_zmq.library_path() == full, (weida_zmq.library_path(), full)
print(f"weida and weida_zmq both load {full}")

# `weida.zmq` is the protocol module under weida's namespace.
assert weida.zmq.Context is weida_zmq.Context
assert weida.zmq.ReqSocket is weida_zmq.ReqSocket

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and a ZeroMQ round trip in one process.
assert weida.version() == weida_zmq.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
runtime.shutdown(10.0)

context = weida_zmq.sync.Context(worker_threads=1)
server = weida_zmq.sync.RepSocket(context)
client = weida_zmq.sync.ReqSocket(context)
client.connect(server.bind("inproc://combination"))
client.send(b"Hello")
assert server.recv() == [b"Hello"]


async def zmq_on_a_loop() -> None:
    asyncio_context = weida_zmq.Context(worker_threads=1)
    rep = weida_zmq.RepSocket(asyncio_context)
    req = weida_zmq.ReqSocket(asyncio_context)
    await req.connect(await rep.bind("inproc://combination-loop"))
    await req.send(b"Hello")
    assert await rep.recv() == [b"Hello"]


asyncio.run(zmq_on_a_loop())
print("combination: ok")
