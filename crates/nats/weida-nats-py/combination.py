"""`weida`, `weida-native-full` and `weida-nats` in one environment: both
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
import weida.nats
import weida_nats
import weida_native_full

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_nats.library_path() == full, (weida_nats.library_path(), full)
print(f"weida and weida_nats both load {full}")

# `weida.nats` is the protocol module under weida's namespace.
assert weida.nats.Message is weida_nats.Message
assert weida.nats.Connection is weida_nats.Connection

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and a NATS matcher in one process.
assert weida.version() == weida_nats.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
assert weida_nats.matches("orders.>", "orders.eu.created")
runtime.shutdown(10.0)


async def nats_on_a_loop() -> None:
    try:
        await weida_nats.connect("127.0.0.1", 1, handshake_timeout=2.0)
    except weida_nats.NatsError as failed:
        assert failed.errno in ("Io", "HandshakeTimeout"), failed.errno
    else:
        raise AssertionError("nothing listens on port 1")


asyncio.run(nats_on_a_loop())
print("combination: ok")
