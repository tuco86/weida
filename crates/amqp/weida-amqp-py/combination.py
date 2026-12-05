"""`weida`, `weida-native-full` and `weida-amqp` in one environment: both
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
import weida.amqp
import weida_amqp
import weida_native_full

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_amqp.library_path() == full, (weida_amqp.library_path(), full)
print(f"weida and weida_amqp both load {full}")

# `weida.amqp` is the protocol module under weida's namespace.
assert weida.amqp.Message is weida_amqp.Message
assert weida.amqp.connect is weida_amqp.connect

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and an AMQP message in one process.
assert weida.version() == weida_amqp.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
assert weida_amqp.Message(b"x", subject="s").subject == "s"
assert weida_amqp.sync.Link.__name__ == "Link"
runtime.shutdown(10.0)


async def amqp_on_a_loop() -> None:
    try:
        await weida_amqp.connect("127.0.0.1", 1, container_id="combination", handshake_timeout=2.0)
    except weida_amqp.AmqpError as failed:
        assert failed.errno in ("Io", "HandshakeTimeout"), failed.errno
    else:
        raise AssertionError("nothing listens on port 1")


asyncio.run(amqp_on_a_loop())
print("combination: ok")
