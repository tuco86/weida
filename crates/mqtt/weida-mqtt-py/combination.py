"""`weida`, `weida-native-full` and `weida-mqtt` in one environment: both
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
import weida.mqtt
import weida_mqtt
import weida_native_full

assert weida_native_full.CARGO_VERSION == os.environ["WEIDA_WORKSPACE_VERSION"]
full = weida_native_full.library_path()
assert os.path.exists(full), full


def weidas_library() -> str:
    """The file `weida` opened, as its loader chooses it."""
    own_dir = os.path.dirname(os.path.abspath(weida._native.__file__))
    return weida._load.choose(own_dir, "weida", weida._version.CARGO_VERSION)


assert weidas_library() == full, (weidas_library(), full)
assert weida_mqtt.library_path() == full, (weida_mqtt.library_path(), full)
print(f"weida and weida_mqtt both load {full}")

# `weida.mqtt` is the protocol module under weida's namespace.
assert weida.mqtt.Message is weida_mqtt.Message
assert weida.mqtt.Context is weida_mqtt.Context

# The process maps that one file and neither package's own library.
if sys.platform.startswith("linux"):
    with open("/proc/self/maps") as maps:
        mapped = {line.split()[-1] for line in maps if "weida" in line}
    libraries = {os.path.basename(path) for path in mapped if ".so" in path}
    assert libraries == {os.path.basename(full)}, libraries

# And both work over it: a weida runtime and an MQTT context in one process.
assert weida.version() == weida_mqtt.version() == weida_native_full.CARGO_VERSION
runtime = weida.Runtime.owned()
context = weida_mqtt.sync.Context(worker_threads=1)
assert repr(context) == "sync.Context()"
assert weida_mqtt.matches("a/#", "a/b/c")
runtime.shutdown(10.0)


async def mqtt_on_a_loop() -> None:
    asyncio_context = weida_mqtt.Context(worker_threads=1)
    try:
        await asyncio_context.connect("127.0.0.1:1", weida_mqtt.ConnectOptions("combination", connect_timeout=2.0))
    except weida_mqtt.MqttError as failed:
        assert failed.errno in ("Io", "Timeout"), failed.errno
    else:
        raise AssertionError("nothing listens on port 1")


asyncio.run(mqtt_on_a_loop())
print("combination: ok")
