"""Build hooks of the `weida` wheel: the shared cffi hook
(`crates/py/shared/hatch_build_cffi.py`) over `weida-c`, with the extras that
add the protocol packages."""

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "shared"))

import hatch_build_cffi  # noqa: E402

PROTOCOLS = ("mqtt", "amqp", "nats", "nng", "zmq", "http")

EXTRAS = {p: ["weida-native-full", f"weida-{p}"] for p in PROTOCOLS}
EXTRAS["full"] = ["weida-native-full"] + [f"weida-{p}" for p in PROTOCOLS]

CustomMetadataHook, CustomBuildHook = hatch_build_cffi.hooks(
    here=HERE,
    package="weida",
    crate="weida-c",
    library="weida",
    extras=EXTRAS,
)
