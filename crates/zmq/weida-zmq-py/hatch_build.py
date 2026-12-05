"""Build hooks of the `weida-zmq` wheel: the shared cffi hook
(`crates/py/shared/hatch_build_cffi.py`) over `weida-zmq-c`."""

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "py", "shared"))

import hatch_build_cffi  # noqa: E402

CustomMetadataHook, CustomBuildHook = hatch_build_cffi.hooks(
    here=HERE,
    package="weida_zmq",
    crate="weida-zmq-c",
    library="weida_zmq",
)
