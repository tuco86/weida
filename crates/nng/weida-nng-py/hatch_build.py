"""Build hooks of the `weida-nng` wheel: the shared cffi hook
(`crates/py/shared/hatch_build_cffi.py`) over `weida-nng-c`."""

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "py", "shared"))

import hatch_build_cffi  # noqa: E402

CustomMetadataHook, CustomBuildHook = hatch_build_cffi.hooks(
    here=HERE,
    package="weida_nng",
    crate="weida-nng-c",
    library="weida_nng",
)
