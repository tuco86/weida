"""Build hooks of the `weida-native-full` wheel: the shared hook over
`weida-full-c`, which bundles `libweida_full` and no cffi module."""

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "shared"))

import hatch_build_cffi  # noqa: E402

CustomMetadataHook, CustomBuildHook = hatch_build_cffi.hooks(
    here=HERE,
    package="weida_native_full",
    crate="weida-full-c",
    library="weida_full",
    shared=(),
)
