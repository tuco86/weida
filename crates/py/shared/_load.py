"""Which native library a cffi package loads (plans/protocol-libraries/README.md
section 1, "the loader rule").

One source, copied into every package by the build hook
(`hatch_build_cffi.py`); it imports nothing from the package it sits in.
"""

import os
import sys
from typing import Optional


def _library_file(stem: str) -> str:
    if sys.platform == "win32":
        return stem + ".dll"
    if sys.platform == "darwin":
        return "lib" + stem + ".dylib"
    return "lib" + stem + ".so"


def _full_library(cargo_version: str) -> Optional[str]:
    """The path of `libweida_full` when `weida-native-full` is installed at
    exactly `cargo_version`; `None` when it is absent or of another version
    (which is ignored, not an error)."""
    try:
        import weida_native_full
    except ImportError:
        return None
    if getattr(weida_native_full, "CARGO_VERSION", None) != cargo_version:
        return None
    return weida_native_full.library_path()


def choose(own_dir: str, own_name: str, cargo_version: str) -> str:
    """The library file to open: the shared full library when it matches this
    package's version, else `own_name` in `own_dir` (the bundled one, named
    by its cargo library stem, e.g. `weida` or `weida_mqtt`)."""
    full = _full_library(cargo_version)
    if full is not None:
        return full
    return os.path.join(own_dir, _library_file(own_name))


def load(ffi, own_dir: str, own_name: str, prefix: str, cargo_version: str):
    """Opens the library `choose` names with `ffi` and checks that its
    `<prefix>_version()` is `cargo_version`. cffi's `dlopen` of one path from
    several `FFI` objects shares one loaded library, so `weida` and
    `weida_mqtt` over `libweida_full` use the same one."""
    path = choose(own_dir, own_name, cargo_version)
    lib = ffi.dlopen(path)
    found = ffi.string(getattr(lib, prefix + "_version")()).decode()
    if found != cargo_version:
        raise ImportError(
            f"{path} reports version {found} but this package is version "
            f"{cargo_version}; install matching versions of the weida packages"
        )
    return lib
