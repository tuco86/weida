"""The C library, loaded once: cffi in out-of-line ABI mode.

`_ffi.py` is generated at build time from `_cdef.h` (which cbindgen derives
from `crates/amqp/weida-amqp-c`), and the library file, `_load.py`, `_wait.py`
and `_version.py` are put beside it by the build hook; none of them is in the
source tree. The library is `libweida_full` when `weida-native-full` is
installed at this version, else the bundled `libweida_amqp` (`_load.py`).
"""

import os

from weida_amqp import _load
from weida_amqp._ffi import ffi
from weida_amqp._version import CARGO_VERSION

_DIR = os.path.dirname(os.path.abspath(__file__))

# The file `lib` was opened from, for a program that wants to know which
# library it shares with `weida` (both load the same file when
# `weida-native-full` is installed).
LIBRARY_PATH = _load.choose(_DIR, "weida_amqp", CARGO_VERSION)

lib = _load.load(ffi, _DIR, "weida_amqp", "weida_amqp", CARGO_VERSION)

__all__ = ["LIBRARY_PATH", "ffi", "lib"]
