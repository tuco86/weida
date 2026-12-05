"""The C library, loaded once: cffi in out-of-line ABI mode.

`_ffi.py` is generated at build time from `_cdef.h` (which cbindgen derives
from `crates/weida-c`), and the library file, `_load.py` and `_version.py` are
put beside it by the build hook; none of them is in the source tree. The
library is `libweida_full` when `weida-native-full` is installed at this
version, else the bundled `libweida` (`_load.py`).
"""

import os

from weida import _load
from weida._ffi import ffi
from weida._version import CARGO_VERSION

lib = _load.load(
    ffi,
    os.path.dirname(os.path.abspath(__file__)),
    "weida",
    "weida",
    CARGO_VERSION,
)

__all__ = ["ffi", "lib"]
