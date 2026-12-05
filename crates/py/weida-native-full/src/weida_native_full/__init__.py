"""The native library the weida packages share: `libweida_full`, weida and
every protocol in one file. No Python code but the path to it; the loader of
each package (`_load.py`) opens it when this distribution is installed at the
package's own version."""

import os
import sys

from ._version import CARGO_VERSION, __version__

__all__ = ["CARGO_VERSION", "__version__", "library_path"]


def _library_file() -> str:
    if sys.platform == "win32":
        return "weida_full.dll"
    if sys.platform == "darwin":
        return "libweida_full.dylib"
    return "libweida_full.so"


def library_path() -> str:
    """The absolute path of `libweida_full` inside this package."""
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), _library_file())
