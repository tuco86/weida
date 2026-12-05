"""What the weida-native-full wheel must do, run from a fresh virtualenv that
holds only it: carry the workspace version, and a `libweida_full` that
loads and reports the same version for weida and for mqtt."""

import ctypes
import importlib.metadata
import os
import sys

import weida_native_full

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "shared"))
from pep440 import pep440  # noqa: E402

cargo = os.environ["WEIDA_WORKSPACE_VERSION"]
distribution = importlib.metadata.distribution("weida-native-full")
assert distribution.version == pep440(cargo), (distribution.version, cargo)
assert weida_native_full.__version__ == distribution.version
assert weida_native_full.CARGO_VERSION == cargo

path = weida_native_full.library_path()
assert os.path.isabs(path) and os.path.exists(path), path
library = ctypes.CDLL(path)
for prefix in ("weida", "weida_mqtt"):
    function = getattr(library, prefix + "_version")
    function.restype = ctypes.c_char_p
    assert function().decode() == cargo, (prefix, function())
print(f"weida-native-full {distribution.version}: libweida_full reports {cargo} for weida and mqtt")
