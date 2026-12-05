"""Which native library this package opened. The loader itself
(`crates/py/shared/_load.py`) is tested in `weida-py`; this is what this
package adds: its own name, and the version it refuses a library of."""

import os

import weida_nats
from weida_nats import _load, _native, _version


def test_this_process_follows_the_rule():
    """The library `import weida_nats` opened is the full one exactly when
    `weida-native-full` is installed at this package's version, whichever
    way the environment was set up."""
    try:
        import weida_native_full
    except ImportError:
        expected = None
    else:
        same = weida_native_full.CARGO_VERSION == _version.CARGO_VERSION
        expected = weida_native_full.library_path() if same else None
    own_dir = os.path.dirname(os.path.abspath(_native.__file__))
    chosen = weida_nats.library_path()
    assert chosen == (expected or os.path.join(own_dir, _load._library_file("weida_nats")))
    assert os.path.exists(chosen)


def test_the_library_is_of_this_packages_version():
    assert weida_nats.version() == _version.CARGO_VERSION


def test_the_package_version_is_pep_440():
    assert weida_nats.__version__ == _version.__version__
    assert "-" not in weida_nats.__version__
