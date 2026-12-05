"""Which native library the loader opens (`crates/py/shared/_load.py`, copied
into the package by the build hook), over fake modules and a fake `ffi`."""

import os
import sys
import types

import pytest

from weida import _load, _native, _version

OWN_DIR = os.path.join(os.sep, "pkg")
FULL = os.path.join(os.sep, "site", "weida_native_full", "libfull")
VERSION = "0.1.0-alpha.7"


class FakeFfi:
    """`dlopen` hands back a library whose `weida_version()` is `reports`."""

    def __init__(self, reports):
        self.reports = reports
        self.opened = []

    def dlopen(self, path):
        self.opened.append(path)
        return types.SimpleNamespace(weida_version=lambda: self.reports)

    @staticmethod
    def string(value):
        return value.encode()


def native_full(monkeypatch, version):
    module = types.ModuleType("weida_native_full")
    module.CARGO_VERSION = version
    module.library_path = lambda: FULL
    monkeypatch.setitem(sys.modules, "weida_native_full", module)


def absent(monkeypatch):
    # `None` in sys.modules makes the import raise ImportError.
    monkeypatch.setitem(sys.modules, "weida_native_full", None)


def bundled(name="weida"):
    return os.path.join(OWN_DIR, _load._library_file(name))


def test_bundled_library_when_the_full_package_is_absent(monkeypatch):
    absent(monkeypatch)
    assert _load.choose(OWN_DIR, "weida", VERSION) == bundled()


def test_full_library_at_the_same_version(monkeypatch):
    native_full(monkeypatch, VERSION)
    assert _load.choose(OWN_DIR, "weida", VERSION) == FULL


def test_full_package_of_another_version_is_ignored(monkeypatch):
    native_full(monkeypatch, "0.1.0-alpha.6")
    assert _load.choose(OWN_DIR, "weida", VERSION) == bundled()


def test_load_opens_the_chosen_library(monkeypatch):
    native_full(monkeypatch, VERSION)
    ffi = FakeFfi(VERSION)
    lib = _load.load(ffi, OWN_DIR, "weida", "weida", VERSION)
    assert ffi.opened == [FULL]
    assert lib.weida_version() == VERSION


def test_load_refuses_a_library_of_another_version(monkeypatch):
    absent(monkeypatch)
    ffi = FakeFfi("0.1.0-alpha.6")
    with pytest.raises(ImportError) as refused:
        _load.load(ffi, OWN_DIR, "weida", "weida", VERSION)
    assert "0.1.0-alpha.6" in str(refused.value)
    assert VERSION in str(refused.value)


def test_load_refuses_a_full_library_of_another_version(monkeypatch):
    native_full(monkeypatch, VERSION)
    with pytest.raises(ImportError):
        _load.load(FakeFfi("0.1.0-alpha.6"), OWN_DIR, "weida", "weida", VERSION)


def test_this_process_follows_the_rule():
    """The library `import weida` opened is the full one exactly when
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
    chosen = _load.choose(own_dir, "weida", _version.CARGO_VERSION)
    assert chosen == (expected or os.path.join(own_dir, _load._library_file("weida")))
    assert os.path.exists(chosen)


@pytest.mark.parametrize("protocol", ["mqtt", "amqp", "nats", "nng", "zmq", "http"])
def test_protocol_module_names_the_extra_when_the_package_is_missing(monkeypatch, protocol):
    import importlib

    monkeypatch.setitem(sys.modules, f"weida_{protocol}", None)
    monkeypatch.delitem(sys.modules, f"weida.{protocol}", raising=False)
    with pytest.raises(ImportError, match=rf"weida\[{protocol}\]"):
        importlib.import_module(f"weida.{protocol}")
