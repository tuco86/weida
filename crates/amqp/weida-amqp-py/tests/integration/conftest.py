"""The integration tier: loopback sockets, scripted peers where a broker could
not be made to misbehave, and the foreign `fe2o3-amqp` peer where it has been
built (`test_interop.py`).

A test written as `async def` runs on its own event loop (`waits.run`): each
test gets a fresh loop, and a connection that outlived its loop is a bug this
shape cannot have. There is no plugin and no mark for it.

There is no per-test time limit: a slow run is still a run, and `waits` says on
stderr what a test is still waiting for. The hang guard is the CI job's own
budget.
"""

import inspect
import pathlib
import sys

import pytest

# The throwaway-certificate helper the cffi packages share (crates/py/shared/testing).
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[4] / "py" / "shared" / "testing"))

import tls_material  # noqa: E402
import waits


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem):
    """Runs a coroutine test to completion on a fresh loop."""
    if not inspect.iscoroutinefunction(pyfuncitem.obj):
        return None
    names = pyfuncitem._fixtureinfo.argnames
    waits.run(pyfuncitem.obj(**{name: pyfuncitem.funcargs[name] for name in names}))
    return True


@pytest.fixture
def run():
    """Runs a coroutine to completion, reporting while it takes long."""
    return waits.run


@pytest.fixture(scope="session")
def certificates(tmp_path_factory):
    """The files of throwaway certificates (`tls_material.make`), or a skip
    where the `openssl` command line is absent."""
    if tls_material.find_openssl() is None:
        pytest.skip("the TLS tests make their certificates with the openssl command line")
    return tls_material.make(tmp_path_factory.mktemp("certificates"), "weida-amqp-test-client")
