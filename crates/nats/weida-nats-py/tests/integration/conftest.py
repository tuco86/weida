"""The integration tier: loopback sockets, scripted servers (`scripted.py`,
`tls_peer.py`) where a real one could not be made to misbehave, and a real
`nats-server` where one is on PATH (`test_interop.py`).

There is no per-test time limit: a slow run is still a run, and `waits` says on
stderr what a test is still waiting for. The hang guard is the CI job's own
budget.
"""

import pathlib
import sys

import pytest

import scripted

# The throwaway-certificate helper the cffi packages share (crates/py/shared/testing).
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[4] / "py" / "shared" / "testing"))

import tls_material  # noqa: E402
import waits


@pytest.fixture(scope="session")
def certificates(tmp_path_factory):
    """The files of throwaway certificates (`tls_material.make`), or a skip
    where the `openssl` command line is absent."""
    if tls_material.find_openssl() is None:
        pytest.skip("the TLS tests make their certificates with the openssl command line")
    return tls_material.make(tmp_path_factory.mktemp("certificates"), "weida-nats-test-client")


@pytest.fixture
def run():
    """Runs a coroutine to completion, reporting while it takes long.

    `asyncio.run` per test rather than one loop for the file: each test gets a
    fresh loop, and a connection that outlived its loop is a bug this shape
    cannot have.
    """
    return waits.run


@pytest.fixture
def server():
    """A scripted server for one client."""
    running = scripted.Server.start()
    try:
        yield running
    finally:
        running.stop()
