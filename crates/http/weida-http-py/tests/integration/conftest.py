"""The integration tier: loopback sockets. The package's own client against
its own server (HTTP/1.1, HTTP/2 over TLS, HTTP/3), and scripted peers where
a well-behaved server could not be made to misbehave.

There is no per-test time limit: a slow run is still a run, and `waits` says
on stderr what a test is still waiting for. The hang guard is the CI job's
own budget.
"""

import shutil

import pytest

import tls_material
import waits


@pytest.fixture(scope="session")
def certificates(tmp_path_factory):
    """The files of throwaway certificates (`tls_material.make`), or a skip
    where the `openssl` command line is absent."""
    if shutil.which("openssl") is None:
        pytest.skip("the TLS tests make their certificates with the openssl command line")
    return tls_material.make(tmp_path_factory.mktemp("certificates"))


@pytest.fixture
def run():
    """Runs a coroutine to completion, reporting while it takes long.

    `asyncio.run` per test rather than one loop for the file: each test gets a
    fresh loop, and a context that outlived its loop is a bug this shape
    cannot have.
    """
    return waits.run
