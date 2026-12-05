"""The unit tier: no sockets, no server, no files, no process, no real clock.

A value is built and checked, a library function is called in this process,
an exception is raised from the failure the library recorded. A test that
needs a connection is an integration test (`tests/integration/`).
"""

import pytest
import pytest_socket


@pytest.fixture(autouse=True)
def _no_sockets():
    pytest_socket.disable_socket()
    yield
    pytest_socket.enable_socket()
