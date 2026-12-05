"""The unit tier: no sockets, no files, no process, no real clock.

A value is built and checked, a library function is called in this process, an
exception is raised from the failure the library recorded, a request is
refused by the library before it reaches a connection. A test that binds a
port or connects is an integration test (`tests/integration/`).
"""

import pytest
import pytest_socket


@pytest.fixture(autouse=True)
def _no_sockets():
    pytest_socket.disable_socket()
    yield
    pytest_socket.enable_socket()
