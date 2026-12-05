"""The unit tier: no sockets, no peer, no files, no process, no real clock.

A value is built and checked, a library function is called in this process, an
exception is raised from the failure the library recorded. A test that needs a
socket of this package, even an `inproc://` one, is an integration test
(`tests/integration/`): it runs the library's reactor.
"""

import pytest
import pytest_socket


@pytest.fixture(autouse=True)
def _no_sockets():
    pytest_socket.disable_socket()
    yield
    pytest_socket.enable_socket()
