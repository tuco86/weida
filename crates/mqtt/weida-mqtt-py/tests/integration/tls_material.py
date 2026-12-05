"""Throwaway certificates for the TLS tests: a CA, a server certificate for
`localhost` and `127.0.0.1`, and a client certificate, made with the
`openssl` command line into a directory the caller owns.

The package itself has no `cryptography` dependency (decision 0047; the
free-threaded and PyPy runs have none), so the tests do not either.
"""

import pathlib
import subprocess
from typing import Dict

_SERVER_EXTENSIONS = (
    "basicConstraints=CA:FALSE\n"
    "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
    "extendedKeyUsage=serverAuth\n"
)
_CLIENT_EXTENSIONS = "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"


def _run(*command: str, cwd: pathlib.Path) -> None:
    subprocess.run(command, cwd=cwd, check=True, capture_output=True)


def _authority(directory: pathlib.Path, name: str) -> None:
    _run(
        "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", f"{name}.key", "-out", f"{name}.pem", "-days", "30", "-subj", f"/CN=weida test {name}",
        "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign",
        cwd=directory,
    )  # fmt: skip


def _leaf(directory: pathlib.Path, name: str, subject: str, extensions: str, ca: str) -> None:
    (directory / f"{name}.ext").write_text(extensions)
    _run(
        "openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={subject}",
        cwd=directory,
    )  # fmt: skip
    _run(
        "openssl", "x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key",
        "-CAcreateserial", "-out", f"{name}.pem", "-days", "30", "-extfile", f"{name}.ext",
        cwd=directory,
    )  # fmt: skip


def make(directory: pathlib.Path) -> Dict[str, pathlib.Path]:
    """The files of two authorities (`ca`, `other`), a `server` and a `client`
    certificate signed by `ca`, each as `<name>.pem` and `<name>.key`."""
    _authority(directory, "ca")
    _authority(directory, "other")
    _leaf(directory, "server", "localhost", _SERVER_EXTENSIONS, "ca")
    _leaf(directory, "client", "weida-mqtt-test-client", _CLIENT_EXTENSIONS, "ca")
    return {
        path.stem + path.suffix: path
        for path in directory.iterdir()
        if path.suffix in (".pem", ".key")
    }
