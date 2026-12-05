"""Throwaway certificates for the TLS tests of every cffi package: two
authorities (`ca`, `other`), a server certificate for `localhost` and
`127.0.0.1`, one for `elsewhere.test` only, and a client certificate, all signed
by `ca`, made with the `openssl` command line into a directory the caller owns
(as `crates/js/shared/testing/tls-material.js` does for the JavaScript
packages).

The packages have no `cryptography` dependency (decision 0047; the
free-threaded and PyPy runs have none), so the tests do not either.

The command is `openssl` on PATH or, on Windows, where none is on PATH, the one
Git for Windows ships (its native mingw64 build first, then the MSYS one in
usr), found from `where git` and then %ProgramFiles%\\Git: the Windows runner
has Git, not a separate OpenSSL.

Test code, never copied into a package or a wheel (the hatch hook copies only
`_load.py` and `_wait.py`); a package's `tests/integration/conftest.py` puts
this directory on `sys.path` and imports the module.
"""

import os
import pathlib
import shutil
import subprocess
import sys
from typing import Dict, List, Optional

_SERVER_EXTENSIONS = (
    "basicConstraints=CA:FALSE\n"
    "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
    "extendedKeyUsage=serverAuth\n"
)
_ELSEWHERE_EXTENSIONS = (
    "basicConstraints=CA:FALSE\n"
    "subjectAltName=DNS:elsewhere.test\n"
    "extendedKeyUsage=serverAuth\n"
)
_CLIENT_EXTENSIONS = "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"


def _candidates() -> List[str]:
    found = []
    on_path = shutil.which("openssl")
    if on_path is not None:
        found.append(on_path)
    if sys.platform != "win32":
        return found
    roots = []
    try:
        where = subprocess.run(["where", "git"], capture_output=True, text=True)
    except OSError:
        where = None
    if where is not None and where.returncode == 0:
        # <root>\cmd\git.exe or <root>\bin\git.exe
        for line in where.stdout.splitlines():
            if line.strip():
                roots.append(os.path.dirname(os.path.dirname(line.strip())))
    for variable in ("ProgramW6432", "ProgramFiles", "ProgramFiles(x86)"):
        base = os.environ.get(variable)
        if base:
            roots.append(os.path.join(base, "Git"))
    for root in roots:
        found.append(os.path.join(root, "mingw64", "bin", "openssl.exe"))
        found.append(os.path.join(root, "usr", "bin", "openssl.exe"))
    return found


def find_openssl() -> Optional[str]:
    """The first `openssl` command that runs, or None where there is none."""
    for exe in _candidates():
        try:
            if subprocess.run([exe, "version"], capture_output=True).returncode == 0:
                return exe
        except OSError:
            continue
    return None


def _run(exe: str, *arguments: str, cwd: pathlib.Path) -> None:
    subprocess.run([exe, *arguments], cwd=cwd, check=True, capture_output=True)


def _authority(exe: str, directory: pathlib.Path, name: str) -> None:
    _run(
        exe, "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", f"{name}.key", "-out", f"{name}.pem", "-days", "30", "-subj", f"/CN=weida test {name}",
        "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign",
        cwd=directory,
    )  # fmt: skip


def _leaf(exe: str, directory: pathlib.Path, name: str, subject: str, extensions: str, ca: str) -> None:
    (directory / f"{name}.ext").write_text(extensions)
    _run(
        exe, "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={subject}",
        cwd=directory,
    )  # fmt: skip
    _run(
        exe, "x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key",
        "-CAcreateserial", "-out", f"{name}.pem", "-days", "30", "-extfile", f"{name}.ext",
        cwd=directory,
    )  # fmt: skip


def make(directory: pathlib.Path, client_subject: str) -> Dict[str, pathlib.Path]:
    """The files of two authorities (`ca`, `other`), a `server`, an
    `elsewhere` and a `client` certificate signed by `ca` (the client's subject
    CN is `client_subject`), each as `<name>.pem` and `<name>.key`, keyed by
    file name. Call `find_openssl` first: it is None where nothing can be made."""
    exe = find_openssl()
    if exe is None:
        raise FileNotFoundError("no openssl command line found")
    _authority(exe, directory, "ca")
    _authority(exe, directory, "other")
    _leaf(exe, directory, "server", "localhost", _SERVER_EXTENSIONS, "ca")
    _leaf(exe, directory, "elsewhere", "elsewhere.test", _ELSEWHERE_EXTENSIONS, "ca")
    _leaf(exe, directory, "client", client_subject, _CLIENT_EXTENSIONS, "ca")
    return {
        path.stem + path.suffix: path
        for path in directory.iterdir()
        if path.suffix in (".pem", ".key")
    }
