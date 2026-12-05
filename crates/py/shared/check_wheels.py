"""The CI's check of a directory of built wheels (build.sh, python_check).

    check_wheels.py <directory> <platform tag pattern> <distribution>...

Each distribution (its wheel file name stem: `weida`, `weida_native_full`,
`weida_mqtt`, ...) has exactly one wheel in the directory, named for the
workspace version in PEP 440 spelling (`pep440.py`, the one implementation) and
`py3-none-<platform>`, with exactly one native library inside, and the copies
of `_load.py` and `_wait.py` in it are byte for byte the sources in this
directory (a copy that differs is a build artifact gone stale). The platform
pattern is an `fnmatch` pattern, e.g. `manylinux_2_*_x86_64`.
"""

import fnmatch
import os
import sys
import tomllib
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from pep440 import pep440  # noqa: E402

SHARED = ("_load.py", "_wait.py")
NATIVE = (".so", ".dylib", ".dll")


def main(directory: str, pattern: str, names: list) -> None:
    root = os.path.join(HERE, "..", "..", "..")
    with open(os.path.join(root, "Cargo.toml"), "rb") as manifest:
        version = pep440(tomllib.load(manifest)["workspace"]["package"]["version"])
    files = sorted(f for f in os.listdir(directory) if f.endswith(".whl"))
    for name in names:
        prefix = f"{name}-{version}-py3-none-"
        found = [f for f in files if f.startswith(prefix)]
        if len(found) != 1:
            sys.exit(f"check_wheels: {len(found)} wheels of {name} {version} in {directory}, expected one: {files}")
        tag = found[0][len(prefix) : -len(".whl")]
        if not fnmatch.fnmatch(tag, pattern):
            sys.exit(f"check_wheels: {found[0]} is not py3-none-{pattern}")
        with zipfile.ZipFile(os.path.join(directory, found[0])) as wheel:
            members = wheel.namelist()
            natives = [m for m in members if m.endswith(NATIVE)]
            if len(natives) != 1:
                sys.exit(f"check_wheels: {found[0]} holds {len(natives)} native libraries: {natives}")
            for source in SHARED:
                copies = [m for m in members if m.endswith("/" + source)]
                for copy in copies:
                    with open(os.path.join(HERE, source), "rb") as shared:
                        if wheel.read(copy) != shared.read():
                            sys.exit(f"check_wheels: {found[0]}: {copy} differs from crates/py/shared/{source}")
        print(f"{found[0]}: py3-none-{tag}, one native library ({natives[0]}), shared sources equal")
    extra = [f for f in files if not any(f.startswith(f"{n}-") for n in names)]
    if extra:
        sys.exit(f"check_wheels: unexpected wheels in {directory}: {extra}")


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2], sys.argv[3:])
