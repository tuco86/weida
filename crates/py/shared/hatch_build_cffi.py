"""The hatch build hook every cffi package of the workspace uses.

A package's `hatch_build.py` is a thin call:

    sys.path.insert(0, os.path.join(HERE, "..", "shared"))
    import hatch_build_cffi

    CustomMetadataHook, CustomBuildHook = hatch_build_cffi.hooks(
        here=HERE, package="weida", crate="weida-c", library="weida")

The metadata hook sets the version from the workspace `Cargo.toml` (PEP 440
spelling) and, when `extras` is given, the optional dependencies pinned to
that exact version. The build hook builds the crate's native library with
cargo, copies it into `src/<package>/`, copies the shared sources
(`_load.py`, `_wait.py`) beside it, writes `_version.py`, and, when the
package has a `_cdef.h`, emits the cffi ABI-mode module `_ffi.py`. The wheel
is `py3-none-<platform>`.
"""

import os
import platform
import shutil
import subprocess
import sys
import sysconfig
from typing import Dict, List, Optional, Sequence

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from hatchling.metadata.plugin.interface import MetadataHookInterface

from pep440 import pep440

SHARED = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(SHARED, "..", "..", ".."))

# rustc's default minimum macOS for aarch64-apple-darwin. For x86_64-apple-darwin
# its default (10.12) is lower, so a tag of 11.0 is still true there.
MACOS_DEFAULT_TARGET = "11.0"


def workspace_version() -> str:
    if sys.version_info >= (3, 11):
        import tomllib
    else:
        import tomli as tomllib
    with open(os.path.join(ROOT, "Cargo.toml"), "rb") as manifest:
        return tomllib.load(manifest)["workspace"]["package"]["version"]


def library_file(stem: str) -> str:
    """The file cargo writes for a cdylib named `stem`."""
    if sys.platform == "win32":
        return stem + ".dll"
    if sys.platform == "darwin":
        return "lib" + stem + ".dylib"
    return "lib" + stem + ".so"


def target_dir() -> str:
    """`CARGO_TARGET_DIR`, a relative value taken from the workspace root
    (where cargo runs), not from the package directory; else `target/` of the
    workspace."""
    target = os.environ.get("CARGO_TARGET_DIR") or "target"
    return os.path.normpath(os.path.join(ROOT, target))


def platform_tag() -> str:
    """The wheel's platform tag. On macOS it is the deployment target the
    library is built for (MACOSX_DEPLOYMENT_TARGET, which cargo hands to
    rustc, else rustc's default), not the build interpreter's: Xcode's Python
    says macosx_10_9_universal2. From macOS 11 on, an installer only matches
    minor version 0. Elsewhere it is the interpreter's platform: win_amd64,
    or linux_<arch>, which the python-linux-* jobs retag manylinux."""
    if sys.platform == "darwin":
        target = os.environ.get("MACOSX_DEPLOYMENT_TARGET") or MACOS_DEFAULT_TARGET
        parts = target.split(".")
        major = parts[0]
        minor = "0" if int(major) >= 11 or len(parts) < 2 else parts[1]
        return f"macosx_{major}_{minor}_{platform.machine()}"
    return sysconfig.get_platform().replace("-", "_").replace(".", "_")


def hooks(
    here: str,
    package: str,
    crate: str,
    library: str,
    extras: Optional[Dict[str, List[str]]] = None,
    shared: Sequence[str] = ("_load.py", "_wait.py"),
):
    """The `(metadata hook, build hook)` classes for the package at `here`.

    `package` is the import name (`src/<package>/`), `crate` the C crate
    cargo builds, `library` the cdylib's name without prefix or suffix
    (`weida`, `weida_full`). `extras` maps an extra to the distributions it
    pulls in, each pinned to this package's version. `shared` names the
    sources copied from this directory into the package."""
    package_dir = os.path.join(here, "src", package)

    class CustomMetadataHook(MetadataHookInterface):
        def update(self, metadata: dict) -> None:
            version = pep440(workspace_version())
            metadata["version"] = version
            if extras is not None:
                metadata["optional-dependencies"] = {
                    extra: [f"{name}=={version}" for name in names]
                    for extra, names in extras.items()
                }

    class CustomBuildHook(BuildHookInterface):
        def initialize(self, version: str, build_data: dict) -> None:
            target = target_dir()
            subprocess.run(
                ["cargo", "build", "--release", "--locked", "-p", crate],
                cwd=ROOT,
                env=dict(os.environ, CARGO_TARGET_DIR=target),
                check=True,
            )
            name = library_file(library)
            shutil.copy2(os.path.join(target, "release", name), os.path.join(package_dir, name))

            for source in shared:
                shutil.copy2(os.path.join(SHARED, source), os.path.join(package_dir, source))

            cargo_version = workspace_version()
            with open(os.path.join(package_dir, "_version.py"), "w") as out:
                out.write(
                    "# Written by the build hook.\n"
                    f"__version__ = {pep440(cargo_version)!r}\n"
                    f"CARGO_VERSION = {cargo_version!r}\n"
                )

            cdef = os.path.join(package_dir, "_cdef.h")
            if os.path.exists(cdef):
                import cffi

                ffi = cffi.FFI()
                with open(cdef) as text:
                    ffi.cdef(text.read())
                ffi.set_source(f"{package}._ffi", None)
                ffi.emit_python_code(os.path.join(package_dir, "_ffi.py"))

            build_data["pure_python"] = False
            build_data["infer_tag"] = False
            build_data["tag"] = "py3-none-" + platform_tag()

    return CustomMetadataHook, CustomBuildHook
