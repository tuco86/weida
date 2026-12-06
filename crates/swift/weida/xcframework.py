"""The byte-reproducible parts of the XCFramework's release asset, for
build-xcframework.sh (Python 3.8 or later, as Xcode's /usr/bin/python3).

    xcframework.py normalize <CWeida.xcframework>
        rewrites its Info.plist with AvailableLibraries sorted by
        LibraryIdentifier: `xcodebuild -create-xcframework` lists the slices
        in an order that changes from run to run
    xcframework.py zip <dir> <name> <out.zip>
        zips the directory <dir>/<name> as <name>/... into <out.zip>: entries
        in path order, every time 1980-01-01 00:00, files 0644 and
        directories 0755, deflated at level 9, so the same tree gives the same
        bytes (the checksum Package.swift pins)
"""

import os
import plistlib
import sys
import zipfile

EPOCH = (1980, 1, 1, 0, 0, 0)


def normalize(xcframework):
    path = os.path.join(xcframework, "Info.plist")
    with open(path, "rb") as f:
        info = plistlib.load(f)
    info["AvailableLibraries"].sort(key=lambda library: library["LibraryIdentifier"])
    with open(path, "wb") as f:
        plistlib.dump(info, f, fmt=plistlib.FMT_XML, sort_keys=True)


def entries(base, name):
    """Every directory (ending in /) and file under base/name, as zip names
    and their paths, in name order."""
    out = []
    for dirpath, dirnames, filenames in os.walk(os.path.join(base, name)):
        dirnames.sort()
        relative = os.path.relpath(dirpath, base)
        out.append((relative + "/", None))
        for filename in sorted(filenames):
            path = os.path.join(dirpath, filename)
            if os.path.islink(path) or not os.path.isfile(path):
                raise SystemExit(f"xcframework.py: {path} is not a regular file")
            out.append((os.path.join(relative, filename), path))
    return sorted(out)


def zip_tree(base, name, out):
    with zipfile.ZipFile(out, "w") as z:
        for entry, path in entries(base, name):
            info = zipfile.ZipInfo(entry, date_time=EPOCH)
            info.create_system = 3
            if path is None:
                info.external_attr = (0o40755 << 16) | 0x10
                z.writestr(info, b"")
                continue
            info.external_attr = 0o100644 << 16
            with open(path, "rb") as f:
                z.writestr(info, f.read(), compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)


def main(argv):
    if len(argv) == 3 and argv[1] == "normalize":
        normalize(argv[2])
    elif len(argv) == 5 and argv[1] == "zip":
        zip_tree(argv[2], argv[3], argv[4])
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv)
