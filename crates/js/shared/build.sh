#!/bin/sh
# The build of every package in crates/js (build.ps1 is the Windows twin):
# fills the package's prebuilds/<platform>-<arch>/ with the native library
# <library> from $WEIDA_LIB_DIR and, for a package with an addon, compiles
# <library>.node beside it with the system C compiler, and copies lib/ of
# this directory into the package's lib/shared/. <platform>-<arch> is Node's
# process.platform-process.arch: linux-x64, linux-arm64 or darwin-arm64.
#
# The addon is the package's sources, src/ of this directory and the loader
# stub of the library's C crate (src/<library>_dyn.c, against its include/),
# with <LIBRARY>_DYN_EXPECTED_VERSION the workspace version. It does not link
# the library: lib/shared/load.js has it open one by path at run time.
#
# Usage: WEIDA_LIB_DIR=<dir> build.sh <package-dir> <library> [<c-crate> <source>...]
#   <library>  cargo's lib name: weida, weida_<p> or weida_full
#   <c-crate>  the library's C crate, from the workspace root (crates/weida-c)
#              or absolute
#   <source>   the addon's C files, relative to <package-dir>
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$shared/../../.." && pwd)

if [ $# -lt 2 ] || [ $# -eq 3 ]; then
    echo "usage: WEIDA_LIB_DIR=<dir> build.sh <package-dir> <library> [<c-crate> <source>...]" >&2
    exit 2
fi
package=$(cd "$1" && pwd)
library=$2
shift 2

if [ -z "${WEIDA_LIB_DIR:-}" ]; then
    echo "build.sh: set WEIDA_LIB_DIR to the directory holding lib$library.so or lib$library.dylib" >&2
    exit 1
fi

target=$(node -p 'process.platform + "-" + process.arch')
out="$package/prebuilds/$target"

case $(uname -s) in
    Darwin)
        file=lib$library.dylib
        link="-undefined dynamic_lookup"
        # The macOS SDK of the selected developer directory, as rustc picks it:
        # without it cc takes xcrun's default SDK, which can be a newer
        # CommandLineTools SDK whose .tbd files that toolchain's ld cannot read.
        if [ -z "${SDKROOT:-}" ]; then
            SDKROOT=$(xcrun --sdk macosx --show-sdk-path)
            export SDKROOT
        fi
        ;;
    *)
        file=lib$library.so
        # dlopen is in libdl before glibc 2.34.
        link="-lpthread -ldl"
        ;;
esac

if [ ! -f "$WEIDA_LIB_DIR/$file" ]; then
    echo "build.sh: $WEIDA_LIB_DIR/$file does not exist" >&2
    exit 1
fi

mkdir -p "$out"
cp "$WEIDA_LIB_DIR/$file" "$out/$file"

if [ $# -eq 0 ]; then
    echo "built $out with $WEIDA_LIB_DIR/$file"
    exit 0
fi

case $1 in
    /*) crate=$1 ;;
    *) crate="$root/$1" ;;
esac
shift
# The sources, relative to the package.
n=$#
while [ "$n" -gt 0 ]; do
    set -- "$@" "$package/$1"
    shift
    n=$((n - 1))
done
node_include=$(node -p "require('path').join(process.execPath, '..', '..', 'include', 'node')")
version=$(node "$shared/tools.mjs" version)
expected=$(printf '%s' "$library" | tr '[:lower:]' '[:upper:]')_DYN_EXPECTED_VERSION

# shellcheck disable=SC2086 # $link is a list on purpose
cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared \
    -I "$node_include" -I "$crate/include" -I "$package/src" -I "$shared/src" \
    "-D$expected=\"$version\"" \
    "$@" "$shared/src/shared.c" "$shared/src/waiter.c" "$shared/src/load.c" "$crate/src/${library}_dyn.c" \
    $link -o "$out/$library.node"
node "$shared/tools.mjs" copy "$package"
echo "built $out/$library.node, opening lib$library at $version, with $WEIDA_LIB_DIR/$file beside it"
