#!/bin/sh
# The native part of an application of crates/beam (README.md, "The
# application contract"), run by its c_src/build.sh, which rebar3 runs
# before every compile: priv/<platform>/ with the application's C library
# lib<library>.<ext> from $WEIDA_LIB_DIR and, unless <nif> is `-`, its NIF
# <nif>.so, compiled here with the system C compiler from the application's
# c_src/*.c, the shared sources of c_src/, the kind tables generated from its
# c_src/kinds.txt and the loader stub of the library's C crate
# (src/<library>_dyn.c), with <LIBRARY>_DYN_EXPECTED_VERSION the workspace
# version. The NIF does not link the library, which it opens at run time.
#
# Without WEIDA_LIB_DIR it builds nothing and takes the prebuilt
# priv/<platform>/ (prebuilt.sh), as an installed package does. A build whose
# outputs are newer than every input and whose library equals
# $WEIDA_LIB_DIR's is left as it is.
#
# Usage: [WEIDA_LIB_DIR=<dir>] build.sh <app-dir> <nif|-> <library> <crate>
#        <crate> from the workspace root, e.g. crates/weida-c
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 4 ] || {
    echo "usage: [WEIDA_LIB_DIR=<dir>] build.sh <app-dir> <nif|-> <library> <crate>" >&2
    exit 2
}
app=$(cd "$1" && pwd)
nif=$2
library=$3
crate="$root/$4"
platform=$(host_platform)
ext=$(library_ext)
out="$app/priv/$platform"
lib="lib$library.$ext"

if [ -z "${WEIDA_LIB_DIR:-}" ]; then
    exec sh "$shared/prebuilt.sh" "$app"
fi
[ -f "$WEIDA_LIB_DIR/$lib" ] || fail "$WEIDA_LIB_DIR/$lib does not exist"

# Up to date: every output there, the library equal to $WEIDA_LIB_DIR's, and
# no input newer than the oldest output.
up_to_date() {
    [ -f "$out/$lib" ] && cmp -s "$WEIDA_LIB_DIR/$lib" "$out/$lib" || return 1
    [ "$nif" = - ] && return 0
    [ -f "$out/$nif.so" ] || return 1
    newer=$(find "$app/c_src" "$shared/c_src" "$shared/tools" "$shared/build.sh" "$shared/tools.sh" \
        "$crate/include" "$crate/src/${library}_dyn.c" "$root/Cargo.toml" \
        -newer "$out/$nif.so" | head -n 1)
    [ -z "$newer" ]
}
if up_to_date; then
    exit 0
fi

rm -rf "$out"
mkdir -p "$out"
cp "$WEIDA_LIB_DIR/$lib" "$out/"
if [ "$nif" != - ]; then
    version=$(workspace_version)
    [ -n "$version" ] || fail "no [workspace.package] version in $root/Cargo.toml"
    generated="$app/_build/nif"
    rm -rf "$generated"
    escript "$shared/tools/kinds.escript" "$app/c_src/kinds.txt" "$crate/include/$library.h" "$generated"
    nif_host
    expected=$(printf '%s' "$library" | tr '[:lower:]' '[:upper:]')_DYN_EXPECTED_VERSION
    # shellcheck disable=SC2086 # $nif_link is two words or none on purpose
    cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared \
        -I "$(erts_include)" -I "$crate/include" -I "$app/c_src" -I "$shared/c_src" -I "$generated" \
        "-D$expected=\"$version\"" \
        "$app"/c_src/*.c "$shared"/c_src/*.c "$generated/kinds.c" "$crate/src/${library}_dyn.c" \
        $nif_link -ldl -o "$out/$nif.so"
    no_weida_needed "$out/$nif.so"
fi
echo "built $out: $(cd "$out" && ls | tr '\n' ' ')"
