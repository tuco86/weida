#!/bin/sh
# The CI's check of every package of crates/jvm, by the package contract of
# README.md, so a new package needs no job edit: jvm_check of
# .zeughaus-ci/build.sh calls it.
#
# Per package, in build order (tools.sh, packages): its build.sh from the
# native libraries in <lib-dir>; its test.sh, the unit tier (on the ci tier
# all); on the ci tier its package.sh (the jar alone in a fresh directory,
# its smoke); and with <out-dir>, its jar handed on as
# <out-dir>/jars/<name>.jar (this platform's natives inside). Last, on the ci
# tier, the combination (combine.sh).
#
# Usage: check.sh <default|ci> <lib-dir> [<out-dir>]
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

if [ $# -lt 2 ] || [ $# -gt 3 ] || { [ "$1" != default ] && [ "$1" != ci ]; }; then
    echo "usage: check.sh <default|ci> <lib-dir> [<out-dir>]" >&2
    exit 2
fi
tier=$1
WEIDA_LIB_DIR=$(cd "$2" && pwd)
export WEIDA_LIB_DIR
out=
if [ $# -eq 3 ]; then
    mkdir -p "$3/jars"
    out=$(cd "$3" && pwd)
fi
java_home

list=$(packages)
saved_ifs=$IFS
IFS='
'
for pkg in $list; do
    IFS=$saved_ifs
    name=$(prop "$pkg" name)
    printf '\n== package %s (%s)\n' "$name" "${pkg#"$root"/}"
    run "$pkg/build.sh"
    if [ "$tier" = ci ]; then
        run "$pkg/test.sh" all
        run "$pkg/package.sh"
    else
        run "$pkg/test.sh" unit
    fi
    if [ -n "$out" ]; then
        cp "$(jar_of "$pkg")" "$out/jars/"
        echo "handed on $out/jars/$name.jar"
    fi
done
IFS=$saved_ifs

if [ "$tier" = ci ]; then
    run "$shared/combine.sh"
fi
