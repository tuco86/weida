#!/bin/sh
# An application of crates/beam as its package holds it (README.md,
# "Prebuilt NIFs"): <out-dir>/<name>/ with its src/ (the .app.src's version
# the workspace version, written in), include/ when it has one, its
# rebar.config and README.md, and, when it has natives, its priv/ (every
# platform it holds, links followed) with prebuilt.sh as c_src/build.sh, so
# that compiling it takes the prebuilt natives and needs no Rust and no C
# compiler. package.sh compiles and runs what this stages; the publish-hex
# job (phase C) stages what it publishes so, from a priv/ that holds the
# natives of every platform the beam jobs handed on.
#
# Usage: stage.sh <app-dir> <out-dir>
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 2 ] || {
    echo "usage: stage.sh <app-dir> <out-dir>" >&2
    exit 2
}
app=$(cd "$1" && pwd)
name=$(app_name "$app")
[ -n "$name" ] || fail "$app has no src/<name>.app.src"
version=$(workspace_version)
[ -n "$version" ] || fail "no [workspace.package] version in $root/Cargo.toml"
out="$2/$name"

rm -rf "$out"
mkdir -p "$out"
cp -R "$app/src" "$out/"
sed "s|{vsn, {cmd, \"sh ../shared/version.sh\"}}|{vsn, \"$version\"}|" \
    "$app/src/$name.app.src" >"$out/src/$name.app.src"
grep -qF "{vsn, \"$version\"}" "$out/src/$name.app.src" ||
    fail "$app/src/$name.app.src has no {vsn, {cmd, \"sh ../shared/version.sh\"}}"
if [ -d "$app/include" ]; then
    cp -R "$app/include" "$out/"
fi
cp "$app/rebar.config" "$out/"
if [ -f "$app/README.md" ]; then
    cp "$app/README.md" "$out/"
fi
if [ -d "$app/priv" ]; then
    cp -RL "$app/priv" "$out/"
    mkdir -p "$out/c_src"
    cp "$shared/prebuilt.sh" "$out/c_src/build.sh"
fi
echo "staged $out ($version)"
