#!/bin/sh
# Builds libweida_full.a with cargo and runs the module's check against it,
# as the go-linux-* jobs do (check.sh), on a workstation (Linux or macOS).
#
# Usage: develop.sh                     both tiers: check.sh ci
#        develop.sh default             the unit tier: check.sh default
#        develop.sh <go test args...>   one `go test` run, e.g.
#                                       develop.sh -tags integration -run TestX ./mqtt/
#
# CARGO_TARGET_DIR is honoured, so a worktree that builds into its own
# target directory keeps doing so. After changing a header, run
# `go run ./internal/gen` here first (check.sh verifies include/).
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

# libweida_full.a is not one of weida-full-c's crate types
# (crates/weida-full-c/Cargo.toml).
(cd "$root" && cargo rustc --release --locked -p weida-full-c --lib --crate-type staticlib)

# A directory with the archive alone, so -lweida_full cannot pick
# libweida_full.so or .dylib.
lib="$CARGO_TARGET_DIR/go-lib"
mkdir -p "$lib"
cp "$CARGO_TARGET_DIR/release/libweida_full.a" "$lib/"

case "${1:-ci}" in
    ci | default) exec "$dir/check.sh" "${1:-ci}" "$lib" ;;
    *) exec "$dir/check.sh" go "$lib" test "$@" ;;
esac
