#!/bin/sh
# Packs the package and proves the tarball works with no Rust toolchain
# present (crates/js/shared/package.mjs): the workspace version goes into the
# packed package.json, the tarball installs offline into a fresh empty
# project, and smoke.mjs runs there over both transports under node, bun and
# deno, with PATH reduced to those three runtimes plus /usr/bin:/bin.
#
# Needs prebuilds/<target>/weida.node (build.sh) first; packs every prebuild
# present. The tarball stays in $CARGO_TARGET_DIR/npm.
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec node "$dir/../shared/package.mjs" "$dir" inproc quic
