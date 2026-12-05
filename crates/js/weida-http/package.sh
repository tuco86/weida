#!/bin/sh
# Packs the package and proves the tarball works with no Rust toolchain
# present (crates/js/shared/package.mjs): packed at the workspace version, it
# installs offline into a fresh empty project, and smoke.mjs runs there
# without a socket and with a request to a closed port and a round trip of
# its own client and server under node, bun and deno (`smoke.mjs`, then
# `smoke.mjs full`), with PATH reduced to those three runtimes plus
# /usr/bin:/bin.
#
# Needs prebuilds/<target>/ (build.sh) first; packs every prebuild present.
# The tarball stays in $CARGO_TARGET_DIR/npm.
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec node "$dir/../shared/package.mjs" "$dir"
