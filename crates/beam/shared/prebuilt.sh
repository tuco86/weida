#!/bin/sh
# The prebuilt natives of an installed package (README.md, "Prebuilt NIFs"):
# succeeds when priv/<platform>/ holds them for this host, and otherwise
# fails naming the platforms the package carries. A staged package (stage.sh,
# what Hex carries) has this file as its c_src/build.sh, which rebar3 runs
# before every compile, so an installed package needs no Rust and no C
# compiler; the shared build runs it when WEIDA_LIB_DIR is unset.
#
# Standalone on purpose, because a package carries it alone: the platform
# names are those of tools.sh (host_platform) and weida_core:platform/0.
#
# Usage: prebuilt.sh [<app-dir>]   (default: the directory above this file's)
set -eu

dir=$(cd "${1:-$(dirname "$0")/..}" && pwd)
case $(uname -s) in
    Linux) os=linux ;;
    Darwin) os=darwin ;;
    *) os=$(uname -s | tr '[:upper:]' '[:lower:]') ;;
esac
case $(uname -m) in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) arch=$(uname -m) ;;
esac
platform=$os-$arch

if [ -n "$(ls -A "$dir/priv/$platform" 2>/dev/null)" ]; then
    exit 0
fi
carried=$(ls "$dir/priv" 2>/dev/null | tr '\n' ' ')
echo "$(basename "$dir"): no prebuilt natives for $platform in priv/ (it carries: ${carried:-none});" \
    "build them in the weida repository with WEIDA_LIB_DIR set (crates/beam/shared/README.md)" >&2
exit 1
