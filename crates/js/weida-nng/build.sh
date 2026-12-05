#!/bin/sh
# Builds prebuilds/<platform>-<arch>/: the Node-API addon weida_nng.node,
# compiled with the system C compiler against crates/nng/weida-nng-c's loader
# stub weida_nng_dyn.h, and the libweida_nng from $WEIDA_LIB_DIR beside it;
# and lib/shared/ (the shared build, crates/js/shared/build.sh).
# <platform>-<arch> is Node's process.platform-process.arch: linux-x64,
# linux-arm64 or darwin-arm64; build.ps1 builds win32-x64.
#
# Usage: WEIDA_LIB_DIR=<dir with libweida_nng.so or libweida_nng.dylib> build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir" weida_nng crates/nng/weida-nng-c src/addon.c
