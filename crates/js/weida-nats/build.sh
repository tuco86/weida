#!/bin/sh
# Builds prebuilds/<platform>-<arch>/: the Node-API addon weida_nats.node,
# compiled with the system C compiler against crates/nats/weida-nats-c's
# loader stub weida_nats_dyn.h, and the libweida_nats from $WEIDA_LIB_DIR
# beside it; and lib/shared/ (the shared build, crates/js/shared/build.sh).
# <platform>-<arch> is Node's process.platform-process.arch: linux-x64,
# linux-arm64 or darwin-arm64; build.ps1 builds win32-x64.
#
# Usage: WEIDA_LIB_DIR=<dir with libweida_nats.so or libweida_nats.dylib> build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir" weida_nats crates/nats/weida-nats-c src/addon.c
