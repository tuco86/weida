#!/bin/sh
# Builds prebuilds/<platform>-<arch>/: the Node-API addon weida_zmq.node,
# compiled with the system C compiler against crates/zmq/weida-zmq-c's
# loader stub weida_zmq_dyn.h, and the libweida_zmq from $WEIDA_LIB_DIR
# beside it; and lib/shared/ (the shared build, crates/js/shared/build.sh).
# <platform>-<arch> is Node's process.platform-process.arch: linux-x64,
# linux-arm64 or darwin-arm64; build.ps1 builds win32-x64.
#
# Usage: WEIDA_LIB_DIR=<dir with libweida_zmq.so or libweida_zmq.dylib> build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir" weida_zmq crates/zmq/weida-zmq-c src/addon.c
