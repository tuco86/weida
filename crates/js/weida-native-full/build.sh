#!/bin/sh
# Copies the libweida_full of $WEIDA_LIB_DIR into prebuilds/<platform>-<arch>/
# (the shared build, crates/js/shared/build.sh); build.ps1 does win32-x64.
#
# Usage: WEIDA_LIB_DIR=<dir with libweida_full.so or libweida_full.dylib> build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir" weida_full
