#!/bin/sh
# The package's build: crates/jvm/shared/build.sh (README.md there, "The package contract").
# Usage: [WEIDA_LIB_DIR=<dir>] build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir"
