#!/bin/sh
# Builds the package's C library, the package, and runs its tests:
# crates/jvm/shared/develop.sh. Usage: develop.sh [unit|all]   (default: all)
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/develop.sh" "$dir" "$@"
