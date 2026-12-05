#!/bin/sh
# The package's tests: crates/jvm/shared/test.sh (README.md there, "The package contract").
# Usage: test.sh [unit|all]
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/test.sh" "$dir" "$@"
