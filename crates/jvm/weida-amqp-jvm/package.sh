#!/bin/sh
# The package's jar alone in a fresh directory: crates/jvm/shared/package.sh
# (README.md there, "The package contract"). Usage: package.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/package.sh" "$dir"
