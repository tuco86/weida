#!/bin/sh
# Builds and tests this application: crates/beam/shared/develop.sh.
# Usage: develop.sh [unit|all]
exec sh "$(dirname "$0")/../shared/develop.sh" "$(dirname "$0")" "$@"
