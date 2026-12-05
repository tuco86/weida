#!/bin/sh
# Installs this package editable into the repository's virtualenv, which
# builds libweida and the cffi module, and runs its tests.
#
# Usage: develop.sh [pytest args...]   (default: every test under tests/)
#
# CARGO_TARGET_DIR is honoured, so a worktree that builds into its own
# target directory keeps doing so; a relative value is taken from the
# workspace root, as the build hook takes it.
#
# With WEIDA_NATIVE_FULL=1 weida-native-full is installed too, and the tests
# run over libweida_full; without it they run over the bundled libweida.
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)
venv="$root/.venv"

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR="$root/$CARGO_TARGET_DIR" ;;
esac
export CARGO_TARGET_DIR

uv venv --allow-existing "$venv"
uv pip install --python "$venv" cffi hatchling pytest pytest-timeout pytest-socket cryptography
uv pip install --python "$venv" --no-build-isolation -e "$dir"
if [ "${WEIDA_NATIVE_FULL:-}" = 1 ]; then
    uv pip install --python "$venv" --no-build-isolation -e "$dir/../weida-native-full"
else
    uv pip uninstall --python "$venv" weida-native-full 2>/dev/null || true
fi

cd "$dir"
if [ $# -eq 0 ]; then
    set -- tests
fi
"$venv/bin/python" -m pytest "$@"
