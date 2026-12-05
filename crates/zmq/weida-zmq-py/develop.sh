#!/bin/sh
# Installs this package editable into a uv-managed virtualenv, which builds
# libweida_zmq and the cffi module, and runs its tests.
#
# Usage: develop.sh [pytest args...]   (default: both tiers, tests/)
#
#   ./develop.sh tests/unit          the unit tier: no sockets, no peers
#   ./develop.sh tests/integration   loopback and inproc, and the interop below
#
# The interop tests talk to libzmq through pyzmq, which is installed when the
# interpreter has a wheel (or can build it) and skipped with the command that
# installs it where it is absent (tests/integration/test_interop.py).
#
# Environment:
#   CARGO_TARGET_DIR     honoured, so a worktree that builds into its own
#                        target directory keeps doing so; a relative value is
#                        taken from the workspace root, as the build hook takes
#                        it.
#   WEIDA_PY_VENV        the virtualenv (default: <workspace>/.venv).
#   UV_PYTHON            the interpreter the virtualenv is made with, e.g.
#                        3.14t or pypy3.11 (`uv python install` fetches them);
#                        use one WEIDA_PY_VENV per interpreter.
#   WEIDA_NATIVE_FULL=1  weida-native-full is installed too, and the tests run
#                        over libweida_full; without it they run over the
#                        bundled libweida_zmq.
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)
venv="${WEIDA_PY_VENV:-$root/.venv}"

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR="$root/$CARGO_TARGET_DIR" ;;
esac
export CARGO_TARGET_DIR

uv venv --allow-existing "$venv"
uv pip install --python "$venv" cffi hatchling pytest pytest-socket
uv pip install --python "$venv" pyzmq || echo "pyzmq is not installable on this interpreter: the interop tests skip" >&2
uv pip install --python "$venv" --no-build-isolation -e "$dir"
if [ "${WEIDA_NATIVE_FULL:-}" = 1 ]; then
    uv pip install --python "$venv" --no-build-isolation -e "$dir/../../py/weida-native-full"
else
    uv pip uninstall --python "$venv" weida-native-full 2>/dev/null || true
fi

cd "$dir"
if [ $# -eq 0 ]; then
    set -- tests
fi
"$venv/bin/python" -m pytest "$@"
