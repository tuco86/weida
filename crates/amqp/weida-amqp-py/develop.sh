#!/bin/sh
# Installs this package editable into a uv-managed virtualenv, which builds
# libweida_amqp and the cffi module, and runs its tests.
#
# Usage: develop.sh [pytest args...]   (default: both tiers, tests/)
#
#   ./develop.sh tests/unit          the unit tier: no sockets, no peer
#   ./develop.sh tests/integration   loopback sockets and scripted peers
#
# The integration tier runs against scripted peers in Python and against the
# foreign `fe2o3-amqp` peer (tests/integration/test_interop.py), a cargo example
# that this script builds first, so a normal run does not skip those tests.
# WEIDA_NO_PEER=1 leaves the example unbuilt: the interop tests then skip with
# the command that builds it.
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
#                        bundled libweida_amqp.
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

if [ "${WEIDA_NO_PEER:-}" != 1 ]; then
    (cd "$root" && cargo build -p weida-amqp --example fe2o3_peer)
fi

uv venv --allow-existing "$venv"
uv pip install --python "$venv" cffi hatchling pytest pytest-socket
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
