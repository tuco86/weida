#!/bin/sh
# Installs this package editable into a uv-managed virtualenv, which builds
# libweida_nng and the cffi module, and runs its tests.
#
# Usage: develop.sh [pytest args...]   (default: both tiers, tests/)
#
#   ./develop.sh tests/unit          the unit tier: no sockets, no peer
#   ./develop.sh tests/integration   loopback sockets, and the peer below
#
# The interop tests talk to the NNG C library through `pynng`, which bundles and
# builds it, and skip with the install command where `pynng` is absent. This
# script installs it (WEIDA_PY_EXTRA, below); a CI image without a C compiler
# for it simply runs the tests that need no peer.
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
#   WEIDA_PY_EXTRA       packages installed beside the test tools (default:
#                        pynng, the interop peer; set it empty to skip it).
#   WEIDA_NATIVE_FULL=1  weida-native-full is installed too, and the tests run
#                        over libweida_full; without it they run over the
#                        bundled libweida_nng.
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
if [ -n "${WEIDA_PY_EXTRA-pynng}" ]; then
    # shellcheck disable=SC2086
    uv pip install --python "$venv" ${WEIDA_PY_EXTRA-pynng} || echo "note: ${WEIDA_PY_EXTRA-pynng} did not install; its tests skip" >&2
fi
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
