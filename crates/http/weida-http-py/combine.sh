#!/bin/sh
# The combination: `weida`, `weida-native-full` and `weida-http` built from this
# checkout and installed into one fresh virtualenv, where `weida` and
# `weida_http` must open the one `libweida_full` (combination.py), and this
# package's unit tier must pass.
#
# Usage: combine.sh   (UV_PYTHON picks the interpreter, as in package.sh)
#
# The wheels stay in $CARGO_TARGET_DIR/wheels.
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR="$root/$CARGO_TARGET_DIR" ;;
esac
export CARGO_TARGET_DIR
wheels="$CARGO_TARGET_DIR/wheels"
mkdir -p "$wheels"

fresh=$(mktemp -d)
trap 'rm -rf "$fresh"' EXIT

for package in "$root/crates/py/weida-py" "$root/crates/py/weida-native-full" "$dir"; do
    uv build --wheel -o "$wheels" "$package"
done

newest() {
    ls -1t "$wheels"/"$1"-*.whl | head -n 1
}

uv venv "$fresh/venv"
uv pip install --python "$fresh/venv" pytest pytest-socket \
    "$(newest weida)" "$(newest weida_native_full)" "$(newest weida_http)"

WEIDA_WORKSPACE_VERSION=$("$fresh/venv/bin/python" -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["workspace"]["package"]["version"])' "$root/Cargo.toml")
export WEIDA_WORKSPACE_VERSION

# The scripts run from a directory with no `weida` sources beside them, so that
# the installed wheels are what is imported.
cd "$fresh"
"$fresh/venv/bin/python" "$dir/combination.py"
"$fresh/venv/bin/python" -m pytest -p no:cacheprovider -q "$dir/tests/unit"
echo "weida, weida-native-full and weida-http share one libweida_full"
