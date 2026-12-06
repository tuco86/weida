#!/bin/sh
# /// ci
# on = ["push main", "tag v*", "nightly"]
# platform = "darwin-arm64"
# timeout_minutes = 45
# ///
# The Python distributions on atik's host (docs/libraries/weida-py.md,
# build.sh python_dists). uv_env downloads uv, whose CPython builds stand in
# for the Xcode Python. native_build builds the eight native libraries once in
# the warm workspace that check-darwin-arm64 and js-darwin-arm64 share; each
# package's hatch_build.py then finds its library built and tags the wheel with
# the macOS the libraries are built for. python_check tests every distribution
# alone and in the combination on CPython 3.13 and 3.14, free-threaded 3.14t
# and PyPy 3.11, and the job hands wheels/ on.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
cargo_env
uv_env

# macOS starts a process with a soft limit of 256 descriptors (as in
# check-darwin-arm64.sh), below what weida-http's integration tier holds: 200
# requests in flight with both ends in one process, close to 800 descriptors
# at once. Linux starts at 1024 or more.
ulimit -n 10240 2>/dev/null || ulimit -n "$(ulimit -Hn)"

native_build
# The foreign peer of the amqp interop tests, where the integration tier runs;
# they look for it in $CARGO_TARGET_DIR/release/examples.
if [ "$(tier)" = ci ]; then
    step cargo build --release --locked -p weida-amqp --example fe2o3_peer
fi
# The tag promises macOS 11, so no library may ask for a newer one.
for n in $native_libs; do
    minos=$(otool -l "$CARGO_TARGET_DIR/release/lib$n.dylib" | awk '$1 == "minos" { print $2; exit }')
    if [ "$minos" != 11.0 ]; then
        echo "lib$n.dylib needs macOS $minos, the wheels' tag says 11.0" >&2
        exit 1
    fi
done

wheels="$CI_WORKSPACE/.ci-cache/py-wheels"
rm -rf "$wheels"
for d in $python_dists; do
    step uv build --wheel --python cpython-3.14.7 -o "$wheels" "${d#*=}"
done

python_check "$wheels" macosx_11_0_arm64 cpython313:cpython-3.13.14 cpython:cpython-3.14.7 cpython-ft:cpython-3.14.7+freethreaded pypy:pypy-3.11.15
mkdir -p "$CI_OUTPUT/wheels"
cp "$wheels"/*.whl "$CI_OUTPUT/wheels/"
