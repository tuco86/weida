#!/bin/sh
# /// ci
# needs = ["c-abi-linux-arm64"]
# platform = "linux-arm64"
# image = "python"
# timeout_minutes = 30
# ///
# The Python distributions (docs/decisions/0046, build.sh python_dists): the
# job takes the wheels c-abi-linux-arm64 handed on and retags each
# manylinux_2_<glibc> with `auditwheel repair`. The glibc floor is that of
# trixie, where the native libraries are built, and each wheel's one native
# library is its own, so nothing is grafted. The job then runs python_check of
# build.sh on CPython 3.14, free-threaded CPython 3.14t and PyPy 3.11 (every
# distribution alone, then the combination) and hands the manylinux wheels on
# in wheels/.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"

export UV_CACHE_DIR="$CI_WORKSPACE/.ci-cache/uv"
mkdir -p "$CI_OUTPUT/wheels"
for wheel in "$(libweida_input)"/wheels/*.whl; do
    step uvx --from auditwheel==6.8.2 auditwheel repair --patcher none -w "$CI_OUTPUT/wheels" "$wheel"
done
for wheel in "$CI_OUTPUT"/wheels/*.whl; do
    step uvx --from auditwheel==6.8.2 auditwheel show "$wheel"
done
# The amqp interop tests look for the foreign peer under $CARGO_TARGET_DIR/release/examples
# (c_abi builds it on the nightly and a release tag); without it they skip.
export CARGO_TARGET_DIR="$CI_WORKSPACE/.ci-cache/peer-target"
rm -rf "$CARGO_TARGET_DIR"
if [ -f "$(libweida_input)/peers/fe2o3_peer" ]; then
    mkdir -p "$CARGO_TARGET_DIR/release/examples"
    cp "$(libweida_input)/peers/fe2o3_peer" "$CARGO_TARGET_DIR/release/examples/"
fi
python_check "$CI_OUTPUT/wheels" 'manylinux_2_*_aarch64' cpython:cpython-3.14.7 cpython-ft:cpython-3.14.7+freethreaded pypy:pypy-3.11.15
