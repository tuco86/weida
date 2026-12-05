#!/bin/sh
# /// ci
# on = ["push main", "tag v*", "nightly"]
# platform = "linux-amd64"
# image = "trixie"
# timeout_minutes = 45
# ///
# The C ABI and the Python package on it (docs/decisions/0045): every native
# library's committed header and loader stub match what cbindgen and
# dynload.py derive, and the Python tests run against an editable install
# (the unit tier on a push or manual run, both tiers on the nightly and a
# release tag, which also run every C smoke, the loader stubs' C test, the
# export check of libweida_full and the wheel's smoke in a fresh virtualenv).
# Hands libweida, the six libweida_<p>, libweida_full (dynamic),
# libweida_full.a and libweida.a, every header and the wheel on to the amd64
# language jobs (build.sh, c_abi).
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
cargo_env
c_abi
