#!/bin/sh
# /// ci
# needs = ["c-abi-linux-arm64"]
# platform = "linux-arm64"
# image = "jvm"
# timeout_minutes = 30
# ///
# weida for the JVM (docs/decisions/0046, docs/libraries/weida-jvm.md): the
# image's C compiler builds the C smoke program, and jvm_check every package
# of crates/jvm (crates/jvm/shared/check.sh, by the package contract of
# crates/jvm/shared/README.md) from the eight libraries c-abi-linux-arm64
# handed on: each package's jar with its natives inside and its unit tests;
# the nightly and a release tag also the tests tagged io, each jar alone in a
# fresh directory with its smoke, and the combination. The job hands each
# package's jar on as jars/<name>.jar.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"

smoke_libweida
jvm_check "$(libweida_input)/lib"
