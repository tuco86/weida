#!/bin/sh
# /// ci
# needs = ["c-abi-linux-arm64"]
# platform = "linux-arm64"
# image = "js"
# timeout_minutes = 30
# ///
# weida for JavaScript (docs/decisions/0046, docs/libraries/weida-js.md): the
# image's C compiler builds the C smoke program, and js_check every package
# of crates/js (crates/js/shared/check.mjs, by the package contract of
# crates/js/shared/README.md) from the eight libraries c-abi-linux-arm64
# handed on: unit tests and the in-process smoke under Node, Bun and Deno; the
# nightly and a release tag also the integration tests, the full smoke, each
# tarball in a fresh project and the combination. The job hands
# prebuilds/<package>/<target>/ on to publish-npm.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"

smoke_libweida
js_check "$(libweida_input)/lib"
