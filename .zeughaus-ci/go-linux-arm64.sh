#!/bin/sh
# /// ci
# needs = ["c-abi-linux-arm64"]
# platform = "linux-arm64"
# image = "go"
# timeout_minutes = 30
# ///
# weida for Go (docs/decisions/0046, docs/libraries/weida-go.md): the image's
# C compiler builds and runs the C smoke against the libweida_full
# c-abi-linux-arm64 handed on, then every package of the Go module is checked
# against the static libweida_full.a it handed on (build.sh, go_check): go
# vet, the unit tier on every push and both tiers on the nightly and a release
# tag, and the binaries of cmd/, which must not need a weida shared library.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
smoke_libweida full
go_check "$(libweida_input)/lib-static"
