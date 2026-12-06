#!/bin/sh
# /// ci
# needs = ["c-abi-linux-arm64"]
# platform = "linux-arm64"
# image = "beam"
# timeout_minutes = 30
# ///
# weida for Erlang and Elixir (docs/decisions/0046, docs/libraries/weida-beam.md):
# the image's C compiler builds the C smoke program, and beam_check every
# application of crates/beam (crates/beam/shared/check.sh, by the application
# contract of crates/beam/shared/README.md) from the eight libraries
# c-abi-linux-arm64 handed on: each application's NIF and libraries in
# priv/linux-arm64/, its EUnit unit tier and its in-process Elixir smoke; the
# nightly and a release tag also its integration tier, its full smoke, the
# application as its package in a fresh directory, and the combination. The
# job hands each application's priv/linux-arm64/ on as
# beam/<app>/priv/linux-arm64/.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"

smoke_libweida
beam_check "$(libweida_input)/lib"
