#!/bin/sh
# /// ci
# on = ["tag v*", "nightly"]
# platform = "linux-amd64"
# image = "android"
# timeout_minutes = 60
# ///
# Every package of crates/jvm for Android (docs/decisions/0046,
# docs/libraries/weida-jvm.md section 5), by the package contract of
# crates/jvm/shared/README.md (crates/jvm/shared/android.sh), so a new
# package needs no job edit: each package's C library cross-built with the
# NDK for the four Android ABIs at API 24 (libweida, libweida_full and each
# protocol package's libweida_<p>), beside it the package's JNI library
# compiled with the NDK's clang, each checked for its ELF machine and every
# JNI library for having no NEEDED entry for a weida library (it opens its
# library at run time); then every package's Java sources compiled against
# Android API 24's android.jar, which fails on any class or method API 24
# lacks. Handed on per package as
# $CI_OUTPUT/android/<name>/jni/<abi>/*.so and
# $CI_OUTPUT/android/<name>/classes.jar, what its AAR is made of. API 24
# (Android 7.0) is the floor this build uses. It builds from source, so it
# needs no c-abi job, and it stays off the push pipeline to keep pushes
# short.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
cargo_env

step crates/jvm/shared/android.sh "$CI_OUTPUT"
