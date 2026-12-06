#!/bin/bash
# /// ci
# needs = ["publish", "swift-darwin-arm64"]
# channels = ["release"]
# platform = "darwin-arm64"
# secrets = ["FORGEJO_RELEASE_TOKEN"]
# timeout_minutes = 60
# ///
# Publishes the Swift package's XCFramework for a `v*` tag, after crates.io
# (`publish`) and once swift-darwin-arm64 checked the package on every slice
# (docs/libraries/weida-swift.md, "Publishing"): crates/swift/weida/release.sh
# builds CWeida.xcframework.zip (macOS arm64 and x86_64, iOS devices, the iOS
# simulator), byte-reproducibly, and refuses it unless its checksum is the one
# Package.swift names at the tag (`release.sh prepare` wrote it into the
# release commit); then a consumer package in a fresh directory, with no Rust,
# resolves the package at the tag and the binary target from a local server,
# and builds and runs; then the forge release of the tag gets the asset. A
# rerun leaves an asset with the same bytes and refuses one with others: the
# tag pins them. A manual run (`run_jobs`) is the dry run: all of that,
# contacting no forge; on a tree `release.sh prepare` prepared, it is the
# check that the CI builds the bytes Package.swift names, before the tag.
#
# The owner provides, before the first release: the token publish-go needs,
# FORGEJO_RELEASE_TOKEN (a write:repository token of the bot zeughaus, in
# secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell, granted to
# tag v* in ci.toml), and, for anyone to resolve the package, a repository
# and release assets SwiftPM can reach (docs/libraries/weida-swift.md,
# "Publishing").
set -euo pipefail

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
cargo_env
export GOCACHE="$CI_WORKSPACE/.ci-cache/go-build"

version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)

case "$CI_EVENT" in
    manual)
        step crates/swift/weida/release.sh dry-run "$CI_OUTPUT/swift"
        exit 0
        ;;
    tag) ;;
    *)
        echo "publish-swift runs for a v* tag, or as a dry run by hand"
        exit 1
        ;;
esac
if [ "$CI_REF" != "v$version" ]; then
    echo "tag $CI_REF does not match workspace version $version"
    exit 1
fi
case "$version" in
    *-dev)
        echo "a -dev version is never published"
        exit 1
        ;;
esac
: "${FORGEJO_RELEASE_TOKEN:?secret FORGEJO_RELEASE_TOKEN is not available to this event: the owner stores a write:repository token of the bot zeughaus in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell and grants it to tag v* in ci.toml}"
step crates/swift/weida/release.sh publish "$CI_OUTPUT/swift"
