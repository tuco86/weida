#!/bin/bash
# /// ci
# needs = ["publish", "swift-darwin-arm64"]
# channels = ["release"]
# platform = "darwin-arm64"
# secrets = ["FORGEJO_RELEASE_TOKEN", "GITHUB_RELEASE_TOKEN"]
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
# and builds and runs; then the tag goes from the forge to GitHub, where
# SwiftPM reads it, and the GitHub release of the tag gets the asset. A
# rerun leaves an asset with the same bytes and refuses one with others: the
# tag pins them. A manual run (`run_jobs`) is the dry run: all of that,
# contacting neither remote and needing no secret; on a tree `release.sh
# prepare` prepared, it is the check that the CI builds the bytes
# Package.swift names, before the tag.
#
# The secrets are publish-go's (.zeughaus-ci/publish-go.sh):
# GITHUB_RELEASE_TOKEN (push the tag, create the release, upload the asset)
# and FORGEJO_RELEASE_TOKEN (read the tag on the forge), in
# secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell, granted to
# tag v* in ci.toml.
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
for s in FORGEJO_RELEASE_TOKEN GITHUB_RELEASE_TOKEN; do
    if [ -z "${!s:-}" ]; then
        echo "secret $s is not available to this event: the owner stores it in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell and grants it to tag v* in ci.toml"
        exit 1
    fi
done
step crates/swift/weida/release.sh publish "$CI_OUTPUT/swift"
