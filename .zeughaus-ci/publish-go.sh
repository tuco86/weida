#!/bin/bash
# /// ci
# needs = ["publish", "c-abi-linux-amd64", "c-abi-linux-arm64", "go-linux-amd64", "go-linux-arm64"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "go"
# secrets = ["FORGEJO_RELEASE_TOKEN"]
# timeout_minutes = 30
# ///
# Publishes the Go module crates/go/weida for a `v*` tag, after crates.io
# (`publish`) and once both go jobs checked the module against the archives
# (docs/libraries/weida-go.md, "Packaging"): the forge release of the tag
# gets libweida_full.a of linux-amd64 and linux-arm64, from the c-abi jobs'
# lib-static/, gzip-compressed, and SHA256SUMS.txt; then the module tag
# crates/go/weida/v<version> is pushed, on a commit on top of the release
# commit that pins those checksums in internal/archive/SHA256SUMS
# (crates/go/weida/publish.sh). No job builds libweida_full.a for macOS or
# Windows, so the release carries none (README §5 answer 7 of the plans).
# Before anything is uploaded, a consumer with no Rust fetches the archives
# from a file URL through cmd/weida-fetch, in a fresh module cache, and
# links and runs a program and cmd/weida-combination. A rerun leaves what
# the forge has already; a module tag there must pin the same checksums. A
# manual run (`run_jobs`) is the dry run: all of that, and it prints what a
# release would upload and tag, contacting no forge.
#
# The owner provides, before the first release: a Forgejo token of the bot
# `zeughaus` (a collaborator with write access to tuco86/weida) with the
# scope write:repository (create the release, upload its assets, push the
# module tag), stored as FORGEJO_RELEASE_TOKEN in
# secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell, and
# FORGEJO_RELEASE_TOKEN = ["tag v*"] in [repos.weida.grants] of the CI's
# ci.toml.
set -euo pipefail

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
export GOCACHE="$CI_WORKSPACE/.ci-cache/go-build"

version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
archives=(
    "linux-amd64=$CI_INPUTS/c-abi-linux-amd64/lib-static/libweida_full.a"
    "linux-arm64=$CI_INPUTS/c-abi-linux-arm64/lib-static/libweida_full.a"
)

case "$CI_EVENT" in
    manual)
        step crates/go/weida/publish.sh dry-run "$CI_OUTPUT/go" "${archives[@]}"
        exit 0
        ;;
    tag) ;;
    *)
        echo "publish-go runs for a v* tag, or as a dry run by hand"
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
step crates/go/weida/publish.sh publish "$CI_OUTPUT/go" "${archives[@]}"
