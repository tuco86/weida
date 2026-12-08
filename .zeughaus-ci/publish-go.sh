#!/bin/bash
# /// ci
# needs = ["publish", "c-abi-linux-amd64", "c-abi-linux-arm64", "go-linux-amd64", "go-linux-arm64"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "go"
# secrets = ["FORGEJO_RELEASE_TOKEN", "GITHUB_RELEASE_TOKEN"]
# timeout_minutes = 30
# ///
# Publishes the Go module crates/go/weida for a `v*` tag, after crates.io
# (`publish`) and once both go jobs checked the module against the archives
# (docs/libraries/weida-go.md, "Packaging"): the GitHub release of the tag
# gets libweida_full.a of linux-amd64 and linux-arm64, from the c-abi jobs'
# lib-static/, gzip-compressed, and SHA256SUMS.txt; then the module tag
# crates/go/weida/v<version> is pushed to GitHub and the forge, on a commit
# on top of the release commit that pins those checksums in
# internal/archive/SHA256SUMS (crates/go/weida/publish.sh). The tag
# v<version> goes from the forge to GitHub first, so the release is made for
# it. No job builds libweida_full.a for macOS or Windows, so the release
# carries none (README §5 answer 7 of the plans). Before anything is
# uploaded, a consumer with no Rust fetches the archives from a file URL
# through cmd/weida-fetch, in a fresh module cache, and links and runs a
# program and cmd/weida-combination. A rerun leaves what GitHub has already;
# a module tag there or on the forge must pin the same checksums. A manual
# run (`run_jobs`) is the dry run: all of that, and it prints what a release
# would upload and tag, contacting neither remote and needing no secret.
#
# The secrets, in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell
# and granted to `tag v*` in [repos.weida.grants] of the CI's ci.toml:
# GITHUB_RELEASE_TOKEN, a fine-grained token of tuco86 for the repository
# tuco86/weida only, with Contents read and write (push the tags, create the
# release, upload its assets; decision 0050); FORGEJO_RELEASE_TOKEN, a
# write:repository token of the bot zeughaus (read the tag v<version> on the
# forge, push the module tag there).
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
for s in FORGEJO_RELEASE_TOKEN GITHUB_RELEASE_TOKEN; do
    if [ -z "${!s:-}" ]; then
        echo "secret $s is not available to this event: the owner stores it in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell and grants it to tag v* in ci.toml"
        exit 1
    fi
done
step crates/go/weida/publish.sh publish "$CI_OUTPUT/go" "${archives[@]}"
