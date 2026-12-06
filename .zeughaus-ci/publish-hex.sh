#!/bin/bash
# /// ci
# needs = ["publish", "beam-linux-amd64", "beam-linux-arm64"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "beam"
# secrets = ["HEX_API_KEY"]
# timeout_minutes = 20
# ///
# Publishes every application of crates/beam (crates/beam/shared/README.md,
# "Publishing": weida_core, weida_native_full, the protocol applications,
# weida) to hex.pm for a `v*` tag, after crates.io (`publish`), each with the
# natives the beam jobs handed on as beam/<app>/priv/<platform>/ (linux-amd64
# and linux-arm64; no job builds the BEAM natives for macOS or Windows).
# crates/beam/shared/publish.sh builds every tarball over hex_core, checks it,
# lists its metadata and files, and installs it here as Hex would, with its
# smoke, before anything is published; a version hex.pm already has is left
# alone, so a rerun is safe. A manual run (`run_jobs`) is the dry run: all
# of that, and nothing published. The tarballs are handed on as hex/.
#
# The owner provides, before the first release: a hex.pm user account that
# owns the package names (the first publish of a name makes its publisher
# the owner), its API key with the `api:write` permission, stored as
# HEX_API_KEY in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell,
# and HEX_API_KEY = ["tag v*"] in [repos.weida.grants] of the CI's ci.toml.
set -euo pipefail

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"

inputs=("$CI_INPUTS/beam-linux-amd64" "$CI_INPUTS/beam-linux-arm64")
version=$(sh crates/beam/shared/version.sh)

case "$CI_EVENT" in
    manual)
        step crates/beam/shared/publish.sh dry-run "$CI_OUTPUT/hex" "${inputs[@]}"
        exit 0
        ;;
    tag) ;;
    *)
        echo "publish-hex runs for a v* tag, or as a dry run by hand"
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
: "${HEX_API_KEY:?secret HEX_API_KEY is not available to this event: the owner stores it in secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell and grants it to tag v* in ci.toml}"
step crates/beam/shared/publish.sh publish "$CI_OUTPUT/hex" "${inputs[@]}"
