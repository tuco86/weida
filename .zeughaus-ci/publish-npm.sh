#!/bin/bash
# /// ci
# needs = ["publish", "js-linux-amd64", "js-linux-arm64", "js-darwin-arm64", "js-windows-amd64"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "js"
# secrets = ["NPM_TOKEN"]
# timeout_minutes = 20
# ///
# Publishes every package of crates/js (crates/js/shared/tools.mjs packages:
# weida-native-full, the protocol packages, weida) to the public npm registry
# for a `v*` tag, after crates.io (`publish`), each with the four prebuilds
# the js jobs handed on as prebuilds/<package>/<target>/. Every tarball is
# packed and smoked here first (crates/js/shared/package.mjs, on linux-x64).
# The order is weida-native-full, then the protocol packages, then weida,
# which names the others as optional peers at its own version; npm checks no
# dependency at publish time, so the order only keeps a release that stops
# halfway installable. A version the registry already has is left alone, so a
# rerun is safe. A manual run (`run_jobs`) packs, smokes and runs
# `npm publish --dry-run` for every package.
set -euo pipefail

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
export CARGO_TARGET_DIR="$CI_WORKSPACE/.ci-cache/target"
registry=https://registry.npmjs.org/

version=$(node crates/js/shared/tools.mjs version)
mapfile -t packages < <(node crates/js/shared/tools.mjs packages)

for entry in "${packages[@]}"; do
    name=${entry%% *} dir=${entry#* }
    rm -rf "$dir/prebuilds"
    for pair in linux-x64:js-linux-amd64 linux-arm64:js-linux-arm64 darwin-arm64:js-darwin-arm64 \
        win32-x64:js-windows-amd64; do
        target=${pair%%:*} job=${pair#*:}
        from="$CI_INPUTS/$job/prebuilds/$name/$target"
        if [ -z "$(ls -A "$from" 2>/dev/null)" ]; then
            echo "publish-npm: $from is missing or empty; $job handed on no prebuild of $name"
            exit 1
        fi
        mkdir -p "$dir/prebuilds/$target"
        cp "$from"/* "$dir/prebuilds/$target/"
    done
    echo "== $name: $(cd "$dir/prebuilds" && echo */)"
    # Packs all four prebuilds and smokes the tarball here, on linux-x64.
    step node crates/js/shared/package.mjs "$dir"
done

tarball() {
    echo "$CARGO_TARGET_DIR/npm/$1-$version.tgz"
}

if [ "$CI_EVENT" = manual ]; then
    for entry in "${packages[@]}"; do
        step npm publish --dry-run --tag latest --registry "$registry" "$(tarball "${entry%% *}")"
    done
    exit 0
fi
if [ "$CI_EVENT" != tag ]; then
    echo "publish runs for a v* tag only"
    exit 1
fi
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
: "${NPM_TOKEN:?secret NPM_TOKEN is not available to this event}"

npmrc=$(mktemp)
trap 'rm -f "$npmrc"' EXIT
printf '//registry.npmjs.org/:_authToken=%s\n' "$NPM_TOKEN" >"$npmrc"
for entry in "${packages[@]}"; do
    name=${entry%% *}
    if npm view "$name@$version" version --registry "$registry" 2>/dev/null | grep -qx "$version"; then
        echo "$name $version is already in the registry"
        continue
    fi
    # Every version is a prerelease; `latest` lets `npm install <name>`
    # without a version find it.
    step env NPM_CONFIG_USERCONFIG="$npmrc" npm publish --tag latest --registry "$registry" "$(tarball "$name")"
done
