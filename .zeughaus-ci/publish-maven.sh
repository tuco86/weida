#!/bin/bash
# /// ci
# needs = ["publish", "jvm-linux-amd64", "jvm-linux-arm64", "android-libweida"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "jvm"
# secrets = ["MAVEN_CENTRAL_USERNAME", "MAVEN_CENTRAL_PASSWORD", "MAVEN_SIGNING_KEY", "MAVEN_SIGNING_PASSPHRASE"]
# timeout_minutes = 60
# ///
# Publishes every package of crates/jvm to Maven Central for a `v*` tag,
# after crates.io (`publish`): per package io.github.tuco86:<name> (the jar,
# carrying the natives of linux-amd64 and linux-arm64 the two jvm jobs handed
# on as jars/<name>.jar) and io.github.tuco86:<name>-android (the AAR made
# of what android-libweida handed on as android/<name>/), each with its POM,
# sources and javadoc jars, signatures and checksums
# (crates/jvm/shared/maven.sh, crates/jvm/shared/README.md "Publishing").
# One bundle of every component Central does not have yet goes to the
# Sonatype Central Portal's publisher API, published automatically once it
# validates; the job waits until it is published. A component Central has
# already is left out, so a rerun is safe.
#
# A manual run (`run_jobs`) is the dry run: it builds every component, signs
# it with a throwaway key made here when no MAVEN_SIGNING_KEY is given, which
# goes through the same base64 decoding and import as the release's key,
# checks it as Central would (every file, the POM's fields, the signatures,
# the checksums), bundles it and lists it, and uploads nothing.
#
# The secrets (zeughaus/git.doodleshnookie.net/tuco86/weida/shell, granted to
# `tag v*` in ci.toml): MAVEN_CENTRAL_USERNAME and MAVEN_CENTRAL_PASSWORD, the
# two halves of a Central Portal user token of the account that owns the
# namespace io.github.tuco86; MAVEN_SIGNING_KEY, `base64 -w0` of the
# ASCII-armored secret OpenPGP key that signs (the CI hands on single-line
# secrets only and refuses the armored key itself), whose public key is on a
# key server Central reads (keys.openpgp.org, keyserver.ubuntu.com);
# MAVEN_SIGNING_PASSPHRASE, its passphrase.
set -euo pipefail

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
shared="$CI_WORKSPACE/crates/jvm/shared"
. "$shared/tools.sh"
maven="$shared/maven.sh"
api=https://central.sonatype.com/api/v1/publisher
version=$(workspace_version)
secrets=(MAVEN_CENTRAL_USERNAME MAVEN_CENTRAL_PASSWORD MAVEN_SIGNING_KEY MAVEN_SIGNING_PASSPHRASE)

case "$CI_EVENT" in
    manual) ;;
    tag)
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
        missing=()
        for s in "${secrets[@]}"; do
            [ -n "${!s:-}" ] || missing+=("$s")
        done
        if [ ${#missing[@]} -gt 0 ]; then
            echo "publish-maven: the secret(s) ${missing[*]} are not available to this tag: store them in" \
                "secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell, grant them to tags in ci.toml, and rerun this job"
            exit 1
        fi
        ;;
    *)
        echo "publish-maven runs for a v* tag, and as a dry run for a manual run"
        exit 1
        ;;
esac

work="$CI_WORKSPACE/.ci-cache/maven"
rm -rf "$work"
mkdir -p "$work"
repo="$work/repository"
step "$maven" stage "$repo" "$CI_INPUTS/android-libweida/android" \
    "$CI_INPUTS/jvm-linux-amd64/jars" "$CI_INPUTS/jvm-linux-arm64/jars"

export GNUPGHOME="$work/gnupg"
mkdir -m 700 "$GNUPGHOME"
passphrase="$work/passphrase"
(umask 077 && : >"$passphrase")
if [ -z "${MAVEN_SIGNING_KEY:-}" ]; then
    echo "no MAVEN_SIGNING_KEY: signing with a throwaway key made here, for the dry run"
    MAVEN_SIGNING_PASSPHRASE=dry-run
    printf '%s' "$MAVEN_SIGNING_PASSPHRASE" >"$passphrase"
    throwaway="$work/gnupg-throwaway"
    mkdir -m 700 "$throwaway"
    GNUPGHOME="$throwaway" gpg --batch --quiet --pinentry-mode loopback --passphrase-file "$passphrase" \
        --quick-gen-key "weida publish-maven dry run <dry-run@weida.invalid>" rsa3072 sign 1d
    MAVEN_SIGNING_KEY=$(GNUPGHOME="$throwaway" gpg --batch --pinentry-mode loopback \
        --passphrase-file "$passphrase" --armor --export-secret-keys | base64 -w0)
    GNUPGHOME="$throwaway" gpgconf --kill gpg-agent
    rm -rf "$throwaway"
fi
printf '%s' "${MAVEN_SIGNING_PASSPHRASE:-}" >"$passphrase"
armored="$work/signing-key.asc"
(umask 077 && printf '%s' "$MAVEN_SIGNING_KEY" | base64 -d >"$armored") || {
    echo "publish-maven: MAVEN_SIGNING_KEY is not base64; store base64 -w0 of the ASCII-armored secret key"
    exit 1
}
gpg --batch --quiet --pinentry-mode loopback --passphrase-file "$passphrase" --import "$armored"
rm -f "$armored"
key=$(gpg --batch --list-secret-keys --with-colons | awk -F: '$1 == "fpr" { print $10; exit }')
step "$maven" sign "$repo" "$key" "$passphrase"
step "$maven" check "$repo"

mapfile -t components < <("$maven" components)
if [ "$CI_EVENT" = manual ]; then
    step "$maven" bundle "$repo" "$work/bundle.zip" "${components[@]}"
    echo "dry run: $work/bundle.zip is not uploaded"
    exit 0
fi

# The token stays out of the command lines: curl reads the header from a file.
headers="$work/headers"
(umask 077 && printf 'Authorization: Bearer %s\n' \
    "$(printf '%s:%s' "$MAVEN_CENTRAL_USERNAME" "$MAVEN_CENTRAL_PASSWORD" | base64 -w0)" >"$headers")
pending=()
namespace=$("$maven" group)
for a in "${components[@]}"; do
    answer=$(curl -sS --fail-with-body -H @"$headers" \
        "$api/published?namespace=$namespace&name=$a&version=$version")
    if grep -q '"published" *: *true' <<<"$answer"; then
        echo "$a $version is on Maven Central already"
    else
        pending+=("$a")
    fi
done
if [ ${#pending[@]} -eq 0 ]; then
    echo "every component of $version is on Maven Central already"
    exit 0
fi
step "$maven" bundle "$repo" "$work/bundle.zip" "${pending[@]}"
id=$(curl -sS --fail-with-body -H @"$headers" -F "bundle=@$work/bundle.zip" \
    "$api/upload?name=weida-$version&publishingType=AUTOMATIC")
echo "deployment $id: ${pending[*]}"
# Central validates, then publishes; the job's timeout is the hang guard.
while true; do
    status=$(curl -sS --fail-with-body -X POST -H @"$headers" "$api/status?id=$id")
    state=$(grep -o '"deploymentState" *: *"[A-Z_]*"' <<<"$status" | sed 's/.*"\([A-Z_]*\)"$/\1/')
    echo "$(date -u +%H:%M:%S) deployment $id: ${state:-$status}"
    case "$state" in
        PUBLISHED) break ;;
        FAILED)
            echo "$status"
            exit 1
            ;;
    esac
    sleep 15
done
echo "published ${pending[*]} $version to Maven Central"
