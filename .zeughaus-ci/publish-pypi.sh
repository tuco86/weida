#!/bin/bash
# /// ci
# needs = ["publish", "python-linux-amd64", "python-linux-arm64", "python-darwin-arm64", "python-windows-amd64"]
# channels = ["release"]
# platform = "linux-amd64"
# image = "python"
# secrets = ["PYPI_TOKEN"]
# timeout_minutes = 20
# ///
# Publishes every Python distribution (build.sh python_dists: weida,
# weida-native-full, weida-mqtt, ...) to PyPI for a `v*` tag, after crates.io
# (`publish`), with the wheels the four python jobs handed on: manylinux x86_64
# and aarch64, macosx_11_0_arm64 and win_amd64, one per distribution and
# platform. Wheels only: an sdist would make pip build the native libraries
# from source, which needs a Rust toolchain. A wheel whose file name PyPI
# already has is left out, so a rerun after a partial upload finishes the rest
# and a rerun after a full one uploads nothing.
#
# One `uv publish` per project, in dependency order: every distribution but
# weida, then weida, whose extras (one per protocol, and `full`) pin the
# others. PyPI lets one user create 4 new projects per 24 hours and refuses
# the next with 429 "Too many new projects created": such a project is left
# for later, the others are still uploaded, and the job fails at the end,
# naming the refused projects; a rerun after 24 hours uploads them. A manual
# run (`run_jobs`) is the dry run: it checks the wheels, names the projects
# PyPI does not have yet, and runs the same loop with `uv publish --dry-run`.
set -euo pipefail
shopt -s nullglob

. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
export UV_CACHE_DIR="$CI_WORKSPACE/.ci-cache/uv"

version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
python=$(uv python find cpython-3.14.7)
# PEP 440 spelling: the one implementation, crates/py/shared/pep440.py.
pep440=$("$python" crates/py/shared/pep440_cli.py "$version")
names=
for d in $python_dists; do names="$names ${d%%=*}"; done

dist="$CI_WORKSPACE/.ci-cache/pypi-dist"
rm -rf "$dist"
mkdir -p "$dist"

# collect <job> <platform tag pattern>: the wheels <job> handed on, one per
# distribution, named for this version and that platform, copied into $dist.
collect() {
    local job=$1 tag=$2 name
    local found=("$CI_INPUTS/$job"/wheels/*.whl)
    for name in $names; do
        local matches=("$CI_INPUTS/$job/wheels/$name-$pep440-py3-none-"$tag.whl)
        if [ "${#matches[@]}" -ne 1 ]; then
            echo "publish-pypi: $job handed on ${#matches[@]} wheels of $name $pep440 for $tag in $CI_INPUTS/$job/wheels, expected one"
            exit 1
        fi
        cp "${matches[0]}" "$dist/"
    done
    if [ "${#found[@]}" -ne "$(wc -w <<<"$names")" ]; then
        echo "publish-pypi: $job handed on ${#found[@]} wheels, expected one per distribution ($names)"
        exit 1
    fi
}
collect python-linux-amd64 'manylinux_2_*_x86_64'
collect python-linux-arm64 'manylinux_2_*_aarch64'
collect python-darwin-arm64 macosx_11_0_arm64
collect python-windows-amd64 win_amd64

step uvx --from twine==7.0.0 twine check --strict "$dist"/*.whl

# What PyPI has of this version: `file <name>` for each file of each
# distribution, `new <distribution>` for one with no project on PyPI yet.
# Any failure but a 404 stops the job.
pypi=$("$python" - "$pep440" $names <<'EOF'
import json
import sys
import urllib.error
import urllib.request


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        return None


for name in sys.argv[2:]:
    project = name.replace("_", "-")
    release = get(f"https://pypi.org/pypi/{project}/{sys.argv[1]}/json")
    if release is not None:
        for entry in release["urls"]:
            print("file", entry["filename"])
    elif get(f"https://pypi.org/pypi/{project}/json") is None:
        print("new", project)
EOF
)
present=$(sed -n 's/^file //p' <<<"$pypi")
new=$(sed -n 's/^new //p' <<<"$pypi" | xargs)
echo "PyPI has $(grep -c . <<<"$present" || true) files of $pep440"
if [ -n "$new" ]; then
    echo "new projects on PyPI: $new ($(wc -w <<<"$new"); PyPI creates 4 per user per 24 hours)"
fi

case "$CI_EVENT" in
    manual)
        # Without a token uv prompts for a username; a dry run uploads nothing.
        export UV_PUBLISH_TOKEN=dry-run
        dry=(--dry-run)
        echo "dry run, nothing uploaded: what a release of $pep440 would upload, in this order"
        ;;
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
        : "${PYPI_TOKEN:?secret PYPI_TOKEN is not available to this event}"
        # The token goes through the environment, so step's echo of the
        # command never prints it.
        export UV_PUBLISH_TOKEN="$PYPI_TOKEN"
        dry=()
        ;;
    *)
        echo "publish runs for a v* tag only"
        exit 1
        ;;
esac

order=
for name in $names; do
    [ "$name" = weida ] || order="$order $name"
done
order="$order weida"
refused=()
for name in $order; do
    upload=()
    for wheel in "$dist/$name-$pep440-"*.whl; do
        if grep -qxF "${wheel##*/}" <<<"$present"; then
            echo "${wheel##*/} is already on PyPI"
        else
            upload+=("$wheel")
        fi
    done
    if [ "${#upload[@]}" -eq 0 ]; then
        continue
    fi
    log="$dist/$name.log"
    if step uv publish "${dry[@]}" --trusted-publishing never "${upload[@]}" 2>&1 | tee "$log"; then
        continue
    fi
    if grep -q 'Too many new projects created' "$log"; then
        echo "PyPI refused to create the project ${name//_/-}: its limit of new projects per user and 24 hours is reached"
        refused+=("${name//_/-}")
    else
        exit 1
    fi
done
if [ "${#refused[@]}" -gt 0 ]; then
    echo "publish-pypi: PyPI did not create ${refused[*]} (429 Too many new projects created);" \
        "everything else is uploaded. Rerun publish-pypi after 24 hours: it skips the files PyPI has."
    exit 1
fi
if [ "$CI_EVENT" = manual ]; then
    echo "dry run: every wheel checked, nothing uploaded"
else
    echo "every distribution of $pep440 is on PyPI"
fi
