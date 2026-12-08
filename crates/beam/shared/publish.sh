#!/bin/sh
# The Hex packages of every application of crates/beam (README.md,
# "Publishing"), called by .zeughaus-ci/publish-hex.sh; nothing here names an
# application.
#
# Per application, in check order (weida_core, weida_native_full, the protocol
# applications by name, weida; the order a release that stops halfway leaves
# installable): one with natives (c_src/build.sh) gets priv/ from the
# platforms each <input-dir> handed on as beam/<name>/priv/<platform>/, and
# every <input-dir> must hold one; stage.sh writes its package; weida_hex
# (hex/) builds the Hex tarball <out-dir>/<name>-<version>.tar from it,
# unpacks it again to check it and lists its metadata and files. Then every
# tarball is installed as Hex installs it: unpacked into a fresh directory,
# its weida dependencies those unpacked tarballs (as checkouts), compiled by
# rebar3 without WEIDA_LIB_DIR, and its smoke.exs run, both parts, with PATH
# reduced to Erlang's and Elixir's directories and /usr/bin:/bin: the natives
# of this host's platform must be in it.
#
# Then, in the same order, each package hex.pm does not have at this version
# yet (asked without a key, so a rerun is safe) is published with
# HEX_API_KEY under `publish`, and under `dry-run` only named with its size.
# hex.pm holds a release a key publishes as a staged release when its
# package requires approval (staged publishing, on by default for every new
# public package), and refuses a package whose requirement is not in its
# registry: such a package is not sent and waits. Every other one is still
# published; then the run fails, naming the staged releases and what waits
# for them, and once an owner approves them on hex.pm a rerun goes on.
#
# Usage: publish.sh <dry-run|publish> <out-dir> <input-dir>...
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

if [ $# -lt 3 ] || { [ "$1" != dry-run ] && [ "$1" != publish ]; }; then
    echo "usage: publish.sh <dry-run|publish> <out-dir> <input-dir>..." >&2
    exit 2
fi
mode=$1
mkdir -p "$2"
out=$(cd "$2" && pwd)
shift 2
version=$(workspace_version)
[ -n "$version" ] || fail "no [workspace.package] version in $root/Cargo.toml"
platform=$(host_platform)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

run in_dir "$shared/hex" rebar3 compile
hex() {
    # shellcheck disable=SC2046 # one -pa per ebin directory
    erl -noshell $(for e in "$shared"/hex/_build/default/lib/*/ebin; do printf -- '-pa %s ' "$e"; done) \
        -run weida_hex main "$@"
}

list=$(apps)
saved_ifs=$IFS
IFS='
'
for app in $list; do
    IFS=$saved_ifs
    name=$(app_name "$app")
    printf '\n== package %s\n' "$name"
    priv=
    if [ -f "$app/c_src/build.sh" ]; then
        priv="$work/priv/$name"
        mkdir -p "$priv"
        for input in "$@"; do
            from="$input/beam/$name/priv"
            [ -n "$(ls -A "$from" 2>/dev/null)" ] || fail "$from is missing or empty: no natives of $name handed on"
            cp -R "$from"/. "$priv/"
        done
        echo "$name carries $(cd "$priv" && ls | tr '\n' ' ')"
    fi
    sh "$shared/stage.sh" "$app" "$work/stage" ${priv:+"$priv"}
    hex build "$work/stage/$name" "$beam" "$out"
done
IFS=$saved_ifs

# Installed as Hex installs them, on this host's platform.
path="$(dirname "$(command -v erl)"):$(dirname "$(command -v elixir)"):/usr/bin:/bin"
IFS='
'
for app in $list; do
    IFS=$saved_ifs
    name=$(app_name "$app")
    installed="$work/installed/$name"
    hex unpack "$out/$name-$version.tar" "$installed"
    for dep in "$app"/_checkouts/*; do
        [ -e "$dep" ] || continue
        mkdir -p "$installed/_checkouts"
        ln -s "$work/installed/$(basename "$dep")" "$installed/_checkouts/$(basename "$dep")"
    done
    run in_dir "$installed" env -u WEIDA_LIB_DIR rebar3 compile
    if [ -f "$app/smoke.exs" ]; then
        for part in "" full; do
            # shellcheck disable=SC2086 # $part is one word or none on purpose
            run env PATH="$path" ERL_LIBS="$(erl_libs "$installed")" WEIDA_WORKSPACE_VERSION="$version" \
                elixir "$app/smoke.exs" $part
        done
    fi
    echo "$name installs from its tarball on $platform"
done
IFS=$saved_ifs

if [ "$mode" = publish ]; then
    : "${HEX_API_KEY:?HEX_API_KEY is not set: the hex.pm API key publish-hex declares}"
    printf '\n== publishing %s to hex.pm, in this order\n' "$version"
else
    printf '\n== dry run, nothing published: what a release of %s would publish, in this order\n' "$version"
fi
staged=
waiting=
IFS='
'
for app in $list; do
    IFS=$saved_ifs
    name=$(app_name "$app")
    tarball="$out/$name-$version.tar"
    on_hex=$(hex exists "$name" "$version")
    case $on_hex in
        yes)
            echo "$name $version: on hex.pm already, left alone"
            continue
            ;;
        no) ;;
        *) fail "weida_hex exists $name $version answered neither yes nor no: $on_hex" ;;
    esac
    if [ "$mode" = dry-run ]; then
        echo "$name $version: $(basename "$tarball") ($(wc -c <"$tarball" | tr -d ' ') bytes)"
    else
        code=0
        run hex publish "$tarball" || code=$?
        case $code in
            0) ;;
            3) staged="$staged $name" ;;
            4) waiting="$waiting $name" ;;
            *) exit "$code" ;;
        esac
    fi
done
IFS=$saved_ifs
if [ -n "$staged$waiting" ]; then
    fail "$version is not complete on hex.pm. Staged, until an owner approves them on hex.pm" \
        "(the lines above say where):${staged:- none}. Not sent, because a package they require" \
        "is not in the registry yet:${waiting:- none}. Approve the staged releases, then rerun publish-hex."
fi
