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
# Then the packages hex.pm does not have at this version yet (asked without
# a key, so a rerun is safe) go out in rounds, each in the same order: a
# package whose requirements are all in hex.pm's registry is published with
# HEX_API_KEY under `publish`; one with a requirement missing waits, since
# hex.pm refuses it. hex.pm holds a release a key publishes as a staged
# release when its package requires approval (staged publishing, on by
# default for every new public package): it is not in the registry until an
# owner approves it with 2FA on hex.pm. After a round that staged releases,
# their approval pages are printed in one block and hex.pm is asked every
# 30 s until it has every one of them, then the next round publishes what
# waited for them. The run fails when a staged release expires on hex.pm,
# when HEX_APPROVAL_MINUTES (default 180) pass from the first round without
# every approval (approve them, then rerun: it goes on from what hex.pm
# has), or when a package waits for something no round publishes.
#
# Under `dry-run` nothing is sent and no key is needed: the rounds are
# walked as a release where hex.pm stages every release would walk them,
# each package it would send named with its size and taken as approved
# from the next round on, so the requirement checks against hex.pm and the
# order are the release's.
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
fi
todo=
IFS='
'
for app in $list; do
    IFS=$saved_ifs
    name=$(app_name "$app")
    on_hex=$(hex exists "$name" "$version")
    case $on_hex in
        yes) echo "$name $version: on hex.pm already, left alone" ;;
        no) todo="$todo $name" ;;
        *) fail "weida_hex exists $name $version answered neither yes nor no: $on_hex" ;;
    esac
done
IFS=$saved_ifs

# Whether the space-separated list $1 holds the word $2.
holds() {
    case " $1 " in
        *" $2 "*) return 0 ;;
        *) return 1 ;;
    esac
}

# $1 without the word $2.
without() {
    printf ' %s ' "$1" | sed "s/ $2 / /; s/^ *//; s/ *\$//"
}

# Prints the approval pages of the staged releases in $staged, then asks
# hex.pm every 30 s until its registry has every one of them; a check that
# fails counts as not yet. Fails when one expires on hex.pm or the
# approval time is up. A dry run takes them as approved at once.
await_approval() {
    printf '\n%s\n' '######################################################################'
    if [ "$mode" = publish ]; then
        echo "## APPROVAL NEEDED: hex.pm holds these releases of $version until an"
        echo "## owner approves each with 2FA on its page (hex.pm emails the owners):"
        for name in $staged; do
            { read -r url && read -r expires; } <"$work/staged/$name"
            echo "##   $name: $url"
            echo "##     (hex.pm drops it at $expires)"
        done
        echo "## publish-hex asks hex.pm every 30 s and waits up to $(((deadline - $(date +%s) + 59) / 60)) more minutes."
    else
        echo "## dry run: a release would wait here until an owner approved these"
        echo "## releases of $version on hex.pm, where staged publishing is on:"
        for name in $staged; do
            echo "##   $name"
        done
    fi
    printf '%s\n' '######################################################################'
    if [ "$mode" = dry-run ]; then
        echo "dry run: taken as approved:$staged"
        for name in $staged; do
            taken="$taken $name"
            todo=$(without "$todo" "$name")
        done
        staged=
        return
    fi
    asked=0
    while :; do
        now=$(date +%s)
        for name in $staged; do
            answer=$(hex exists "$name" "$version" 2>&1) || true
            case $answer in
                yes)
                    echo "$(date -u +%H:%M:%S) $name $version: approved, in hex.pm's registry"
                    staged=$(without "$staged" "$name")
                    todo=$(without "$todo" "$name")
                    continue
                    ;;
                no) ;;
                *) echo "$(date -u +%H:%M:%S) $name $version: asking hex.pm failed, asking again in 30 s: $answer" ;;
            esac
            { read -r url && read -r expires && read -r expires_at; } <"$work/staged/$name"
            if [ "$now" -ge "$expires_at" ]; then
                fail "the staged release $name $version expired on hex.pm at $expires without an approval." \
                    "Rerun publish-hex to stage it again."
            fi
        done
        [ -n "$staged" ] || return 0
        if [ "$now" -ge "$deadline" ]; then
            fail "no approval within $approval_minutes minutes for:$staged. hex.pm keeps them staged until" \
                "the expiry above: approve them there, then rerun publish-hex, which goes on from what hex.pm has."
        fi
        if [ $((asked % 20)) -eq 0 ] && [ "$asked" -gt 0 ]; then
            echo "$(date -u +%H:%M:%S) still waiting for the approval of:$staged ($((asked / 2)) min)"
        fi
        asked=$((asked + 1))
        sleep 30
    done
}

approval_minutes=${HEX_APPROVAL_MINUTES:-180}
deadline=$(($(date +%s) + approval_minutes * 60))
mkdir -p "$work/staged"
# Sent and staged, not in the registry yet.
staged=
# Dry run: what it would have published in an earlier round.
taken=
round=0
while [ -n "$todo" ]; do
    round=$((round + 1))
    if [ "$mode" = publish ]; then
        printf '\n== round %s: publishing %s to hex.pm, in this order\n' "$round" "$version"
    else
        printf '\n== dry run, round %s: what a release of %s would publish, in this order\n' "$round" "$version"
    fi
    sent=
    for name in $todo; do
        holds "$staged" "$name" && continue
        tarball="$out/$name-$version.tar"
        # shellcheck disable=SC2086 # one argument per name
        missing=$(hex requires "$tarball" $taken)
        if [ -n "$missing" ]; then
            echo "$name $version waits: hex.pm does not have $(echo "$missing" | paste -sd, - | sed 's/,/, /g') yet, which it requires"
            continue
        fi
        if [ "$mode" = dry-run ]; then
            echo "$name $version: would publish $(basename "$tarball") ($(wc -c <"$tarball" | tr -d ' ') bytes)"
            sent="$sent $name"
            staged="$staged $name"
            continue
        fi
        printf '== hex publish %s\n' "$(basename "$tarball")"
        code=0
        hex publish "$tarball" "$work/staged/$name" || code=$?
        case $code in
            0)
                sent="$sent $name"
                todo=$(without "$todo" "$name")
                ;;
            3)
                sent="$sent $name"
                staged="$staged $name"
                ;;
            *) exit "$code" ;;
        esac
    done
    [ -n "$todo" ] || break
    if [ -n "$staged" ]; then
        await_approval
    elif [ -n "$sent" ]; then
        # Published, not staged, but what waits for it did not see it yet.
        sleep 30
    else
        fail "nothing of $todo can be published: each waits for a requirement hex.pm does not have and no round publishes"
    fi
done
if [ "$mode" = publish ]; then
    echo "every package of $version is on hex.pm"
else
    echo "dry run: with every release staged, a release of $version takes $round rounds of approval"
fi
