#!/bin/sh
# The CI's check of every application of crates/beam, by the application
# contract of README.md, so a new application needs no job edit: beam_check
# of .zeughaus-ci/build.sh calls it.
#
# Per application, in check order (tools.sh, apps): rebar3 compile, which
# builds its priv/<platform>/ from the native libraries in <lib-dir>; its
# EUnit unit tier (test/*_tests.erl but *_io_tests.erl); on the ci tier its
# integration tier (test/*_io_tests.erl); its smoke.exs under Elixir, the
# in-process part (on the ci tier also `full`); on the ci tier package.sh
# (the application as its package, compiled without WEIDA_LIB_DIR in a fresh
# directory, with its smoke); and with <out-dir>, its priv/<platform>/ handed
# on as <out-dir>/beam/<name>/priv/<platform>/. Last, on the ci tier, the
# combination (combine.sh).
#
# Usage: check.sh <default|ci> <lib-dir> [<out-dir>]
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

if [ $# -lt 2 ] || [ $# -gt 3 ] || { [ "$1" != default ] && [ "$1" != ci ]; }; then
    echo "usage: check.sh <default|ci> <lib-dir> [<out-dir>]" >&2
    exit 2
fi
tier=$1
WEIDA_LIB_DIR=$(cd "$2" && pwd)
export WEIDA_LIB_DIR
out=
if [ $# -eq 3 ]; then
    mkdir -p "$3/beam"
    out=$(cd "$3" && pwd)
fi
platform=$(host_platform)

# Runs the smoke of <app-dir> with its arguments, from the directory itself.
smoke() {
    smoke_app=$1
    shift
    (
        cd "$smoke_app"
        ERL_LIBS=$(erl_libs "$smoke_app") WEIDA_WORKSPACE_VERSION=$(workspace_version) \
            elixir smoke.exs "$@"
    )
}

list=$(apps)
saved_ifs=$IFS
IFS='
'
for app in $list; do
    IFS=$saved_ifs
    name=$(app_name "$app")
    printf '\n== application %s (%s)\n' "$name" "${app#"$root"/}"
    run in_dir "$app" rebar3 compile
    unit=$(test_modules "$app" unit)
    if [ -n "$unit" ]; then
        run in_dir "$app" rebar3 eunit --module="$unit"
    fi
    if [ "$tier" = ci ]; then
        io=$(test_modules "$app" io)
        if [ -n "$io" ]; then
            run in_dir "$app" rebar3 eunit --module="$io"
        fi
    fi
    if [ -f "$app/smoke.exs" ]; then
        run smoke "$app"
        if [ "$tier" = ci ]; then
            run smoke "$app" full
        fi
    fi
    if [ "$tier" = ci ]; then
        run sh "$shared/package.sh" "$app"
    fi
    if [ -n "$out" ] && [ -d "$app/priv/$platform" ]; then
        mkdir -p "$out/beam/$name/priv"
        cp -R "$app/priv/$platform" "$out/beam/$name/priv/"
        echo "handed on $out/beam/$name/priv/$platform: $(cd "$app/priv/$platform" && ls | tr '\n' ' ')"
    fi
done
IFS=$saved_ifs

if [ "$tier" = ci ]; then
    run sh "$shared/combine.sh"
fi
