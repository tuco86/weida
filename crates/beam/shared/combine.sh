#!/bin/sh
# The combination (plans/protocol-libraries/WP-60, README.md "The
# combination"): every application of crates/beam as rebar3 built it, copied
# into one fresh lib/ directory, where each application's
# combination/<app>_combination.erl runs its main/0 in a node of its own with
# ERL_LIBS holding all of them, PATH reduced to Erlang's and /usr/bin:/bin,
# WEIDA_WORKSPACE_VERSION set, and one scheduler, so that every NIF call of the
# program runs on one thread and a thread-local error record a call leaves is
# the one the next call reads. There every application with a NIF must open
# the one libweida_full of weida_native_full.
#
# Beside the programs it builds the second consumer of combination/
# (weida_consumer): it opens a library by path as a NIF's loader stub does and
# reads its records, and it lists the weida libraries the node maps. Until the
# protocol applications have their own NIFs, weida's program proves through
# it that weida's NIF shares its one instance of libweida_full with another
# consumer of that file. An application joins by having
# combination/<app>_combination.erl with main/0.
#
# Usage: combine.sh   (after every application's rebar3 compile)
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

fresh=$(mktemp -d)
trap 'rm -rf "$fresh"' EXIT
mkdir -p "$fresh/lib" "$fresh/combination"
list=$(apps)
names=
saved_ifs=$IFS
IFS='
'
for app in $list; do
    name=$(app_name "$app")
    built="$app/_build/default/lib/$name"
    [ -d "$built/ebin" ] || fail "$built is missing; run rebar3 compile in $app first"
    copy_app "$built" "$fresh/lib/$name"
    names="$names${names:+, }$name"
done
IFS=$saved_ifs

nif_host
# shellcheck disable=SC2086 # $nif_link is two words or none on purpose
cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared -I "$(erts_include)" \
    "$shared/combination/weida_consumer_nif.c" $nif_link -ldl \
    -o "$fresh/combination/weida_consumer_nif.so"
erlc -o "$fresh/combination" "$shared/combination/weida_consumer.erl"

programs=
IFS='
'
for app in $list; do
    for program in "$app"/combination/*_combination.erl; do
        [ -f "$program" ] || continue
        erlc -o "$fresh/combination" "$program"
        programs="$programs $(basename "$program" .erl)"
    done
done
IFS=$saved_ifs
[ -n "$programs" ] || fail "no application has a combination/<app>_combination.erl"

erl_bin=$(dirname "$(command -v erl)")
ran=0
for module in $programs; do
    (
        cd "$fresh"
        run env PATH="$erl_bin:/usr/bin:/bin" ERL_LIBS="$fresh/lib" \
            WEIDA_WORKSPACE_VERSION="$(workspace_version)" \
            erl +S 1:1 -noshell -pa "$fresh/combination" -run weida_consumer run "$module"
    )
    ran=$((ran + 1))
done
echo "combination: $names in one lib directory, $ran combination programs passed"
