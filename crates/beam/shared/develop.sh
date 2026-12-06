#!/bin/sh
# What a developer runs for one application of crates/beam: builds its C
# library with cargo (the crate its c_src/build.sh names), the application
# against it with rebar3, and runs its EUnit tests and its smoke.
#
# Usage: develop.sh <app-dir> [unit|all]   (default: all, both tiers and
#                                           both parts of the smoke)
#
# CARGO_TARGET_DIR is honoured, so a worktree that builds into its own target
# directory keeps doing so.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -ge 1 ] && [ $# -le 2 ] || {
    echo "usage: develop.sh <app-dir> [unit|all]" >&2
    exit 2
}
app=$(cd "$1" && pwd)
case ${2:-all} in
    unit | all) tier=${2:-all} ;;
    *)
        echo "usage: develop.sh <app-dir> [unit|all]" >&2
        exit 2
        ;;
esac

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR
WEIDA_LIB_DIR="$CARGO_TARGET_DIR/release"
export WEIDA_LIB_DIR

# The C crate is the last word of the shared build's call in c_src/build.sh.
if [ -f "$app/c_src/build.sh" ]; then
    crate=$(awk '/^exec .*shared\/build\.sh/ { print $NF }' "$app/c_src/build.sh")
    [ -f "$root/$crate/Cargo.toml" ] || fail "$app/c_src/build.sh names no C crate ($crate)"
    (cd "$root" && cargo build --release --locked -p "$(awk -F'"' '/^name *=/ { print $2; exit }' "$root/$crate/Cargo.toml")")
fi

cd "$app"
rebar3 compile
modules=$(test_modules "$app" unit)
if [ "$tier" = all ]; then
    modules="$modules${modules:+,}$(test_modules "$app" io)"
    modules=${modules%,}
fi
if [ -n "$modules" ]; then
    rebar3 eunit --module="$modules"
fi
if [ -f smoke.exs ]; then
    ERL_LIBS=$(erl_libs "$app") WEIDA_WORKSPACE_VERSION=$(workspace_version) elixir smoke.exs
    if [ "$tier" = all ]; then
        ERL_LIBS=$(erl_libs "$app") WEIDA_WORKSPACE_VERSION=$(workspace_version) elixir smoke.exs full
    fi
fi
