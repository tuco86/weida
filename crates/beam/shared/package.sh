#!/bin/sh
# Proves that an application works as its package (README.md, "The
# application contract"): stages it (stage.sh) into a fresh directory, with
# the weida applications it depends on (its _checkouts/) staged as its
# checkouts; lists the natives it carries for this platform; compiles it with
# rebar3 and no WEIDA_LIB_DIR, so its c_src/build.sh only takes the prebuilt
# priv/<platform>/; and runs its smoke.exs there, both parts, with ERL_LIBS
# holding what it compiled, PATH reduced to Erlang's and Elixir's
# directories and /usr/bin:/bin, so no Rust toolchain is in reach, and
# WEIDA_WORKSPACE_VERSION set.
#
# Usage: package.sh <app-dir>   (after the application's rebar3 compile with
#                                WEIDA_LIB_DIR set, which built its priv/)
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 1 ] || {
    echo "usage: package.sh <app-dir>" >&2
    exit 2
}
app=$(cd "$1" && pwd)
name=$(app_name "$app")
[ -n "$name" ] || fail "$app has no src/<name>.app.src"
platform=$(host_platform)

fresh=$(mktemp -d)
trap 'rm -rf "$fresh"' EXIT
sh "$shared/stage.sh" "$app" "$fresh"
pkg="$fresh/$name"
for dep in "$app"/_checkouts/*; do
    [ -e "$dep" ] || continue
    mkdir -p "$pkg/_checkouts"
    sh "$shared/stage.sh" "$beam/$(basename "$dep")" "$pkg/_checkouts"
done

if [ -d "$pkg/priv" ]; then
    [ -d "$pkg/priv/$platform" ] || fail "$name carries no priv/$platform"
    echo "$name carries priv/$platform: $(cd "$pkg/priv/$platform" && ls | tr '\n' ' ')"
fi
(cd "$pkg" && env -u WEIDA_LIB_DIR rebar3 compile)

if [ -f "$app/smoke.exs" ]; then
    cp "$app/smoke.exs" "$fresh/"
    path="$(dirname "$(command -v erl)"):$(dirname "$(command -v elixir)"):/usr/bin:/bin"
    for part in "" full; do
        (
            cd "$fresh"
            # shellcheck disable=SC2086 # $part is one word or none on purpose
            env PATH="$path" ERL_LIBS="$(erl_libs "$pkg")" WEIDA_WORKSPACE_VERSION="$(workspace_version)" \
                elixir smoke.exs $part
        )
    done
fi
