#!/bin/sh
# Prints the workspace version, which is every application's version: each
# src/<app>.app.src has {vsn, {cmd, "sh ../shared/version.sh"}}, which
# rebar3 runs in the application's directory (README.md, "Versions"). stage.sh
# writes the version itself into a package's .app.src.
set -eu
shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"
version=$(workspace_version)
[ -n "$version" ] || fail "no [workspace.package] version in $root/Cargo.toml"
printf '%s\n' "$version"
