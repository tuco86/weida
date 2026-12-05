#!/bin/sh
# What a developer runs for one package of crates/jvm: builds its C library
# with cargo (the crate= of its package.properties), the package against it,
# and runs its tests.
#
# Usage: develop.sh <package-dir> [unit|all]   (default: all)
#
# CARGO_TARGET_DIR is honoured, so a worktree that builds into its own target
# directory keeps doing so. The JUnit console jar is downloaded into
# $CARGO_TARGET_DIR/jvm/ when JUNIT_CONSOLE_JAR is unset and it is missing
# there: the version and sha256 .zeughaus-ci/jvm.Containerfile pins.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -ge 1 ] && [ $# -le 2 ] || {
    echo "usage: develop.sh <package-dir> [unit|all]" >&2
    exit 2
}
pkg=$(cd "$1" && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

junit_version=6.1.3
junit_sha256=e62b96ac475dbcde8599ea905d088f65d90778f86e259b856a49fa5c4ea256ec

if [ -z "${JUNIT_CONSOLE_JAR:-}" ]; then
    JUNIT_CONSOLE_JAR="$CARGO_TARGET_DIR/jvm/junit-platform-console-standalone-$junit_version.jar"
    if [ ! -f "$JUNIT_CONSOLE_JAR" ]; then
        mkdir -p "$CARGO_TARGET_DIR/jvm"
        curl -fsSLo "$JUNIT_CONSOLE_JAR.part" \
            "https://repo1.maven.org/maven2/org/junit/platform/junit-platform-console-standalone/$junit_version/junit-platform-console-standalone-$junit_version.jar"
        [ "$(sha256_hex "$JUNIT_CONSOLE_JAR.part")" = "$junit_sha256" ] ||
            fail "the downloaded JUnit jar does not have the sha256 $junit_sha256"
        mv "$JUNIT_CONSOLE_JAR.part" "$JUNIT_CONSOLE_JAR"
    fi
fi
export JUNIT_CONSOLE_JAR

crate=$(prop "$pkg" crate)
if [ -n "$crate" ]; then
    (cd "$root" && cargo build --release --locked -p "$(awk -F'"' '/^name *=/ { print $2; exit }' "$root/$crate/Cargo.toml")")
fi
WEIDA_LIB_DIR="$CARGO_TARGET_DIR/release" "$pkg/build.sh"
"$pkg/test.sh" "${2:-all}"
