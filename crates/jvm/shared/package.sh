#!/bin/sh
# Proves that a package's jar works on its own (README.md, "The package
# contract"): copies it, with weida-jvm-core's jar that every other package
# needs, into a fresh directory; checks the natives it carries (a package
# with a native library carries native/<platform>/lib<library> and, with
# src/main/c, lib<library>_jni, each with its .sha256; weida-jvm-core
# carries none); and runs its smoke/Smoke.java there, when it has one, with
# PATH reduced to $JAVA_HOME/bin:/usr/bin:/bin, so no Rust toolchain is in
# reach, and WEIDA_WORKSPACE_VERSION set. The natives load from the jar into
# the default cache directory (weida-jvm-core's Natives), as an
# application's do.
#
# Usage: package.sh <package-dir>   (after the package's build.sh)
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 1 ] || {
    echo "usage: package.sh <package-dir>" >&2
    exit 2
}
pkg=$(cd "$1" && pwd)
java_home
name=$(prop "$pkg" name)
library=$(prop "$pkg" library)
platform=$(host_platform)
ext=$(library_ext)
jar=$(jar_of "$pkg")
[ -f "$jar" ] || fail "$jar is missing; run the package's build.sh first"

fresh=$(mktemp -d)
trap 'rm -rf "$fresh"' EXIT
cp "$jar" "$fresh/"
classpath=$(basename "$jar")
if [ "$pkg" != "$core" ]; then
    cp "$(jar_of "$core")" "$fresh/"
    classpath="$classpath:$(basename "$(jar_of "$core")")"
fi

found=$("$JAVA_HOME/bin/jar" --list --file "$jar" | grep '^native/.' | grep -v '/$' | sort || true)
want=
if [ -n "$library" ]; then
    want="native/$platform/lib$library.$ext native/$platform/lib$library.$ext.sha256"
    if [ -d "$pkg/src/main/c" ]; then
        want="$want native/$platform/lib${library}_jni.$ext native/$platform/lib${library}_jni.$ext.sha256"
    fi
fi
want=$(printf '%s\n' $want | grep . | sort || true)
if [ "$found" != "$want" ]; then
    fail "$(basename "$jar") carries [$(echo $found)], not [$(echo $want)]"
fi
echo "$(basename "$jar") carries [$(echo $found)]"

if [ -f "$pkg/smoke/Smoke.java" ]; then
    mkdir "$fresh/smoke"
    cp "$pkg/smoke/Smoke.java" "$fresh/smoke/"
    (
        cd "$fresh"
        PATH="$JAVA_HOME/bin:/usr/bin:/bin" WEIDA_WORKSPACE_VERSION=$(workspace_version) \
            java --enable-native-access=ALL-UNNAMED -cp "$classpath" smoke/Smoke.java
    )
fi
