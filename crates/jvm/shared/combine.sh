#!/bin/sh
# The combination (plans/protocol-libraries/WP-50, README.md "The
# combination"): every package's jar of crates/jvm on one class path in a
# fresh directory, where each package's combination/Combination.java runs
# with PATH reduced as package.sh does, a fresh native cache and
# WEIDA_WORKSPACE_VERSION set. There every package with a JNI library must
# open the one libweida_full of weida-native-full.
#
# A package joins by having combination/Combination.java: weida-jvm's proves
# weida opens weida-native-full's library and shares its one instance with a
# second consumer of that file; each protocol package's proves its JNI
# library shares it with weida's.
#
# Usage: combine.sh   (after every package's build.sh)
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

java_home
fresh=$(mktemp -d)
trap 'rm -rf "$fresh"' EXIT

list=$(packages)
classpath=
names=
saved_ifs=$IFS
IFS='
'
for pkg in $list; do
    jar=$(jar_of "$pkg")
    [ -f "$jar" ] || fail "$jar is missing; run the package's build.sh first"
    cp "$jar" "$fresh/"
    classpath="$classpath${classpath:+:}$(basename "$jar")"
    names="$names${names:+, }$(prop "$pkg" name)"
done
ran=0
for pkg in $list; do
    IFS=$saved_ifs
    if [ -f "$pkg/combination/Combination.java" ]; then
        script="$(prop "$pkg" name).Combination.java"
        cp "$pkg/combination/Combination.java" "$fresh/$script"
        (
            cd "$fresh"
            run env PATH="$JAVA_HOME/bin:/usr/bin:/bin" WEIDA_WORKSPACE_VERSION="$(workspace_version)" \
                java --enable-native-access=ALL-UNNAMED -Dweida.native.cache="$fresh/cache" \
                -cp "$classpath" "$script"
        )
        ran=$((ran + 1))
    fi
done
IFS=$saved_ifs
[ "$ran" -gt 0 ] || fail "no package has a combination/Combination.java"
echo "combination: $names on one class path, $ran combination programs passed"
