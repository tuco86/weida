#!/bin/sh
# The tests of a package in crates/jvm (README.md, "The package contract"):
# compiles src/test/java with the shared test code of testing/ against the
# package's jar (and weida-jvm-core's), and runs them with the JUnit Platform
# Console Standalone jar in $JUNIT_CONSOLE_JAR, -Xcheck:jni on. The natives
# load from the jar as an application's would, extracted into the package's
# build/cache. JUnit's extension autodetection is on, so the shared
# StillWaiting extension reports every test that runs past its expected time;
# no test has a time limit (AGENTS.md).
#
# Usage: test.sh <package-dir> [unit|all]   unit (the default) leaves out
#                                           the tests tagged io
# Needs the package's build.sh first. A package without src/test/java has
# no tests to run.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -ge 1 ] && [ $# -le 2 ] || {
    echo "usage: test.sh <package-dir> [unit|all]" >&2
    exit 2
}
pkg=$(cd "$1" && pwd)
case ${2:-unit} in
    unit) filter="--exclude-tag io" ;;
    all) filter= ;;
    *)
        echo "usage: test.sh <package-dir> [unit|all]" >&2
        exit 2
        ;;
esac

name=$(prop "$pkg" name)
if [ ! -d "$pkg/src/test/java" ]; then
    echo "test.sh: $name has no tests"
    exit 0
fi
if [ -z "${JUNIT_CONSOLE_JAR:-}" ] || [ ! -f "$JUNIT_CONSOLE_JAR" ]; then
    fail "set JUNIT_CONSOLE_JAR to junit-platform-console-standalone.jar"
fi
java_home

jar=$(jar_of "$pkg")
[ -f "$jar" ] || fail "$jar is missing; run the package's build.sh first"
classpath=$jar
[ "$pkg" = "$core" ] || classpath="$classpath:$(jar_of "$core")"

tests="$pkg/build/test-classes"
# A fresh cache each run, so the run extracts the natives of this build.
rm -rf "$tests" "$pkg/build/cache"
mkdir -p "$tests"
find "$pkg/src/test/java" "$shared/testing" -name '*.java' >"$pkg/build/test-sources.txt"
"$JAVA_HOME/bin/javac" --release 17 -Xlint:all -Werror -cp "$classpath:$JUNIT_CONSOLE_JAR" \
    -d "$tests" @"$pkg/build/test-sources.txt"
cp -R "$shared/testing/META-INF" "$tests/"

# shellcheck disable=SC2086 # $filter is two words or none on purpose
"$JAVA_HOME/bin/java" -Xcheck:jni --enable-native-access=ALL-UNNAMED \
    -Dweida.native.cache="$pkg/build/cache" \
    -jar "$JUNIT_CONSOLE_JAR" execute --disable-banner --fail-if-no-tests \
    --config=junit.jupiter.extensions.autodetection.enabled=true \
    --class-path "$classpath:$tests" --scan-class-path "$tests" $filter
