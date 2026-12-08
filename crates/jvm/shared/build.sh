#!/bin/sh
# The build of every package in crates/jvm (README.md, "The package
# contract"): <package-dir>/build/<name>.jar, its classes compiled for
# Java 17 with the workspace version as Implementation-Version and, for a
# package with a native library, that library of $WEIDA_LIB_DIR and its JNI
# library (src/main/c, compiled here with the system C compiler) as the
# resources native/<platform>/<file>, each with <file>.sha256 beside it
# (weida-jvm-core's Natives). The JNI library is the package's sources, the
# shared ones of src/, the generated kind tables and the loader stub of the
# library's C crate, with <LIBRARY>_DYN_EXPECTED_VERSION the workspace
# version; it does not link the library, which it opens at run time.
#
# Every package but weida-jvm-core compiles against weida-jvm-core's jar,
# built first when it is missing or older than one of its sources.
#
# Usage: [WEIDA_LIB_DIR=<dir with lib<library>.so or .dylib>] build.sh <package-dir>
# JAVA_HOME is taken from the environment, or derived from javac on PATH.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 1 ] || {
    echo "usage: [WEIDA_LIB_DIR=<dir>] build.sh <package-dir>" >&2
    exit 2
}
pkg=$(cd "$1" && pwd)
java_home
name=$(prop "$pkg" name)
library=$(prop "$pkg" library)
version=$(workspace_version)
[ -n "$version" ] || fail "no [workspace.package] version in $root/Cargo.toml"
platform=$(host_platform)
ext=$(library_ext)
build="$pkg/build"

classpath=
if [ "$pkg" != "$core" ]; then
    core_jar=$(jar_of "$core")
    if [ ! -f "$core_jar" ] ||
        [ -n "$(find "$core/src/main" "$shared/build.sh" "$shared/tools.sh" -newer "$core_jar" | head -n 1)" ]; then
        "$shared/build.sh" "$core"
    fi
    classpath=$core_jar
fi

rm -rf "$build/classes" "$build/generated" "$build/resources" "$build/$name.jar"
mkdir -p "$build/classes" "$build/resources"
generate "$pkg" "$build/generated"

natives="$build/resources/native/$platform"
if [ -n "$library" ]; then
    [ -n "${WEIDA_LIB_DIR:-}" ] || fail "set WEIDA_LIB_DIR to the directory holding lib$library.$ext"
    [ -f "$WEIDA_LIB_DIR/lib$library.$ext" ] || fail "$WEIDA_LIB_DIR/lib$library.$ext does not exist"
    mkdir -p "$natives"
    cp "$WEIDA_LIB_DIR/lib$library.$ext" "$natives/"
fi
if [ -d "$pkg/src/main/c" ]; then
    case $(uname -s) in
        Darwin)
            os_include=darwin
            # The macOS SDK of the selected developer directory, as rustc picks
            # it: without it cc takes xcrun's default SDK, which can be a newer
            # CommandLineTools SDK whose .tbd files that toolchain's ld cannot
            # read.
            if [ -z "${SDKROOT:-}" ]; then
                SDKROOT=$(xcrun --sdk macosx --show-sdk-path)
                export SDKROOT
            fi
            ;;
        *) os_include=linux ;;
    esac
    jni_compile cc "$pkg" "$build/generated" "$natives/lib${library}_jni.$ext" \
        -I "$JAVA_HOME/include" -I "$JAVA_HOME/include/$os_include"
    no_weida_needed "$natives/lib${library}_jni.$ext"
fi
# The jar's Linux natives carry no symbol table: it is a third of their size.
if [ -d "$natives" ] && [ "$ext" = so ]; then
    strip --strip-unneeded "$natives"/*.so
fi
if [ -d "$natives" ]; then
    for f in "$natives"/*."$ext"; do
        sha256_hex "$f" >"$f.sha256"
    done
fi

find "$pkg/src/main/java" "$build/generated/java" -name '*.java' >"$build/sources.txt"
# shellcheck disable=SC2086 # the class path option is two words or none
"$JAVA_HOME/bin/javac" --release 17 -Xlint:all -Werror ${classpath:+-cp "$classpath"} \
    -d "$build/classes" @"$build/sources.txt"

printf 'Implementation-Title: %s\nImplementation-Version: %s\n' "$name" "$version" >"$build/manifest.txt"
"$JAVA_HOME/bin/jar" --create --file "$build/$name.jar" --manifest "$build/manifest.txt" \
    -C "$build/classes" . -C "$build/resources" .
echo "built $build/$name.jar ($version)${library:+ with $platform natives of lib$library}"
