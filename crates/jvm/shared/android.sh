#!/bin/sh
# Every package of crates/jvm for Android (docs/libraries/weida-jvm.md
# section 5), by the package contract of README.md, so a new package needs no
# job edit: android-libweida calls it.
#
# 1. The C library of every package that bundles one (library= and crate= of
#    its package.properties), cross-built with cargo-ndk for the four ABIs
#    at API 24 in one cargo invocation.
# 2. Per package and ABI: that library and, with src/main/c, its JNI library
#    compiled with the NDK's clang against it (jni.h from the NDK's sysroot,
#    the generated kind tables, the loader stub); every library checked for
#    its ELF machine, and every JNI library for having no NEEDED entry for a
#    weida library (it opens its library at run time).
# 3. Every package's Java sources, with the generated ones, compiled at
#    language level 8 against API 24's android.jar, which fails on any class
#    or method API 24 lacks (weida-jvm-core first, the others against it).
#    Level 8: javac compiles for 9 and up only against a modular platform,
#    which android.jar is not.
#
# It hands on, per package, what its AAR is made of:
#   <out-dir>/android/<name>/jni/<abi>/lib<library>.so and lib<library>_jni.so
#   <out-dir>/android/<name>/classes.jar   the Java 8 classes
#
# Usage: android.sh <out-dir>
# Needs ANDROID_HOME (with platforms/android-24), ANDROID_NDK_HOME, cargo-ndk
# and the Rust targets of the four ABIs; CARGO_TARGET_DIR is honoured.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

[ $# -eq 1 ] || {
    echo "usage: android.sh <out-dir>" >&2
    exit 2
}
mkdir -p "$1"
out=$(cd "$1" && pwd)
java_home
api=24
android_jar="$ANDROID_HOME/platforms/android-$api/android.jar"
[ -f "$android_jar" ] || fail "$android_jar does not exist"
ndk_bin="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/$(uname -s | tr '[:upper:]' '[:lower:]')-x86_64/bin"
# abi:clang target:readelf machine
abis="arm64-v8a:aarch64-linux-android:AArch64 armeabi-v7a:armv7a-linux-androideabi:ARM x86_64:x86_64-linux-android:X86-64 x86:i686-linux-android:80386"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

list=$(packages)
saved_ifs=$IFS
IFS='
'
set --
for pkg in $list; do
    crate=$(prop "$pkg" crate)
    if [ -n "$crate" ]; then
        set -- "$@" -p "$(awk -F'"' '/^name *=/ { print $2; exit }' "$root/$crate/Cargo.toml")"
    fi
done
IFS=$saved_ifs

if [ $# -gt 0 ]; then
    (cd "$root" && run cargo ndk --platform "$api" -t arm64-v8a -t armeabi-v7a -t x86_64 -t x86 \
        -o "$work/jniLibs" build --release --locked "$@")
fi

IFS='
'
for pkg in $list; do
    IFS=$saved_ifs
    name=$(prop "$pkg" name)
    library=$(prop "$pkg" library)
    printf '\n== package %s\n' "$name"
    generate "$pkg" "$work/$name/generated"

    if [ -n "$library" ]; then
        for row in $abis; do
            abi=${row%%:*} rest=${row#*:}
            triple=${rest%%:*} machine=${rest#*:}
            dir="$out/android/$name/jni/$abi"
            mkdir -p "$dir"
            cp "$work/jniLibs/$abi/lib$library.so" "$dir/"
            if [ -d "$pkg/src/main/c" ]; then
                run jni_compile "$ndk_bin/${triple}${api}-clang" "$pkg" "$work/$name/generated" \
                    "$dir/lib${library}_jni.so"
                no_weida_needed "$dir/lib${library}_jni.so" "$ndk_bin/llvm-readelf"
            fi
            "$ndk_bin/llvm-strip" --strip-unneeded "$dir"/*.so
            for so in "$dir"/*.so; do
                "$ndk_bin/llvm-readelf" -h "$so" | grep -q "Machine:.*$machine" ||
                    fail "$so is no $machine ELF file"
                echo "$so: $machine"
            done
        done
    fi

    classes="$work/$name/classes"
    mkdir -p "$classes"
    find "$pkg/src/main/java" "$work/$name/generated/java" -name '*.java' >"$work/$name/sources.txt"
    classpath=
    [ "$pkg" = "$core" ] || classpath="$work/$(prop "$core" name)/classes"
    # shellcheck disable=SC2086 # the class path option is two words or none
    run "$JAVA_HOME/bin/javac" -source 8 -target 8 -Xlint:all,-options -Werror \
        -bootclasspath "$android_jar" ${classpath:+-cp "$classpath"} -d "$classes" @"$work/$name/sources.txt"
    mkdir -p "$out/android/$name"
    "$JAVA_HOME/bin/jar" --create --file "$out/android/$name/classes.jar" -C "$classes" .
    echo "handed on $out/android/$name"
done
IFS=$saved_ifs
