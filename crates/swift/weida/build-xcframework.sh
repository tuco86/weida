#!/bin/sh
# Builds build/CWeida.xcframework, the binary target CWeida of the Swift
# package (Package.swift at the repository root; docs/decisions/0046): the
# static libweida_full.a, weida and every protocol library in one archive
# (Swift links no other: two Rust archives in one binary collide), for
# macOS (arm64 and x86_64), iOS devices (arm64) and the iOS simulator
# (arm64 and x86_64), each slice with the libraries' headers and the module
# map of the C module CWeida, whose umbrella header CWeida.h includes
# weida.h and every weida_<p>.h.
#
#   build-xcframework.sh               every slice
#   build-xcframework.sh --macos-only  the aarch64-apple-darwin slice only
#   build-xcframework.sh --zip <file>  every slice, and the release asset:
#                                      CWeida.xcframework zipped into <file>
#
# The headers are crates/weida-full-c/include/'s copies, checked against each
# C crate's own (its header.sh --verify) before they are used; weida_easy.h,
# a C convenience layer and no library, stays out. libweida_full.a is not
# one of weida-full-c's crate types (crates/weida-full-c/Cargo.toml), so each
# slice is built with `cargo rustc --crate-type staticlib`, which also prints
# the system libraries the archive needs: they must be $native_libs below,
# which Package.swift's linker settings mirror. Needs Xcode (xcodebuild, the
# iOS SDKs ring's C code compiles against) and runs from anywhere; the cargo
# target directory is CARGO_TARGET_DIR or the workspace's target/.
#
# The same sources and toolchains give the same bytes in any checkout and in
# the CI, which the release relies on (`release.sh prepare` pins the zip's
# checksum in Package.swift, and the publish-swift job uploads only a zip it
# built with that checksum): the archives carry no path of this machine (the
# cargo home and the toolchain's library sources are remapped; the workspace's
# own sources are relative already), the slices of Info.plist are sorted
# (xcodebuild lists them in a changing order), and the zip has fixed times
# and modes in path order (xcframework.py).
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
target_dir=${CARGO_TARGET_DIR:-$root/target}
build="$here/build"
include="$root/crates/weida-full-c/include"

# What `--print native-static-libs` names for every Apple target. Package.swift
# links iconv; libSystem, libc and libm are linked anyway.
native_libs="-liconv -lSystem -lc -lm"

macos_only=false
zip=
case "${1:-}" in
    "") ;;
    --macos-only) macos_only=true ;;
    --zip)
        [ $# = 2 ] || { echo "usage: $0 --zip <file>" >&2; exit 2; }
        zip=$2
        ;;
    *) echo "usage: $0 [--macos-only | --zip <file>]" >&2; exit 2 ;;
esac

if $macos_only; then
    targets="aarch64-apple-darwin"
else
    targets="aarch64-apple-darwin x86_64-apple-darwin aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-ios"
fi

"$root/crates/weida-full-c/header.sh" --verify

# shellcheck disable=SC2086 # the target list is split on purpose
rustup target add $targets

# The deployment targets match Package.swift's platforms, so the objects
# ring's C code compiles to do not ask for a newer OS than the package.
export MACOSX_DEPLOYMENT_TARGET=13.0
export IPHONEOS_DEPLOYMENT_TARGET=16.0

# The paths rustc would write into the archives (panic locations of the
# dependencies' and of std's generic code), remapped to fixed ones. With
# --target, these flags reach the target's crates only, not build scripts
# and proc macros, whose host artifacts the workspace's other builds share.
cargo_home=${CARGO_HOME:-$HOME/.cargo}
sysroot=$(cd "$root" && rustc --print sysroot)
commit=$(cd "$root" && rustc -vV | sed -n 's/^commit-hash: //p')
CARGO_ENCODED_RUSTFLAGS=$(printf '%s\037%s' \
    "--remap-path-prefix=$cargo_home=/cargo" \
    "--remap-path-prefix=$sysroot/lib/rustlib/src/rust=/rustc/$commit")
export CARGO_ENCODED_RUSTFLAGS

log=$(mktemp)
trap 'rm -f "$log" "$log.status"' EXIT
for t in $targets; do
    # cargo replays the note of a fresh build, so it is there every time.
    { status=0
        (cd "$root" && cargo rustc --color never --release --locked -p weida-full-c --lib \
            --crate-type staticlib --target "$t" -- --print native-static-libs) 2>&1 || status=$?
        echo "$status" >"$log.status"; } | tee "$log"
    [ "$(cat "$log.status")" = 0 ] || exit 1
    printed=$(sed -n 's/^note: native-static-libs: //p' "$log")
    if [ "$printed" != "$native_libs" ]; then
        echo "libweida_full.a for $t needs \"$printed\", not \"$native_libs\":" \
            "update native_libs here and the linker settings in Package.swift" >&2
        exit 1
    fi
done

lib() {
    echo "$target_dir/$1/release/libweida_full.a"
}

rm -rf "$build/headers" "$build/lib" "$build/CWeida.xcframework"
mkdir -p "$build/headers" "$build/lib/macos" "$build/lib/ios" "$build/lib/ios-simulator"
umbrella="$build/headers/CWeida.h"
echo "/* The C module CWeida: every library of libweida_full.a (build-xcframework.sh). */" >"$umbrella"
for header in "$include/weida.h" "$include"/weida_*.h; do
    name=$(basename "$header")
    [ "$name" = weida_easy.h ] && continue
    cp "$header" "$build/headers/"
    echo "#include \"$name\"" >>"$umbrella"
done
cat >"$build/headers/module.modulemap" <<'EOF'
module CWeida {
    umbrella header "CWeida.h"
    link "weida_full"
    export *
}
EOF

if $macos_only; then
    cp "$(lib aarch64-apple-darwin)" "$build/lib/macos/libweida_full.a"
    xcodebuild -create-xcframework \
        -library "$build/lib/macos/libweida_full.a" -headers "$build/headers" \
        -output "$build/CWeida.xcframework"
else
    lipo -create "$(lib aarch64-apple-darwin)" "$(lib x86_64-apple-darwin)" \
        -output "$build/lib/macos/libweida_full.a"
    cp "$(lib aarch64-apple-ios)" "$build/lib/ios/libweida_full.a"
    lipo -create "$(lib aarch64-apple-ios-sim)" "$(lib x86_64-apple-ios)" \
        -output "$build/lib/ios-simulator/libweida_full.a"
    xcodebuild -create-xcframework \
        -library "$build/lib/macos/libweida_full.a" -headers "$build/headers" \
        -library "$build/lib/ios/libweida_full.a" -headers "$build/headers" \
        -library "$build/lib/ios-simulator/libweida_full.a" -headers "$build/headers" \
        -output "$build/CWeida.xcframework"
fi
python3 "$here/xcframework.py" normalize "$build/CWeida.xcframework"
echo "built $build/CWeida.xcframework"
if [ -n "$zip" ]; then
    rm -f "$zip"
    python3 "$here/xcframework.py" zip "$build" CWeida.xcframework "$zip"
    echo "zipped it into $zip"
fi
