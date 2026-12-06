#!/bin/sh
# The Swift package's check (Package.swift at the repository root), against
# the build/CWeida.xcframework that build-xcframework.sh built: what the
# swift-darwin-arm64 job runs, and develop.sh on a workstation.
#
#   check.sh default   the unit tier: every target and test target built,
#                      `swift test`, the combination checked and run
#   check.sh ci        both tiers: the same with WEIDA_INTEGRATION=1
#   check.sh ios       the package's scheme of every target built for
#                      testing for iOS devices and the iOS simulator (needs
#                      the slices of a build-xcframework.sh without
#                      --macos-only); nothing runs on a device
#
# No target is named here: `swift test` runs every test target, the scheme
# Weida-Package holds every target, and the combination imports them all.
# SwiftPM builds into $CARGO_TARGET_DIR/swift and xcodebuild into
# $CARGO_TARGET_DIR/swift-derived-data (the workspace's target/ without
# CARGO_TARGET_DIR), beside cargo's build.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
target_dir=${CARGO_TARGET_DIR:-$root/target}
scratch="$target_dir/swift"
cd "$root"

# The combination: one program over every target, which must carry the
# archive (weida's machinery defined in it, no weida dynamic library) and
# report one version for every part.
combination() {
    bin="$(swift build --scratch-path "$scratch" --show-bin-path)/WeidaCombination"
    if otool -L "$bin" | grep -q libweida; then
        echo "$bin links a weida dynamic library:" >&2
        otool -L "$bin" >&2
        exit 1
    fi
    if [ "$(nm -g --defined-only "$bin" | grep -c ' T _weida_version$')" != 1 ]; then
        echo "$bin does not define weida_version once" >&2
        exit 1
    fi
    "$bin"
}

case "${1:-}" in
    default | ci)
        swift build --scratch-path "$scratch" --build-tests
        if [ "$1" = ci ]; then
            export WEIDA_INTEGRATION=1
        fi
        swift test --scratch-path "$scratch" --skip-build
        combination
        ;;
    ios)
        for destination in "generic/platform=iOS" "generic/platform=iOS Simulator"; do
            xcodebuild build-for-testing -quiet -scheme Weida-Package \
                -destination "$destination" \
                -derivedDataPath "$target_dir/swift-derived-data" \
                CODE_SIGNING_ALLOWED=NO
        done
        ;;
    *)
        echo "usage: $0 default|ci|ios" >&2
        exit 2
        ;;
esac
