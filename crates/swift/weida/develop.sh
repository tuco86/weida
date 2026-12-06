#!/bin/sh
# Builds the macOS slice of CWeida.xcframework from libweida_full.a with
# cargo and runs the package's check against it (check.sh), as the
# swift-darwin-arm64 job does, on a workstation with Xcode.
#
# Usage: develop.sh                     both tiers: check.sh ci
#        develop.sh default             the unit tier: check.sh default
#        develop.sh ios                 every slice, then check.sh ios
#        develop.sh <swift test args>   one `swift test` run against the
#                                       macOS slice, e.g.
#                                       WEIDA_INTEGRATION=1 develop.sh --filter WeidaMQTTTests
#
# CARGO_TARGET_DIR is honoured, so a worktree that builds into its own
# target directory keeps doing so; SwiftPM builds into its swift/.
# WEIDA_SWIFT_LOCAL=1 makes Package.swift take the XCFramework built here at
# a release commit too (check.sh sets it as well).
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)

CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR
export WEIDA_SWIFT_LOCAL=1

case "${1:-ci}" in
    ios)
        "$dir/build-xcframework.sh"
        exec "$dir/check.sh" ios
        ;;
    ci | default)
        "$dir/build-xcframework.sh" --macos-only
        exec "$dir/check.sh" "${1:-ci}"
        ;;
    *)
        "$dir/build-xcframework.sh" --macos-only
        cd "$root"
        exec swift test --scratch-path "$CARGO_TARGET_DIR/swift" "$@"
        ;;
esac
