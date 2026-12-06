#!/bin/sh
# /// ci
# on = ["push main", "tag v*", "nightly"]
# platform = "darwin-arm64"
# timeout_minutes = 60
# ///
# weida for Swift (docs/libraries/weida-swift.md; Package.swift at the
# repository root, the sources in crates/swift/weida) on atik's host, which
# has Xcode. The XCFramework CWeida is built from libweida_full.a: a push
# builds its aarch64-apple-darwin slice and runs check.sh's unit tier (every
# test target, the combination of every target); the nightly and a release
# tag build every slice (macOS, iOS devices, the iOS simulator), run both
# tiers, and build the package's scheme of every target for testing for iOS
# and the simulator, which links libweida_full.a into each test bundle and
# so proves those slices link. No iOS device or simulator runs the tests. A
# new target of Package.swift needs no edit here. Needs Xcode with the iOS
# platform (`xcodebuild -downloadPlatform iOS`), which a generic iOS
# destination asks for.
set -eu
. "$CI_WORKSPACE/.zeughaus-ci/build.sh"
cargo_env

package=crates/swift/weida
case $(tier) in
    ci)
        step "$package/build-xcframework.sh"
        step "$package/check.sh" ci
        step "$package/check.sh" ios
        ;;
    *)
        step "$package/build-xcframework.sh" --macos-only
        step "$package/check.sh" default
        ;;
esac
