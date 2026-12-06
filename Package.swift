// swift-tools-version: 6.2
// weida for Swift (docs/libraries/weida-swift.md): one package at the
// repository root, its sources under crates/swift/weida. Every target links
// the C module CWeida, an XCFramework of the static libweida_full.a that
// crates/swift/weida/build-xcframework.sh builds into build/; WeidaCore is
// what the Swift targets share (its README.md is the contract a target
// follows). Swift 6.2 is the oldest compiler that knows `SendableMetatype`,
// which WeidaCore's `Library` refines.

import PackageDescription

let root = "crates/swift/weida"

/// The XCFramework of a release, as SwiftPM fetches it for a package that
/// depends on a version: `crates/swift/weida/release.sh prepare` writes it
/// into the release commit and `release.sh dev` sets it back to nil in the
/// `-dev` bump (AGENTS.md, "Version cycle"). With nil, and with
/// `WEIDA_SWIFT_LOCAL=1` in the environment (check.sh, develop.sh and the CI
/// set it), CWeida is the XCFramework this checkout built
/// (build-xcframework.sh); otherwise, as for a dependency SwiftPM checked out
/// at a release tag, it is the release's asset, which SwiftPM checks against
/// the checksum. The switch is the environment, not whether the build exists,
/// because SwiftPM caches a manifest's result by its text and environment and
/// would not see the build appear. release.sh rewrites the line below, which
/// stays one line.
let release: (url: String, checksum: String)? = (url: "https://git.doodleshnookie.net/tuco86/weida/releases/download/v0.1.0-alpha.18/CWeida.xcframework.zip", checksum: "05a326339d19b3c4cb2d85a4cca2721a966113e8cd83bd27a8d12d11f62209e1")

let cweida: Target =
    if let release, Context.environment["WEIDA_SWIFT_LOCAL"] != "1" {
        .binaryTarget(name: "CWeida", url: release.url, checksum: release.checksum)
    } else {
        .binaryTarget(name: "CWeida", path: "\(root)/build/CWeida.xcframework")
    }

/// The protocol targets, one name per protocol library of libweida_full.a.
/// A name `<P>` here is the product and target `Weida<P>` over WeidaCore,
/// its sources in `Sources/Weida<P>/`, its tests (target `Weida<P>Tests`,
/// over WeidaTestSupport) in `Tests/Weida<P>Tests/`, and a part of
/// WeidaCombination; the CI's job finds all of it with no edit.
let protocols: [String] = [
    "MQTT",
    "NATS",
    "AMQP",
    "NNG",
    "ZMQ",
    "HTTP",
]

/// Each protocol's target and test target.
let protocolTargets: [Target] = protocols.flatMap { p -> [Target] in
    [
        .target(
            name: "Weida\(p)",
            dependencies: ["WeidaCore", "CWeida"],
            path: "\(root)/Sources/Weida\(p)"
        ),
        .testTarget(
            name: "Weida\(p)Tests",
            dependencies: [.target(name: "Weida\(p)"), "WeidaCore", "CWeida", "WeidaTestSupport"],
            path: "\(root)/Tests/Weida\(p)Tests"
        ),
    ]
}

let protocolProducts: [Product] = protocols.map { p in
    .library(name: "Weida\(p)", targets: ["Weida\(p)"])
}

let combinationDependencies: [Target.Dependency] = ["Weida"] + protocols.map { p in
    .target(name: "Weida\(p)")
}

let package = Package(
    name: "Weida",
    platforms: [.macOS(.v13), .iOS(.v16)],
    products: [.library(name: "Weida", targets: ["Weida"])] + protocolProducts,
    targets: [
        cweida,
        // The system libraries libweida_full.a needs, as `cargo rustc -p
        // weida-full-c --lib --crate-type staticlib -- --print
        // native-static-libs` names them for every Apple target (`-liconv
        // -lSystem -lc -lm`; build-xcframework.sh checks the list):
        // libSystem, libc and libm are linked anyway.
        .target(
            name: "WeidaCore",
            dependencies: ["CWeida"],
            path: "\(root)/Sources/WeidaCore",
            exclude: ["README.md"],
            linkerSettings: [.linkedLibrary("iconv")]
        ),
        .target(name: "Weida", dependencies: ["WeidaCore", "CWeida"], path: "\(root)/Sources/Weida"),
        // One program over every target, proving that the one archive
        // serves them all (check.sh runs and inspects it).
        .executableTarget(
            name: "WeidaCombination",
            dependencies: combinationDependencies,
            path: "\(root)/Sources/WeidaCombination"
        ),
        // What the test targets share: the tier switch, waits, a scripted
        // peer's listener and TLS material (no product; its Support.swift
        // says what it holds).
        .target(name: "WeidaTestSupport", path: "\(root)/Tests/WeidaTestSupport"),
        .testTarget(
            name: "WeidaCoreTests",
            dependencies: ["WeidaCore", "CWeida"],
            path: "\(root)/Tests/WeidaCoreTests"
        ),
        .testTarget(
            name: "WeidaTests",
            dependencies: ["Weida", "WeidaCore", "CWeida"],
            path: "\(root)/Tests/WeidaTests"
        ),
    ] + protocolTargets
)
