#!/bin/sh
# The Swift package's release (docs/libraries/weida-swift.md, "Publishing"):
# the XCFramework CWeida as the release asset CWeida.xcframework.zip, whose
# URL and checksum Package.swift's `release` names at the release tag, where
# SwiftPM reads them.
#
# Usage: release.sh prepare <version>   before the release commit
#        release.sh dev                 in the -dev bump
#        release.sh dry-run <out>       what a manual run of publish-swift does
#        release.sh publish <out>       what publish-swift does for a v* tag
#
# prepare: <version> must be Cargo.toml's (the release's, without -dev).
#   Builds every slice and the zip (build-xcframework.sh --zip), and writes
#   the asset's URL and its checksum into Package.swift's `release`: the
#   release commit is then one `git commit` away (AGENTS.md, "Version cycle").
#   The zip is byte-reproducible, so the publish-swift job's own build of the
#   release commit gives the same checksum; a dry run of publish-swift
#   (run_jobs) on the prepared tree checks that before the tag.
# dev: sets `release` back to nil, so a development checkout uses the
#   XCFramework it builds.
# dry-run and publish, in <out>:
#   1. assets/v<version>/CWeida.xcframework.zip, built as prepare builds it,
#      holding the slices of macOS (arm64, x86_64), iOS devices (arm64) and
#      the iOS simulator (arm64, x86_64); and the GitHub client
#      crates/github-release, which a dry run builds too.
#   2. Its checksum against Package.swift's `release`: publish needs them
#      equal, and so does a dry run of a prepared tree; a dry run of a
#      development tree (`release` nil) pins this build for the test below.
#   3. The consumer test, as a package with no Rust and no weida checkout
#      would use a release: a git repository of this checkout's tree (its
#      tracked and unignored files, as run_jobs snapshots it), the pin
#      applied and tagged v<version>; a local HTTP server with the asset; a
#      consumer package in a fresh directory with a fresh HOME and SwiftPM
#      caches that depends on https://github.com/tuco86/weida.git at
#      exactly <version>, with SwiftPM mirrors from that URL to the
#      repository and from the asset's URL to the server, and imports every
#      library product of Package.swift; `swift build -c release` resolves
#      the binary target from the server, checks its checksum, and the
#      program runs (a request and its reply through Weida, every product's
#      version weida's).
#   dry-run then prints what a release would upload and stops: it contacts
#   neither remote and needs no token. publish (a v* tag of the workspace
#   version, FORGEJO_RELEASE_TOKEN and GITHUB_RELEASE_TOKEN set) pushes the
#   tag v<version> of the forge to GitHub, where SwiftPM reads Package.swift
#   at it (crates/github-release/remotes.sh: left when GitHub has it, refused
#   when GitHub has another), and makes the GitHub release of v<version>
#   hold the asset (crates/github-release, -pinned: Package.swift at the tag
#   names its checksum, so an asset with other bytes is refused, one with the
#   same bytes left).
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

. "$root/crates/github-release/remotes.sh"
repository=$github_url
downloads=${github_url%.git}/releases/download
asset=CWeida.xcframework.zip
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$root/Cargo.toml" | head -1)
tag=v$version
url="$downloads/$tag/$asset"
# The one line of Package.swift that names the release's asset.
release_decl='let release: (url: String, checksum: String)? ='

step() {
    printf '\n== %s\n' "$*"
    "$@"
}

usage() {
    echo "usage: release.sh prepare <version> | dev | dry-run <out> | publish <out>" >&2
    exit 2
}

# set_release <Package.swift> <value>: the value of `release`, a Swift
# expression; the line must be there once.
set_release() {
    [ "$(grep -c "^$release_decl " "$1")" = 1 ] ||
        { echo "release.sh: $1 has no single line '$release_decl ...'" >&2; exit 1; }
    sed "s|^$release_decl .*\$|$release_decl $2|" "$1" >"$1.new"
    mv "$1.new" "$1"
}

# pinned <Package.swift>: "<url> <checksum>" of `release`, empty for nil.
pinned() {
    sed -n "s|^$release_decl (url: \"\(.*\)\", checksum: \"\([0-9a-f]*\)\")\$|\1 \2|p" "$1"
}

checksum() {
    swift package compute-checksum "$1"
}

[ $# -ge 1 ] || usage
mode=$1
case $mode in
    prepare)
        [ $# = 2 ] || usage
        if [ "$2" != "$version" ]; then
            echo "release.sh: $2 is not Cargo.toml's version $version; bump the workspace first" >&2
            exit 1
        fi
        case $version in *-dev)
            echo "release.sh: $version is a development version" >&2
            exit 1
        esac
        zip="$CARGO_TARGET_DIR/swift-release/$tag/$asset"
        mkdir -p "$(dirname "$zip")"
        step "$dir/build-xcframework.sh" --zip "$zip"
        sum=$(checksum "$zip")
        set_release "$root/Package.swift" "(url: \"$url\", checksum: \"$sum\")"
        echo
        echo "Package.swift names the asset of $tag:"
        grep "^$release_decl " "$root/Package.swift"
        echo "$zip: $(wc -c <"$zip" | tr -d ' ') bytes, checksum $sum"
        echo "check that the CI builds the same bytes: run_jobs of publish-swift on this tree"
        exit 0
        ;;
    dev)
        [ $# = 1 ] || usage
        set_release "$root/Package.swift" nil
        grep "^$release_decl " "$root/Package.swift"
        exit 0
        ;;
    dry-run | publish)
        [ $# = 2 ] || usage
        out=$2
        ;;
    *) usage ;;
esac

rm -rf "$out"
mkdir -p "$out/assets/$tag"
out=$(cd "$out" && pwd)
assets="$out/assets/$tag"
zip="$assets/$asset"

# 1. The asset, and the GitHub client publish runs, built in a dry run too
# so that it shows this host has Go and builds it.
client="$CARGO_TARGET_DIR/github-release/github-release"
step go -C "$root/crates/github-release" build -o "$client" .
step "$dir/build-xcframework.sh" --zip "$zip"
python3 - "$zip" <<'EOF'
import sys, zipfile
names = zipfile.ZipFile(sys.argv[1]).namelist()
want = ["macos-arm64_x86_64", "ios-arm64", "ios-arm64_x86_64-simulator"]
missing = [s for s in want if f"CWeida.xcframework/{s}/libweida_full.a" not in names]
if missing:
    raise SystemExit(f"release.sh: the zip has no slice {missing}")
print(f"{sys.argv[1]}: the slices {', '.join(want)}")
EOF
sum=$(checksum "$zip")

# 2. The checksum Package.swift pins.
pin=$(pinned "$root/Package.swift")
if [ -n "$pin" ]; then
    if [ "$pin" != "$url $sum" ]; then
        echo "release.sh: Package.swift names $pin," >&2
        echo "but this build is $url with the checksum $sum: the zip is not the one" \
            "release.sh prepare pinned, and a tag must never point at other bytes" >&2
        exit 1
    fi
    echo "Package.swift pins this build: $url $sum"
elif [ "$mode" = publish ]; then
    echo "release.sh: Package.swift names no release; release.sh prepare $version belongs in the release commit" >&2
    exit 1
else
    echo "a development tree: the consumer test pins this build ($sum)"
fi

# 3. The consumer test.
t=$(mktemp -d)
server=
cleanup() {
    if [ -n "$server" ]; then
        kill "$server" 2>/dev/null || true
        wait "$server" 2>/dev/null || true
    fi
    rm -rf "$t"
}
trap cleanup EXIT
mkdir -p "$t/weida" "$t/consumer/Sources/Consumer" "$t/home" "$t/tmp"
python3 - "$root" "$t/weida" <<'EOF'
import os, shutil, subprocess, sys
root, dest = sys.argv[1], sys.argv[2]
names = subprocess.run(["git", "-C", root, "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                       check=True, capture_output=True).stdout.split(b"\0")
for name in sorted(set(n.decode() for n in names if n)):
    source = os.path.join(root, name)
    if os.path.lexists(source):
        os.makedirs(os.path.dirname(os.path.join(dest, name)), exist_ok=True)
        shutil.copy2(source, os.path.join(dest, name), follow_symlinks=False)
EOF
set_release "$t/weida/Package.swift" "(url: \"$url\", checksum: \"$sum\")"
(
    cd "$t/weida"
    export GIT_AUTHOR_NAME="weida publish-swift" GIT_AUTHOR_EMAIL=publish-swift@weida.invalid
    export GIT_COMMITTER_NAME="$GIT_AUTHOR_NAME" GIT_COMMITTER_EMAIL="$GIT_AUTHOR_EMAIL"
    git init -q
    git add -A
    git commit -q -m "The Swift package at $tag"
    git tag "$tag"
)
python3 -u -m http.server 0 --bind 127.0.0.1 --directory "$out/assets" >"$t/http.log" 2>&1 &
server=$!
while ! grep -q 'Serving HTTP' "$t/http.log"; do
    kill -0 "$server" || { cat "$t/http.log" >&2; exit 1; }
    sleep 0.1
done
port=$(sed -n 's/.* port \([0-9]*\) .*/\1/p' "$t/http.log" | head -1)

# Every library product of the package at the pin, each a module of its name.
products=$(cd "$t/weida" && WEIDA_SWIFT_LOCAL=1 swift package dump-package |
    python3 -c 'import json, sys; print(" ".join(p["name"] for p in json.load(sys.stdin)["products"] if "library" in p["type"]))')
echo "the products: $products"
{
    echo '// swift-tools-version: 6.2'
    echo 'import PackageDescription'
    echo 'let package = Package('
    echo '    name: "Consumer",'
    echo '    platforms: [.macOS(.v13), .iOS(.v16)],'
    echo "    dependencies: [.package(url: \"$repository\", exact: \"$version\")],"
    echo '    targets: [.executableTarget(name: "Consumer", dependencies: ['
    for p in $products; do
        echo "        .product(name: \"$p\", package: \"weida\"),"
    done
    echo '    ])]'
    echo ')'
} >"$t/consumer/Package.swift"
{
    echo '// A program of a package that depends on the release: a request and its'
    echo "// reply through Weida, and every product's version, which must be weida's."
    echo 'import Foundation'
    for p in $products; do
        echo "import $p"
    done
    cat <<'EOF'

let runtime = try Runtime.owned()
let listener = try runtime.listener()
let bus = "consumer-\(UUID().uuidString)"
let binding = try listener.bindInproc(bus)
let replier = try listener.replier("/echo")
let requester = try runtime.requester(ClientTLS(trust: Trust()))
try await requester.connect("weida+inproc://\(bus)/echo")
@Sendable func echo() async throws {
    let request = try await replier.accept()
    defer { request.close() }
    let body = try await request.takeBody().collect(maxBytes: 64)
    let reply = try await request.reply()
    defer { reply.close() }
    try await reply.writeAll(body.payload)
    try await reply.finish().delivered()
}
async let served: Void = echo()
let answer = try await requester.request(Data("ping".utf8)).collect(maxBytes: 64)
try await served
requester.close()
replier.close()
binding.close()
listener.close()
try await runtime.shutdown()
guard answer.payload == Data("ping".utf8) else {
    print("weida answered \(answer.payload)")
    exit(1)
}
EOF
    echo 'let versions: [(String, String)] = ['
    for p in $products; do
        echo "    (\"$p\", $p.version),"
    done
    echo ']'
    cat <<'EOF'
for (product, version) in versions {
    print("consumer: \(product) \(version)")
    if version != Weida.version {
        print("consumer: \(product) is \(version), not weida's \(Weida.version)")
        exit(1)
    }
}
print("consumer: ok")
EOF
} >"$t/consumer/Sources/Consumer/main.swift"
swift package --package-path "$t/consumer" config set-mirror --original "$repository" --mirror "file://$t/weida"
swift package --package-path "$t/consumer" config set-mirror --original "$url" --mirror "http://127.0.0.1:$port/$tag/$asset"
step env -i HOME="$t/home" TMPDIR="$t/tmp" PATH=/usr/bin:/bin T="$t" \
    ${DEVELOPER_DIR:+DEVELOPER_DIR="$DEVELOPER_DIR"} sh -eu -c '
    if command -v cargo || command -v rustc; then echo "a Rust toolchain is on PATH" >&2; exit 1; fi
    swift build -c release --package-path "$T/consumer"
    "$T/consumer/.build/release/Consumer" | tee "$T/consumer.txt"
    grep -qx "consumer: ok" "$T/consumer.txt"
'
grep -q "GET /$tag/$asset HTTP/1.1\" 200" "$t/http.log" ||
    { echo "release.sh: the consumer did not fetch the asset from the server:" >&2; cat "$t/http.log" >&2; exit 1; }

echo
echo "== $mode of the Swift package $tag"
echo "release $tag of github.com/tuco86/weida, its asset:"
echo "  $asset  $(wc -c <"$zip" | tr -d ' ') bytes, checksum $sum"
echo "Package.swift at $tag names it: $url"
if [ "$mode" = dry-run ]; then
    echo "dry run: nothing uploaded"
    exit 0
fi

: "${FORGEJO_RELEASE_TOKEN:?FORGEJO_RELEASE_TOKEN is empty}"
: "${GITHUB_RELEASE_TOKEN:?GITHUB_RELEASE_TOKEN is empty}"
cd "$root"
release_object=$(forge_tag "$tag")
step push_tag github_git "$github_url" "$tag" "$release_object"
step "$client" -tag "$tag" -pinned "$assets"
echo "published the Swift package's asset of $tag"
