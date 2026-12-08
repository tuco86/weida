#!/bin/sh
# Publishes the Go module's archives for the workspace version: what the
# publish-go job runs (.zeughaus-ci/publish-go.sh), and what a dry run runs
# anywhere with git and Go.
#
# Usage: publish.sh <dry-run|publish> <out> <goos>-<goarch>=<libweida_full.a>...
#
# Both modes, in <out>:
#   1. assets/v<version>/: each archive (without its LTO sections, as
#      build.sh's go_static hands it on) compressed as the release asset
#      libweida_full-<goos>-<goarch>.a.gz, and SHA256SUMS.txt; SHA256SUMS,
#      the same checksums for the module (go run ./internal/release pack).
#   2. The pin: a commit on top of HEAD (the release commit) whose only
#      change is internal/archive/SHA256SUMS, made with git commit-tree, so
#      no branch and no checkout moves. The module tag
#      crates/go/weida/v<version> names it, so the module version pins the
#      archives it fetches, while main keeps the release commit and the -dev
#      bump only (AGENTS.md, "Version cycle").
#   3. The fetch-and-build test, as a consumer with no Rust: a GOPROXY
#      directory serving the module at the pin commit as v<version>, a fresh
#      module and build cache, PATH without cargo, the assets as a file URL.
#      A consumer module requires the module, `go generate` runs
#      cmd/weida-fetch, and `go build` links and runs a program importing
#      weida and every protocol package of the module; then weida-fetch by
#      hand into a directory, and cmd/weida-combination built with that
#      CGO_LDFLAGS, linked and run with the part of every package.
# dry-run then prints what a release would upload and tag, and stops: it
# contacts neither remote and needs no token.
# publish (a v* tag of the workspace version, FORGEJO_RELEASE_TOKEN and
# GITHUB_RELEASE_TOKEN set) then, through crates/github-release/remotes.sh:
#   4. pushes the tag v<version> of the forge to GitHub, where the release
#      is made (left when GitHub has it, refused when GitHub has another);
#   5. makes the GitHub release of v<version> hold the assets
#      (crates/github-release, which publish-swift shares: created when
#      missing, an asset with the same bytes left, one with other bytes
#      replaced while no module tag pins them);
#   6. pushes the module tag last, to GitHub, where `go get` finds it, and
#      to the forge, the repository the tags are made in.
# A module tag on either remote already must pin the same checksums: its pin
# is the release's, and a rerun only completes the assets and the tags.
set -eu

[ $# -ge 3 ] || { echo "usage: publish.sh <dry-run|publish> <out> <goos>-<goarch>=<archive>..." >&2; exit 2; }
mode=$1 out=$2
shift 2
case $mode in dry-run | publish) ;; *) echo "publish.sh: no mode $mode" >&2; exit 2 ;; esac
dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)
cd "$dir"

module=github.com/tuco86/weida/crates/go/weida
. "$root/crates/github-release/remotes.sh"
pin_path=crates/go/weida/internal/archive/SHA256SUMS
version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$root/Cargo.toml" | head -1)
tag=v$version
module_tag=crates/go/weida/$tag
# The pin commit's and the module tag's author: the job, not a person.
GIT_AUTHOR_NAME="weida publish-go"
GIT_AUTHOR_EMAIL=publish-go@weida.invalid
GIT_COMMITTER_NAME=$GIT_AUTHOR_NAME
GIT_COMMITTER_EMAIL=$GIT_AUTHOR_EMAIL
export GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL

step() {
    printf '\n== %s\n' "$*"
    "$@"
}

rm -rf "$out"
assets="$out/assets/$tag"
mkdir -p "$assets"
out=$(cd "$out" && pwd)
assets="$out/assets/$tag"

# 1. The assets: the archives as the c-abi jobs handed them on, without
# their LTO sections (.zeughaus-ci/build.sh, go_static), which the go
# command refuses in a #cgo -L directory; the consumer test below links
# through one.
step go run ./internal/release pack -out "$assets" "$@"
mv "$assets/SHA256SUMS" "$out/SHA256SUMS"

# 2. The pin commit, dated as the release commit, so the same archives give
# the same commit.
date=$(git log -1 --format=%cI HEAD)
GIT_AUTHOR_DATE=$date GIT_COMMITTER_DATE=$date
export GIT_AUTHOR_DATE GIT_COMMITTER_DATE
index="$out/pin.index"
GIT_INDEX_FILE=$index git read-tree HEAD
blob=$(git hash-object -w "$out/SHA256SUMS")
GIT_INDEX_FILE=$index git update-index --cacheinfo "100644,$blob,$pin_path"
tree=$(GIT_INDEX_FILE=$index git write-tree)
rm -f "$index"
commit=$(git commit-tree "$tree" -p HEAD -m "Pin the Go module's archives of $tag" -m "- $pin_path holds the checksums of the release assets of $tag, which cmd/weida-fetch checks; the module tag $module_tag names this commit, which no branch holds")
echo "the pin of $module_tag: $commit (parent $(git rev-parse HEAD))"
step git diff --stat "HEAD" "$commit"

# 3. The fetch-and-build test, in a directory of its own (the module cache
# it fills is read-only until made writable).
t=$(mktemp -d)
trap 'chmod -R u+w "$t" && rm -rf "$t"' EXIT
mkdir -p "$t/src" "$t/home" "$t/consumer"
git -C "$root" archive "$commit" crates/go/weida | tar -x -C "$t/src"
step go run ./internal/release proxy -out "$t/proxy" -version "$tag" -time "$date" "$t/src/crates/go/weida"
cat >"$t/consumer/go.mod" <<EOF
module example.com/consumer

go 1.24
EOF
# The protocol packages of the module at the pin: each directory with a
# cgo.go of its own beside go.mod.
packages=$(cd "$t/src/crates/go/weida" && for f in */cgo.go; do dirname "$f"; done)
[ -n "$packages" ] || { echo "publish.sh: no protocol package in the module" >&2; exit 1; }
{
    printf '%s\n' "// A program of a module that requires the Go module of weida and builds" \
        "// it with no Rust: the archive comes from weida-fetch. It imports weida and" \
        "// every protocol package, which must report one version: one archive." \
        "package main" "" "//go:generate go run $module/cmd/weida-fetch -base file://$out/assets" "" \
        "import (" '	"fmt"' '	"os"' "" "	\"$module\""
    for p in $packages; do printf '\t"%s/%s"\n' "$module" "$p"; done
    printf '%s\n' ")" "" "func main() {" "	versions := map[string]string{"
    for p in $packages; do printf '\t\t"%s": %s.Version(),\n' "$p" "$p"; done
    printf '%s\n' "	}" "	for p, v := range versions {" "		if v != weida.Version() {" \
        '			fmt.Fprintln(os.Stderr, "consumer:", p, "reports", v, "and weida", weida.Version())' \
        "			os.Exit(1)" "		}" "	}" \
        '	fmt.Println("consumer: ok, weida and", len(versions), "protocol packages:", weida.Version())' "}"
} >"$t/consumer/main.go"
# The parts cmd/weida-combination runs: one file per package beside main.go.
parts=$(cd "$t/src/crates/go/weida/cmd/weida-combination" && ls *.go | sed 's/\.go$//' | grep -vx main | sort | paste -sd, - | sed 's/,/, /g')
gobin=$(dirname "$(command -v go)")
step env -i HOME="$t/home" PATH="$gobin:/usr/bin:/bin" GOPATH="$t/gopath" GOMODCACHE="$t/modcache" \
    GOCACHE="$t/gocache" GOPROXY="file://$t/proxy" GOSUMDB=off GOTOOLCHAIN=local CGO_ENABLED=1 \
    T="$t" OUT="$out" MODULE="$module" TAG="$tag" PARTS="$parts" sh -eu -c '
        if command -v cargo || command -v rustc; then echo "a Rust toolchain is on PATH" >&2; exit 1; fi
        cd "$T/consumer"
        go get "$MODULE@$TAG"
        go generate ./...
        ls weida_full/*/libweida_full.a weida_full_*.go
        go build -o "$T/consumer-app" .
        "$T/consumer-app"
        go run "$MODULE/cmd/weida-fetch" -dir "$T/lib" -base "file://$OUT/assets" | tee "$T/fetch.txt"
        ldflags=$(sed -n "s/^CGO_LDFLAGS=//p" "$T/fetch.txt")
        CGO_LDFLAGS="$ldflags" go build -o "$T/weida-combination" "$MODULE/cmd/weida-combination"
        "$T/weida-combination" | tee "$T/combination.txt"
        grep -qx "go combination: ok libweida_full ${TAG#v} ($PARTS)" "$T/combination.txt" ||
            { echo "cmd/weida-combination did not run the parts $PARTS" >&2; exit 1; }
    '

echo
echo "== $mode of the Go module $tag"
echo "release $tag of github.com/tuco86/weida, its assets:"
(cd "$assets" && for f in *; do printf '  %s  %s bytes\n' "$f" "$(wc -c <"$f" | tr -d ' ')"; done)
echo "checksums ($pin_path at the pin):"
sed 's/^/  /' "$out/SHA256SUMS"
echo "module tag $module_tag -> $commit (pushed to GitHub and the forge after the assets)"
if [ "$mode" = dry-run ]; then
    echo "dry run: nothing uploaded, no tag pushed"
    exit 0
fi

: "${FORGEJO_RELEASE_TOKEN:?FORGEJO_RELEASE_TOKEN is empty}"
: "${GITHUB_RELEASE_TOKEN:?GITHUB_RELEASE_TOKEN is empty}"
# 4. The release tag on GitHub before its release.
release_object=$(forge_tag "$tag")
step push_tag github_git "$github_url" "$tag" "$release_object"

# pinned_on <git> <url>: notes the module tag of the remote, which must pin
# the checksums of this build.
module_object=
pinned_on() {
    po_have=$(remote_ref "$1" "$2" "refs/tags/$module_tag")
    [ -n "$po_have" ] || return 0
    "$1" fetch --quiet --no-tags "$2" "refs/tags/$module_tag"
    if ! git show "FETCH_HEAD^{commit}:$pin_path" | cmp -s - "$out/SHA256SUMS"; then
        echo "publish.sh: $module_tag on $2 pins other archives than this build made:" >&2
        git show "FETCH_HEAD^{commit}:$pin_path" >&2
        echo "a published module version cannot change; nothing was uploaded" >&2
        exit 1
    fi
    if [ -n "$module_object" ] && [ "$module_object" != "$po_have" ]; then
        echo "publish.sh: $module_tag is $module_object on GitHub and $po_have on $2" >&2
        exit 1
    fi
    module_object=$po_have
    echo "$module_tag is on $2 already and pins these checksums"
}
pinned_on github_git "$github_url"
pinned_on forge_git "$forge_url"
pinned=false
[ -z "$module_object" ] || pinned=true

# 5. The assets.
step go -C "$root/crates/github-release" run . -tag "$tag" -pinned="$pinned" "$assets"

# 6. The module tag, made here unless a remote has it: the tag object is
# the same on every run, since its tagger and date are the pin commit's.
if [ -z "$module_object" ]; then
    git tag -a -m "The Go module crates/go/weida $tag" "$module_tag" "$commit"
    module_object=$(git rev-parse "refs/tags/$module_tag")
    git tag -d "$module_tag" >/dev/null
fi
step push_tag github_git "$github_url" "$module_tag" "$module_object"
step push_tag forge_git "$forge_url" "$module_tag" "$module_object"
echo "published the Go module $tag"
