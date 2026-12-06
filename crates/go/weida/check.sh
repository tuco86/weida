#!/bin/sh
# The check of every package of the Go module, against libweida_full.a in
# the directory <lib>: what the go-linux-* jobs run (.zeughaus-ci/build.sh,
# go_check) and develop.sh runs on a workstation.
#
# Usage: check.sh <default|ci> <lib>     the check of a tier
#        check.sh go <lib> <go args...>  one go command in the same setting
#
# The check: include/ is what the workspace's headers give (`go run
# ./internal/gen -verify`); every file gofmt-formatted; `go vet` with and
# without the integration tag; the unit tier (`go test ./...`), on the ci
# tier both (`go test -tags integration ./...`); the binaries of cmd/ (the
# QUIC smoke and the combination of every package), which must need no
# weida shared library and define the libraries' machinery once; the
# combination runs on every tier, the smoke, which needs sockets, on the ci
# tier. Packages are found by `./...`, so a new package of the module needs
# no job edit.
#
# The go command does not see a change of include/ or of the archive (its
# build cache tracks a cgo package's own directory only), so CGO_CFLAGS
# carries a checksum of both: a change rebuilds what uses them.
set -eu

usage() {
    echo "usage: check.sh <default|ci> <lib> | check.sh go <lib> <go args...>" >&2
    exit 2
}
[ $# -ge 2 ] || usage
mode=$1 lib=$(cd "$2" && pwd)
shift 2
dir=$(cd "$(dirname "$0")" && pwd)
cd "$dir"

if [ ! -f "$lib/libweida_full.a" ]; then
    echo "check.sh: $lib holds no libweida_full.a" >&2
    exit 1
fi
for shared in "$lib"/libweida_full.so* "$lib"/libweida_full.dylib; do
    if [ -e "$shared" ]; then
        echo "check.sh: $lib holds $shared, which -lweida_full would link instead of the archive" >&2
        exit 1
    fi
done
inputs=$(cat include/* "$lib/libweida_full.a" | cksum | cut -d' ' -f1)
CGO_LDFLAGS="-L$lib"
CGO_CFLAGS="-O2 -g -DWEIDA_GO_INPUTS=$inputs"
export CGO_LDFLAGS CGO_CFLAGS

case $mode in
    go)
        exec go "$@"
        ;;
    default | ci) ;;
    *) usage ;;
esac

step() {
    printf '\n== %s\n' "$*"
    "$@"
}

# The binaries need no weida shared library, and the libraries' machinery
# is defined once: one archive, read once, whatever the packages that name
# it.
check_binary() {
    case $(uname -s) in
        Darwin) libs=$(otool -L "$1") ;;
        *) libs=$(ldd "$1") ;;
    esac
    if echo "$libs" | grep libweida; then
        echo "check.sh: $1 links a weida library dynamically" >&2
        return 1
    fi
    versions=$(go tool nm "$1" | grep -cE ' T _?weida_version$' || true)
    if [ "$versions" != 1 ]; then
        echo "check.sh: $1 defines weida_version $versions times" >&2
        return 1
    fi
    echo "$1: no weida shared library, weida_version once"
}

step go version
step sh -c 'cgo=$(go env CGO_ENABLED); echo "CGO_ENABLED=$cgo"; [ "$cgo" = 1 ]'
step go run ./internal/gen -verify
step sh -c 'unformatted=$(gofmt -l .); [ -z "$unformatted" ] || { echo "not gofmt-formatted: $unformatted" >&2; exit 1; }'
step go vet ./...
step go vet -tags integration ./...
case $mode in
    ci) step go test -count=1 -tags integration ./... ;;
    *) step go test -count=1 ./... ;;
esac

bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
step go build -o "$bin/weida-combination" ./cmd/weida-combination
step go build -o "$bin/weida-smoke" ./cmd/weida-smoke
step check_binary "$bin/weida-combination"
step check_binary "$bin/weida-smoke"
step "$bin/weida-combination"
if [ "$mode" = ci ]; then
    step "$bin/weida-smoke"
fi
