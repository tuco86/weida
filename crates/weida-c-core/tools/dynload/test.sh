#!/bin/sh
# The C test of the loader stubs (dynload.py). With the native libraries
# built in release, for each library:
#   - compiles its stub, src/<lib>_dyn.c, as C99 with -pedantic, and its C
#     smoke, tests/c/smoke.c, unchanged with include/<lib>_dyn.h
#     force-included, into a program that does not link the library
#     (tests/smoke_main.c);
#   - runs that program on the library's own file and on libweida_full, each
#     loaded by path: it checks the version both the stub and the library
#     report, then runs the whole smoke through the table (a protocol's
#     loopback peer is started as its smoke.sh does).
# weida's easy tier (tests/c/easy.c) runs through the table too. Then every
# stub header is compiled in one translation unit as C99 and as C++
# (tests/all.c), weida's stub built for another version shows what it
# refuses (tests/refuse.c), and four glue libraries load libweida_full in one
# process (tests/twins.c): one instance per file. Prints "dyn refuse: ok" and
# "dyn twins: ok" last. test.ps1 is the Windows twin.
set -eu

root="$(cd "$(dirname "$0")/../../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-c -p weida-mqtt-c -p weida-nats-c -p weida-amqp-c \
    -p weida-nng-c -p weida-zmq-c -p weida-http-c -p weida-full-c

# [workspace.package] version of the root Cargo.toml: what every library
# reports and what the stubs are built to expect.
version=$(awk '
    /^\[/ { section = $0 }
    section == "[workspace.package]" && $1 == "version" { gsub(/"/, "", $3); print $3; exit }
' Cargo.toml)
if [ -z "$version" ]; then
    echo "test.sh: no [workspace.package] version in Cargo.toml" >&2
    exit 1
fi

release="$CARGO_TARGET_DIR/release"
out="$CARGO_TARGET_DIR/dynload"
tests=crates/weida-c-core/tools/dynload/tests
rm -rf "$out"
mkdir -p "$out/copy"
case "$(uname -s)" in
Darwin) ext=dylib ldl="" ;;
*) ext=so ldl="-ldl" ;;
esac
full="$release/libweida_full.$ext"
strict="-std=c99 -pedantic -Wall -Wextra -Werror"

# peer <crate> <example> <name>: builds a loopback peer and keeps it as
# peer-<name> (two crates name their example alike).
peer() {
    cargo build --release --locked -p "$1" --example "$2"
    cp "$release/examples/$2" "$out/peer-$3"
}

# stub <lib> <crate dir> <object> <expected version>: compiles the stub.
stub() {
    upper=$(echo "$1" | tr '[:lower:]' '[:upper:]')
    # shellcheck disable=SC2086 # $strict is several flags
    cc $strict -fPIC -I "$2/include" "-D${upper}_DYN_EXPECTED_VERSION=\"$4\"" \
        -c "$2/src/$1_dyn.c" -o "$3"
}

# program <lib> <crate dir> <source> <name> [cc flags]: <source>, a C file
# written against <lib>.h, through the stub, as $out/<name>.
program() {
    lib="$1" dir="$2" source="$3" name="$4"
    shift 4
    # shellcheck disable=SC2086 # $ldl is empty or one flag
    cc -std=c11 -Wall -Wextra -Werror "$@" -I "$dir/include" -include "$dir/include/${lib}_dyn.h" \
        -Dmain=dyn_smoke_main "-DDYN_PREFIX=$lib" "$source" "$tests/smoke_main.c" \
        "$out/${lib}_dyn.o" $ldl -o "$out/$name"
}

# run <name> <library file> [peer]: runs $out/<name> on the library file,
# with the port of a started peer-<peer> when one is named.
run() {
    echo "== dyn: $1 on $2"
    if [ -z "${3:-}" ]; then
        "$out/$1" "$2" "$version"
        return
    fi
    scratch="$(mktemp -d)"
    mkfifo "$scratch/port"
    "$out/peer-$3" >"$scratch/port" &
    pid=$!
    read -r port <"$scratch/port"
    status=0
    "$out/$1" "$2" "$version" "$port" || status=$?
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    rm -rf "$scratch"
    return "$status"
}

# check <lib> <crate dir> [peer]: the stub, then the crate's smoke through
# it on the library's own file and on libweida_full. A smoke that talks to a
# peer takes its port as an argument.
check() {
    stub "$1" "$2" "$out/$1_dyn.o" "$version"
    if [ -n "${3:-}" ]; then
        program "$1" "$2" "$2/tests/c/smoke.c" "$1-smoke" -DDYN_SMOKE_ARGV
    else
        program "$1" "$2" "$2/tests/c/smoke.c" "$1-smoke"
    fi
    run "$1-smoke" "$release/lib$1.$ext" "${3:-}"
    run "$1-smoke" "$full" "${3:-}"
}

peer weida-amqp-c smoke_peer amqp
peer weida-mqtt-c smoke_broker mqtt
peer weida-nats-c smoke_server nats
peer weida-zmq-c smoke_peer zmq

check weida crates/weida-c
check weida_amqp crates/amqp/weida-amqp-c amqp
check weida_http crates/http/weida-http-c
check weida_mqtt crates/mqtt/weida-mqtt-c mqtt
check weida_nats crates/nats/weida-nats-c nats
check weida_nng crates/nng/weida-nng-c
check weida_zmq crates/zmq/weida-zmq-c zmq

# weida_easy.h's inline helpers call weida.h's functions, so through the
# table too. easy.c defines _POSIX_C_SOURCE itself, after the forced include:
# the same definition up front keeps the C library's view equal.
program weida crates/weida-c crates/weida-c/tests/c/easy.c weida-easy -pthread \
    -D_POSIX_C_SOURCE=200809L
run weida-easy "$release/libweida.$ext"

echo "== dyn: every stub header in one translation unit, as C99 and as C++"
set --
for d in weida-c amqp/weida-amqp-c http/weida-http-c mqtt/weida-mqtt-c nats/weida-nats-c \
    nng/weida-nng-c zmq/weida-zmq-c; do
    set -- "$@" -I "crates/$d/include"
done
# shellcheck disable=SC2086
cc $strict -fsyntax-only "$@" "$tests/all.c"
c++ -std=c++11 -pedantic -Wall -Wextra -Werror -fsyntax-only "$@" -x c++ "$tests/all.c"

echo "== dyn: refusals"
stub weida crates/weida-c "$out/weida_dyn_refused.o" 0.0.0-refused
# shellcheck disable=SC2086
cc $strict -I crates/weida-c/include -include crates/weida-c/include/weida_dyn.h \
    "$tests/refuse.c" "$out/weida_dyn_refused.o" $ldl -o "$out/refuse"
"$out/refuse" "$release/libweida.$ext" "$release/libweida_mqtt.$ext" "$version" \
    "$out/missing.$ext"

echo "== dyn: one instance per file"
# twin <name> <lib> <crate dir>: a glue library with its own copy of the
# stub, built from the stub's object above.
twin() {
    # shellcheck disable=SC2086
    cc $strict -fPIC -shared -I "$3/include" -include "$3/include/$2_dyn.h" "-DDYN_PREFIX=$2" \
        "$tests/twin.c" "$out/$2_dyn.o" $ldl -o "$out/libtwin_$1.$ext"
}
twin a weida crates/weida-c
twin b weida crates/weida-c
twin c weida_mqtt crates/mqtt/weida-mqtt-c
twin d weida crates/weida-c
cp "$full" "$out/copy/"
# shellcheck disable=SC2086
cc $strict "$tests/twins.c" $ldl -o "$out/twins"
"$out/twins" "$out/libtwin_a.$ext" "$out/libtwin_b.$ext" "$out/libtwin_c.$ext" \
    "$out/libtwin_d.$ext" "$full" "$out/copy/libweida_full.$ext" "$release/libweida.$ext"
