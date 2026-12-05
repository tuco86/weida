#!/bin/sh
# Builds libweida_full in release and runs the C smoke of every library it
# carries, unchanged, against it: each smoke.c is compiled with
# -Wall -Wextra -Werror against include/ (the copies header.sh verifies) and
# linked with -lweida_full only. Then the error-record test of this crate.
#
# Adding a protocol: a `smoke` line below, plus the broker or peer the
# protocol's own smoke.sh starts, if its smoke needs one.
set -eu

root="$(cd "$(dirname "$0")/../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
crates/weida-full-c/header.sh --verify
cargo build --release --locked -p weida-full-c
cargo build --release --locked -p weida-amqp-c --example smoke_peer
cargo build --release --locked -p weida-mqtt-c --example smoke_broker
cargo build --release --locked -p weida-nats-c --example smoke_server

release="$CARGO_TARGET_DIR/release"
include="crates/weida-full-c/include"

# smoke <name> <source> [extra cc flags]: compiles one smoke program.
smoke() {
    name="$1" source="$2"
    shift 2
    cc -std=c11 -Wall -Wextra -Werror "$@" -I "$include" "$source" \
        -L "$release" -lweida_full -o "$CARGO_TARGET_DIR/weida-full-$name"
}

# run <program> [args]: runs one with the library path of this platform.
run() {
    case "$(uname -s)" in
    Darwin) DYLD_LIBRARY_PATH="$release" "$@" ;;
    *) LD_LIBRARY_PATH="$release" "$@" ;;
    esac
}

smoke weida crates/weida-c/tests/c/smoke.c
smoke easy crates/weida-c/tests/c/easy.c -pthread
smoke amqp crates/amqp/weida-amqp-c/tests/c/smoke.c
smoke http crates/http/weida-http-c/tests/c/smoke.c
smoke mqtt crates/mqtt/weida-mqtt-c/tests/c/smoke.c
smoke nng crates/nng/weida-nng-c/tests/c/smoke.c
smoke nats crates/nats/weida-nats-c/tests/c/smoke.c
smoke errors crates/weida-full-c/tests/c/errors.c

run "$CARGO_TARGET_DIR/weida-full-weida"
run "$CARGO_TARGET_DIR/weida-full-easy"
run "$CARGO_TARGET_DIR/weida-full-errors"
# http and nng: the library is its own other end, in the smoke's process.
run "$CARGO_TARGET_DIR/weida-full-http"
run "$CARGO_TARGET_DIR/weida-full-nng"

# with_peer <example> <program>: starts a loopback peer example of a
# protocol crate, which tells its port through a FIFO, and runs the program
# with that port; the peer is killed afterwards.
with_peer() {
    scratch="$(mktemp -d)"
    mkfifo "$scratch/port"
    "$release/examples/$1" >"$scratch/port" &
    peer=$!
    read -r port <"$scratch/port"
    status=0
    run "$2" "$port" || status=$?
    kill "$peer" 2>/dev/null || true
    rm -rf "$scratch"
    return "$status"
}

with_peer smoke_broker "$CARGO_TARGET_DIR/weida-full-mqtt"
with_peer smoke_server "$CARGO_TARGET_DIR/weida-full-nats"
with_peer smoke_peer "$CARGO_TARGET_DIR/weida-full-amqp"
