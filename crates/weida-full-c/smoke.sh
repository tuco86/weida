#!/bin/sh
# Builds libweida_full in release and runs the C smoke of every library it
# carries, unchanged, against it: each smoke.c is compiled with
# -Wall -Wextra -Werror against include/ (the copies header.sh verifies) and
# linked with -lweida_full only. Then the error-record test of this crate.
#
# Adding a protocol: a `smoke` line and a `run` line below; a protocol whose
# smoke needs a loopback peer also a `peer` line (its example is copied under
# a name of its own, because two crates may name their example alike) and a
# `with_peer` line.
set -eu

root="$(cd "$(dirname "$0")/../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
crates/weida-full-c/header.sh --verify
cargo build --release --locked -p weida-full-c

release="$CARGO_TARGET_DIR/release"
include="crates/weida-full-c/include"

# peer <crate> <example> <name>: builds a loopback peer example and keeps it
# as peer-<name> beside the smoke programs.
peer() {
    cargo build --release --locked -p "$1" --example "$2"
    cp "$release/examples/$2" "$CARGO_TARGET_DIR/peer-$3"
}

# smoke <name> <source> [extra cc flags]: compiles one smoke program.
smoke() {
    name="$1" source="$2"
    shift 2
    cc -std=c11 -Wall -Wextra -Werror "$@" -I "$include" "$source" \
        -L "$release" -lweida_full -o "$CARGO_TARGET_DIR/weida-full-$name"
}

# run <name> [args]: runs a smoke program with the library path of this
# platform.
run() {
    prog="$CARGO_TARGET_DIR/weida-full-$1"
    shift
    case "$(uname -s)" in
    Darwin) DYLD_LIBRARY_PATH="$release" "$prog" "$@" ;;
    *) LD_LIBRARY_PATH="$release" "$prog" "$@" ;;
    esac
}

# with_peer <name>: starts peer-<name>, which tells its port through a FIFO,
# runs the smoke program of that name with the port, and kills the peer.
with_peer() {
    scratch="$(mktemp -d)"
    mkfifo "$scratch/port"
    "$CARGO_TARGET_DIR/peer-$1" >"$scratch/port" &
    pid=$!
    read -r port <"$scratch/port"
    status=0
    run "$1" "$port" || status=$?
    kill "$pid" 2>/dev/null || true
    rm -rf "$scratch"
    return "$status"
}

peer weida-amqp-c smoke_peer amqp
peer weida-mqtt-c smoke_broker mqtt
peer weida-nats-c smoke_server nats
peer weida-zmq-c smoke_peer zmq

smoke weida crates/weida-c/tests/c/smoke.c
smoke easy crates/weida-c/tests/c/easy.c -pthread
smoke amqp crates/amqp/weida-amqp-c/tests/c/smoke.c
smoke http crates/http/weida-http-c/tests/c/smoke.c
smoke mqtt crates/mqtt/weida-mqtt-c/tests/c/smoke.c
smoke nats crates/nats/weida-nats-c/tests/c/smoke.c
smoke nng crates/nng/weida-nng-c/tests/c/smoke.c
smoke zmq crates/zmq/weida-zmq-c/tests/c/smoke.c
smoke errors crates/weida-full-c/tests/c/errors.c

run weida
run easy
run errors
# http and nng: the library is its own other end, in the smoke's process.
run http
run nng

with_peer amqp
with_peer mqtt
with_peer nats
with_peer zmq
