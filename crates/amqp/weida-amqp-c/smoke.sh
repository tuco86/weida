#!/bin/sh
# Builds libweida_amqp in release and the loopback peer, compiles
# tests/c/smoke.c against include/weida_amqp.h with -Wall -Wextra -Werror,
# links it with -lweida_amqp and runs it against the peer: an AMQP 5.0
# session through the C ABI alone that prints "c amqp smoke: ok". The broker
# is examples/smoke_peer.rs, the one the integration tests use; it tells
# this script its port through a FIFO and is killed when the script ends.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-amqp-c --lib --example smoke_peer
cc -std=c11 -Wall -Wextra -Werror -I crates/amqp/weida-amqp-c/include \
    crates/amqp/weida-amqp-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_amqp -o "$CARGO_TARGET_DIR/weida-amqp-c-smoke"

scratch="$(mktemp -d)"
peer=""
trap '[ -z "$peer" ] || kill "$peer" 2>/dev/null || true; rm -rf "$scratch"' EXIT
mkfifo "$scratch/port"
"$CARGO_TARGET_DIR/release/examples/smoke_peer" >"$scratch/port" &
peer=$!
read -r port <"$scratch/port"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-amqp-c-smoke" "$port" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-amqp-c-smoke" "$port" ;;
esac
