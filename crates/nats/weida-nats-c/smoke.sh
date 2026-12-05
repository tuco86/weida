#!/bin/sh
# Builds libweida_nats in release and the loopback server, compiles
# tests/c/smoke.c against include/weida_nats.h with -Wall -Wextra -Werror,
# links it with -lweida_nats and runs it against the server: a Core NATS
# session through the C ABI alone that prints "c nats smoke: ok". The server
# is examples/smoke_server.rs, the one the integration tests use; it tells
# this script its port through a FIFO and is killed when the script ends.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-nats-c --lib --example smoke_server
cc -std=c11 -Wall -Wextra -Werror -I crates/nats/weida-nats-c/include \
    crates/nats/weida-nats-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_nats -o "$CARGO_TARGET_DIR/weida-nats-c-smoke"

scratch="$(mktemp -d)"
server=""
trap '[ -z "$server" ] || kill "$server" 2>/dev/null || true; rm -rf "$scratch"' EXIT
mkfifo "$scratch/port"
"$CARGO_TARGET_DIR/release/examples/smoke_server" >"$scratch/port" &
server=$!
read -r port <"$scratch/port"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-nats-c-smoke" "$port" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-nats-c-smoke" "$port" ;;
esac
