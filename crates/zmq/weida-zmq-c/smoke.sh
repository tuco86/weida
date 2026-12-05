#!/bin/sh
# Builds libweida_zmq in release and the zmq.rs peer, compiles
# tests/c/smoke.c against include/weida_zmq.h with -Wall -Wextra -Werror,
# links it with -lweida_zmq and runs it: ZeroMQ through the C ABI alone, the
# library's own sockets with each other and one REQ socket against the REP
# socket of the independent zeromq crate, prints "c zmq smoke: ok". The peer
# is examples/smoke_peer.rs; it tells this script its port through a FIFO and
# is killed when the script ends.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-zmq-c --lib --example smoke_peer
cc -std=c11 -Wall -Wextra -Werror -I crates/zmq/weida-zmq-c/include \
    crates/zmq/weida-zmq-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_zmq -o "$CARGO_TARGET_DIR/weida-zmq-c-smoke"

scratch="$(mktemp -d)"
peer=""
trap '[ -z "$peer" ] || kill "$peer" 2>/dev/null || true; rm -rf "$scratch"' EXIT
mkfifo "$scratch/port"
"$CARGO_TARGET_DIR/release/examples/smoke_peer" >"$scratch/port" &
peer=$!
read -r port <"$scratch/port"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-zmq-c-smoke" "$port" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-zmq-c-smoke" "$port" ;;
esac
