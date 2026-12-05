#!/bin/sh
# Builds libweida_mqtt in release and the loopback broker, compiles
# tests/c/smoke.c against include/weida_mqtt.h with -Wall -Wextra -Werror,
# links it with -lweida_mqtt and runs it against the broker: an MQTT 5.0
# session through the C ABI alone that prints "c mqtt smoke: ok". The broker
# is examples/smoke_broker.rs, the one the integration tests use; it tells
# this script its port through a FIFO and is killed when the script ends.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-mqtt-c --lib --example smoke_broker
cc -std=c11 -Wall -Wextra -Werror -I crates/mqtt/weida-mqtt-c/include \
    crates/mqtt/weida-mqtt-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_mqtt -o "$CARGO_TARGET_DIR/weida-mqtt-c-smoke"

scratch="$(mktemp -d)"
broker=""
trap '[ -z "$broker" ] || kill "$broker" 2>/dev/null || true; rm -rf "$scratch"' EXIT
mkfifo "$scratch/port"
"$CARGO_TARGET_DIR/release/examples/smoke_broker" >"$scratch/port" &
broker=$!
read -r port <"$scratch/port"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-mqtt-c-smoke" "$port" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-mqtt-c-smoke" "$port" ;;
esac
