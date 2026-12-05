#!/bin/sh
# Builds libweida_nng in release, compiles tests/c/smoke.c against
# include/weida_nng.h with -Wall -Wextra -Werror, links it with -lweida_nng and
# runs it: a REP/REQ round trip and a PUB/SUB round trip over loopback TCP
# through the C ABI alone that prints "c nng smoke: ok". There is no peer to
# start: the library is its own other end.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-nng-c --lib
cc -std=c11 -Wall -Wextra -Werror -I crates/nng/weida-nng-c/include \
    crates/nng/weida-nng-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_nng -o "$CARGO_TARGET_DIR/weida-nng-c-smoke"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-nng-c-smoke" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-nng-c-smoke" ;;
esac
