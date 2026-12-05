#!/bin/sh
# Builds libweida_http in release, compiles tests/c/smoke.c against
# include/weida_http.h with -Wall -Wextra -Werror, links it with -lweida_http
# and runs it: an HTTP/1.1 round trip through the C ABI alone that prints
# "c http smoke: ok". The server is the library's own, in the same process, so
# there is no peer to start.
set -eu

root="$(cd "$(dirname "$0")/../../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

cd "$root"
cargo build --release --locked -p weida-http-c --lib
cc -std=c11 -Wall -Wextra -Werror -I crates/http/weida-http-c/include \
    crates/http/weida-http-c/tests/c/smoke.c \
    -L "$CARGO_TARGET_DIR/release" -lweida_http -o "$CARGO_TARGET_DIR/weida-http-c-smoke"

case "$(uname -s)" in
Darwin) DYLD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-http-c-smoke" ;;
*) LD_LIBRARY_PATH="$CARGO_TARGET_DIR/release" "$CARGO_TARGET_DIR/weida-http-c-smoke" ;;
esac
