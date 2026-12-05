#!/bin/sh
# Checks the export acceptance of libweida_full on linux (nm -D) and macOS
# (nm -gU): it exports every symbol of libweida and of every libweida_<p>,
# and nothing beyond those and the toolchain's. Builds the standalone
# libraries in release for the comparison. Prints the toolchain-only symbols
# and "exports: ok".
#
# Adding a protocol: its crate name in `protocols` below.
set -eu

root="$(cd "$(dirname "$0")/../.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR

protocols="weida-amqp-c weida-http-c weida-mqtt-c weida-nats-c weida-nng-c weida-zmq-c"

cd "$root"
cargo build --release --locked -p weida-c -p weida-full-c $(for p in $protocols; do echo "-p $p"; done)

release="$CARGO_TARGET_DIR/release"
case "$(uname -s)" in
Darwin) ext=dylib; list() { nm -gU "$1" | awk 'NF==3 {print $3}' | sed 's/^_//'; } ;;
*) ext=so; list() { nm -D --defined-only "$1" | awk 'NF==3 {print $3}'; } ;;
esac

scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

list "$release/libweida.$ext" | sort -u >"$scratch/expected"
for p in $protocols; do
    lib="$(echo "$p" | sed 's/^weida-/weida_/; s/-c$//')"
    list "$release/lib$lib.$ext" | sort -u >>"$scratch/expected"
done
sort -u -o "$scratch/expected" "$scratch/expected"
list "$release/libweida_full.$ext" | sort -u >"$scratch/full"

missing="$(comm -13 "$scratch/full" "$scratch/expected")"
# What the standalone libraries themselves export beyond weida_* (toolchain).
toolchain_expected="$(grep -v '^weida_' "$scratch/expected" || true)"
extra="$(comm -13 "$scratch/expected" "$scratch/full")"

echo "expected: $(wc -l <"$scratch/expected") symbols, full: $(wc -l <"$scratch/full")"
if [ -n "$missing" ]; then
    echo "missing from libweida_full:" >&2
    echo "$missing" >&2
    exit 1
fi
if [ -n "$extra" ]; then
    echo "extra in libweida_full (not in any standalone library):"
    echo "$extra"
fi
if [ -n "$(echo "$extra" | grep '^weida_' || true)" ]; then
    echo "libweida_full exports weida symbols no standalone library has" >&2
    exit 1
fi
echo "toolchain symbols of the standalone libraries: $(echo "$toolchain_expected" | tr '\n' ' ')"
echo "exports: ok"
