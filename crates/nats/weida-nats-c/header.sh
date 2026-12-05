#!/bin/sh
# Regenerates the two headers cbindgen derives from this crate,
# include/weida_nats.h for C callers and the cffi declarations of the Python
# package, then the loader stub include/weida_nats_dyn.h and
# src/weida_nats_dyn.c from weida_nats.h (crates/weida-c-core/tools/dynload).
# With `--verify` as the first argument it writes nothing and fails when any
# of them is stale, which is what the CI checks.
set -eu

cd "$(dirname "$0")"

verify=""
if [ "${1:-}" = "--verify" ]; then
    verify="--verify"
fi

cbindgen $verify --config cbindgen.toml --crate weida-nats-c --output include/weida_nats.h
cbindgen $verify --config cbindgen-cffi.toml --crate weida-nats-c --output ../weida-nats-py/src/weida_nats/_cdef.h
python3 ../../weida-c-core/tools/dynload/dynload.py $verify include/weida_nats.h include/weida_nats_dyn.h src/weida_nats_dyn.c
