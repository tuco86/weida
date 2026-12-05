#!/bin/sh
# Regenerates the two headers cbindgen derives from this crate,
# include/weida_nng.h for C callers and the cffi declarations of the Python
# package, then the loader stub include/weida_nng_dyn.h and
# src/weida_nng_dyn.c from weida_nng.h (crates/weida-c-core/tools/dynload).
# With `--verify` as the first argument it writes nothing and fails when any
# of them is stale, which is what the CI checks.
set -eu

cd "$(dirname "$0")"

verify=""
if [ "${1:-}" = "--verify" ]; then
    verify="--verify"
fi

cbindgen $verify --config cbindgen.toml --crate weida-nng-c --output include/weida_nng.h
cbindgen $verify --config cbindgen-cffi.toml --crate weida-nng-c --output ../weida-nng-py/src/weida_nng/_cdef.h
python3 ../../weida-c-core/tools/dynload/dynload.py $verify include/weida_nng.h include/weida_nng_dyn.h src/weida_nng_dyn.c
