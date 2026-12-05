#!/bin/sh
# Regenerates the two headers cbindgen derives from this crate,
# include/weida_zmq.h for C callers and the cffi declarations of the Python
# package, then the loader stub include/weida_zmq_dyn.h and
# src/weida_zmq_dyn.c from weida_zmq.h (crates/weida-c-core/tools/dynload).
# With `--verify` as the first argument it writes nothing and fails when any
# of them is stale, which is what the CI checks.
set -eu

cd "$(dirname "$0")"

verify=""
if [ "${1:-}" = "--verify" ]; then
    verify="--verify"
fi

cbindgen $verify --config cbindgen.toml --crate weida-zmq-c --output include/weida_zmq.h
cbindgen $verify --config cbindgen-cffi.toml --crate weida-zmq-c --output ../weida-zmq-py/src/weida_zmq/_cdef.h
python3 ../../weida-c-core/tools/dynload/dynload.py $verify include/weida_zmq.h include/weida_zmq_dyn.h src/weida_zmq_dyn.c
