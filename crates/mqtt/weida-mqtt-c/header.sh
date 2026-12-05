#!/bin/sh
# Regenerates the two headers cbindgen derives from this crate,
# include/weida_mqtt.h for C callers and the cffi declarations of the Python
# package, then the loader stub include/weida_mqtt_dyn.h and
# src/weida_mqtt_dyn.c from weida_mqtt.h (crates/weida-c-core/tools/dynload).
# With `--verify` as the first argument it writes nothing and fails when any
# of them is stale, which is what the CI checks.
set -eu

cd "$(dirname "$0")"

verify=""
if [ "${1:-}" = "--verify" ]; then
    verify="--verify"
fi

cbindgen $verify --config cbindgen.toml --crate weida-mqtt-c --output include/weida_mqtt.h
cbindgen $verify --config cbindgen-cffi.toml --crate weida-mqtt-c --output ../weida-mqtt-py/src/weida_mqtt/_cdef.h
python3 ../../weida-c-core/tools/dynload/dynload.py $verify include/weida_mqtt.h include/weida_mqtt_dyn.h src/weida_mqtt_dyn.c
