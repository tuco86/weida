#!/bin/sh
# priv/<platform>/ with the NIF weida_nats_nif.so and libweida_nats: the
# shared build (crates/beam/shared/README.md, "The application contract").
# rebar3 runs it before every compile (rebar.config's pre_hooks).
# Usage: [WEIDA_LIB_DIR=<dir with libweida_nats.so or .dylib>] c_src/build.sh
exec sh "$(dirname "$0")/../../shared/build.sh" "$(dirname "$0")/.." weida_nats_nif weida_nats crates/nats/weida-nats-c
