#!/bin/sh
# priv/<platform>/ with the NIF weida_amqp_nif.so and libweida_amqp: the
# shared build (crates/beam/shared/README.md, "The application contract").
# rebar3 runs it before every compile (rebar.config's pre_hooks).
# Usage: [WEIDA_LIB_DIR=<dir with libweida_amqp.so or .dylib>] c_src/build.sh
exec sh "$(dirname "$0")/../../shared/build.sh" "$(dirname "$0")/.." weida_amqp_nif weida_amqp crates/amqp/weida-amqp-c
