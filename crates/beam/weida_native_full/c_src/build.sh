#!/bin/sh
# priv/<platform>/ with libweida_full and no NIF: the shared build
# (crates/beam/shared/README.md, "The application contract"). rebar3 runs it
# before every compile (rebar.config's pre_hooks).
# Usage: [WEIDA_LIB_DIR=<dir with libweida_full.so or .dylib>] c_src/build.sh
exec sh "$(dirname "$0")/../../shared/build.sh" "$(dirname "$0")/.." - weida_full crates/weida-full-c
