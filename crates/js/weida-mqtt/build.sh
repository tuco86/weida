#!/bin/sh
# Builds prebuilds/<platform>-<arch>/: the Node-API addon weida_mqtt.node,
# compiled with the system C compiler against crates/mqtt/weida-mqtt-c's
# loader stub weida_mqtt_dyn.h, and the libweida_mqtt from $WEIDA_LIB_DIR
# beside it; and lib/shared/ (the shared build, crates/js/shared/build.sh).
# <platform>-<arch> is Node's process.platform-process.arch: linux-x64,
# linux-arm64 or darwin-arm64; build.ps1 builds win32-x64.
#
# Usage: WEIDA_LIB_DIR=<dir with libweida_mqtt.so or libweida_mqtt.dylib> build.sh
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
exec "$dir/../shared/build.sh" "$dir" weida_mqtt crates/mqtt/weida-mqtt-c src/addon.c
