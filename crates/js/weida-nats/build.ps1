# Builds prebuilds\win32-x64\: the Node-API addon weida_nats.node, compiled
# with MSVC against crates\nats\weida-nats-c's loader stub weida_nats_dyn.h,
# and the weida_nats.dll from $env:WEIDA_LIB_DIR beside it; and lib\shared\
# (the shared build, crates\js\shared\build.ps1, which says what NODE_API_DIR
# holds). The Windows twin of build.sh.
#
# Usage: $env:WEIDA_LIB_DIR = '<dir with weida_nats.dll>'; $env:NODE_API_DIR = '<dir>';
#        powershell -File build.ps1
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '..\shared\build.ps1') -Package $PSScriptRoot -Library weida_nats `
    -Crate 'crates\nats\weida-nats-c' -Sources @('src\addon.c')
