# Builds prebuilds\win32-x64\: the Node-API addon weida_amqp.node, compiled
# with MSVC against crates\amqp\weida-amqp-c's loader stub weida_amqp_dyn.h,
# and the weida_amqp.dll from $env:WEIDA_LIB_DIR beside it; and lib\shared\
# (the shared build, crates\js\shared\build.ps1, which says what NODE_API_DIR
# holds). The Windows twin of build.sh.
#
# Usage: $env:WEIDA_LIB_DIR = '<dir with weida_amqp.dll>'; $env:NODE_API_DIR = '<dir>';
#        powershell -File build.ps1
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '..\shared\build.ps1') -Package $PSScriptRoot -Library weida_amqp `
    -Crate 'crates\amqp\weida-amqp-c' -Sources @('src\addon.c')
