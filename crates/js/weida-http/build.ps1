# Builds prebuilds\win32-x64\: the Node-API addon weida_http.node, compiled
# with MSVC against crates\http\weida-http-c's loader stub weida_http_dyn.h,
# and the weida_http.dll from $env:WEIDA_LIB_DIR beside it; and lib\shared\
# (the shared build, crates\js\shared\build.ps1, which says what NODE_API_DIR
# holds). The Windows twin of build.sh.
#
# Usage: $env:WEIDA_LIB_DIR = '<dir with weida_http.dll>'; $env:NODE_API_DIR = '<dir>';
#        powershell -File build.ps1
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '..\shared\build.ps1') -Package $PSScriptRoot -Library weida_http `
    -Crate 'crates\http\weida-http-c' -Sources @('src\addon.c')
