# Builds prebuilds\win32-x64\: the Node-API addon weida.node, compiled with
# MSVC against crates\weida-c\include\weida.h, and the weida.dll from
# $env:WEIDA_LIB_DIR beside it; and lib\shared\ (the shared build,
# crates\js\shared\build.ps1, which says what NODE_API_DIR holds). The Windows
# twin of build.sh.
#
# Usage: $env:WEIDA_LIB_DIR = '<dir with weida.dll>'; $env:NODE_API_DIR = '<dir>';
#        powershell -File build.ps1
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '..\shared\build.ps1') -Package $PSScriptRoot -Library weida `
    -Crate 'crates\weida-c' -Sources @('src\addon.c', 'src\win32.c')
