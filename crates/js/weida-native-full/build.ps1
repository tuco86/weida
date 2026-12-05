# Copies the weida_full.dll of $env:WEIDA_LIB_DIR into prebuilds\win32-x64\
# (the shared build, crates\js\shared\build.ps1). The Windows twin of build.sh.
#
# Usage: $env:WEIDA_LIB_DIR = '<dir with weida_full.dll>'; powershell -File build.ps1
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '..\shared\build.ps1') -Package $PSScriptRoot -Library weida_full
