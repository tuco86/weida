# The Windows twin of test.sh, with MSVC: for each library its stub
# (/W4 /WX) and its C smoke, unchanged, through it (/W3 /WX, as
# crates/js/weida-js/build.ps1 builds glue), in a program that does not link
# the library, run on the library's own DLL and on weida_full.dll, each
# loaded by path; then every stub header in one translation unit as C and as
# C++, what weida's stub built for another version refuses, and four glue
# DLLs that load weida_full.dll in one process. weida's easy tier needs
# pthreads and runs in test.sh only.
#
# Usage: powershell -File test.ps1. Honours CARGO_TARGET_DIR; a job that
# shares the target directory sets its RUSTFLAGS first.
$ErrorActionPreference = 'Stop'

# Runs a native command and throws when it fails. 'Continue' because Windows
# PowerShell 5.1 turns a native command's stderr into errors under 'Stop'.
function Invoke-Native([string]$Command, [string[]]$Arguments) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & $Command @Arguments
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previous
    }
    if ($code -ne 0) {
        throw "$Command failed with exit code $code"
    }
}

$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..\..')).Path
Set-Location $root
$target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { Join-Path $root 'target' }
$release = Join-Path $target 'release'
$out = Join-Path $target 'dynload'
$tests = Join-Path $PSScriptRoot 'tests'

Invoke-Native 'cargo' @(
    'build', '--release', '--locked', '-p', 'weida-c', '-p', 'weida-mqtt-c', '-p', 'weida-nats-c',
    '-p', 'weida-amqp-c', '-p', 'weida-nng-c', '-p', 'weida-zmq-c', '-p', 'weida-http-c', '-p', 'weida-full-c'
)

# [workspace.package] version of the root Cargo.toml.
$version = $null
$section = $null
foreach ($line in Get-Content (Join-Path $root 'Cargo.toml')) {
    if ($line -match '^\[') {
        $section = $line.Trim()
    } elseif ($section -eq '[workspace.package]' -and $line -match '^version\s*=\s*"([^"]+)"') {
        $version = $Matches[1]
        break
    }
}
if (-not $version) {
    throw 'test.ps1: no [workspace.package] version in Cargo.toml'
}

# MSVC's environment from vcvars64.bat when cl.exe is not on PATH yet
# (crates/js/weida-js/build.ps1 does the same).
if ($null -eq (Get-Command cl.exe -ErrorAction SilentlyContinue)) {
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    $vs = $null
    if (Test-Path -LiteralPath $vswhere) {
        $vs = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    }
    if (-not $vs) {
        throw 'test.ps1: no MSVC: vswhere found no Visual Studio with the x64 C++ tools'
    }
    $vcvars = Join-Path $vs 'VC\Auxiliary\Build\vcvars64.bat'
    $lines = & cmd.exe /s /c "`"$vcvars`" >nul && set"
    if ($LASTEXITCODE -ne 0) {
        throw "test.ps1: $vcvars failed with exit code $LASTEXITCODE"
    }
    foreach ($line in $lines) {
        $eq = $line.IndexOf('=')
        if ($eq -gt 0) {
            [Environment]::SetEnvironmentVariable($line.Substring(0, $eq), $line.Substring($eq + 1), 'Process')
        }
    }
}

if (Test-Path -LiteralPath $out) {
    Remove-Item -Recurse -Force -LiteralPath $out
}
New-Item -ItemType Directory -Force -Path (Join-Path $out 'copy') | Out-Null
$full = Join-Path $release 'weida_full.dll'

# A loopback peer, kept as peer-<name>.exe (two crates name their example
# alike).
function Build-Peer([string]$Crate, [string]$Example, [string]$Name) {
    Invoke-Native 'cargo' @('build', '--release', '--locked', '-p', $Crate, '--example', $Example)
    Copy-Item -Force -LiteralPath (Join-Path $release "examples\$Example.exe") -Destination (Join-Path $out "peer-$Name.exe")
}

# The stub of $Lib as $Object.obj, built to expect $Expected. A forced
# include defines <LIB>_DYN_EXPECTED_VERSION: a quoted /D does not pass
# through PowerShell's command line the same way in every version.
function Build-Stub([string]$Lib, [string]$Dir, [string]$Object, [string]$Expected) {
    $define = Join-Path $out "$Object.h"
    Set-Content -Encoding Ascii -LiteralPath $define -Value "#define $($Lib.ToUpper())_DYN_EXPECTED_VERSION `"$Expected`""
    Invoke-Native 'cl.exe' @(
        '/nologo', '/std:c11', '/W4', '/WX', '/c', '/I', "$Dir\include", "/FI$define",
        "$Dir\src\$($Lib)_dyn.c", "/Fo$out\$Object.obj"
    )
}

# $Source, written against <lib>.h, through the stub as $Name.exe, with
# tests\smoke_main.c (/Fo ends in '/': a trailing backslash before the
# closing quote escapes the quote on the Windows command line).
function Build-Program([string]$Lib, [string]$Dir, [string]$Source, [string]$Name, [string[]]$Flags) {
    $obj = Join-Path $out "$Name.obj"
    New-Item -ItemType Directory -Force -Path $obj | Out-Null
    Invoke-Native 'cl.exe' (@('/nologo', '/std:c11', '/W3', '/WX') + $Flags + @(
        '/I', "$Dir\include", "/FI$root\$Dir\include\$($Lib)_dyn.h", '/Dmain=dyn_smoke_main', "/DDYN_PREFIX=$Lib",
        $Source, "$tests\smoke_main.c", "$out\$($Lib)_dyn.obj", "/Fo$obj/", "/Fe$out\$Name.exe"
    ))
}

# Runs $Name.exe on $Library, with the port of a started peer-<peer>.exe
# when $Peer names one.
function Invoke-Program([string]$Name, [string]$Library, [string]$Peer) {
    Write-Host "== dyn: $Name on $Library"
    if (-not $Peer) {
        Invoke-Native "$out\$Name.exe" @($Library, $version)
        return
    }
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = Join-Path $out "peer-$Peer.exe"
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $process = [Diagnostics.Process]::Start($info)
    try {
        $port = $process.StandardOutput.ReadLine()
        Invoke-Native "$out\$Name.exe" @($Library, $version, $port)
    } finally {
        $process.Kill()
        $process.WaitForExit()
    }
}

# The stub, then the crate's smoke through it on the library's own DLL and
# on weida_full.dll. A smoke that talks to a peer takes its port.
function Test-Library([string]$Lib, [string]$Dir, [string]$Peer) {
    Build-Stub $Lib $Dir "$($Lib)_dyn" $version
    $flags = @()
    if ($Peer) {
        $flags = @('/DDYN_SMOKE_ARGV')
    }
    Build-Program $Lib $Dir "$Dir\tests\c\smoke.c" "$Lib-smoke" $flags
    Invoke-Program "$Lib-smoke" (Join-Path $release "$Lib.dll") $Peer
    Invoke-Program "$Lib-smoke" $full $Peer
}

Build-Peer 'weida-amqp-c' 'smoke_peer' 'amqp'
Build-Peer 'weida-mqtt-c' 'smoke_broker' 'mqtt'
Build-Peer 'weida-nats-c' 'smoke_server' 'nats'
Build-Peer 'weida-zmq-c' 'smoke_peer' 'zmq'

Test-Library 'weida' 'crates\weida-c' ''
Test-Library 'weida_amqp' 'crates\amqp\weida-amqp-c' 'amqp'
Test-Library 'weida_http' 'crates\http\weida-http-c' ''
Test-Library 'weida_mqtt' 'crates\mqtt\weida-mqtt-c' 'mqtt'
Test-Library 'weida_nats' 'crates\nats\weida-nats-c' 'nats'
Test-Library 'weida_nng' 'crates\nng\weida-nng-c' ''
Test-Library 'weida_zmq' 'crates\zmq\weida-zmq-c' 'zmq'

Write-Host '== dyn: every stub header in one translation unit, as C and as C++'
$includes = @()
foreach ($d in @('weida-c', 'amqp\weida-amqp-c', 'http\weida-http-c', 'mqtt\weida-mqtt-c',
        'nats\weida-nats-c', 'nng\weida-nng-c', 'zmq\weida-zmq-c')) {
    $includes += @('/I', "crates\$d\include")
}
Invoke-Native 'cl.exe' (@('/nologo', '/std:c11', '/W4', '/WX', '/Zs', '/TC') + $includes + @("$tests\all.c"))
Invoke-Native 'cl.exe' (@('/nologo', '/std:c++14', '/W4', '/WX', '/Zs', '/TP') + $includes + @("$tests\all.c"))

Write-Host '== dyn: refusals'
Build-Stub 'weida' 'crates\weida-c' 'weida_dyn_refused' '0.0.0-refused'
$obj = Join-Path $out 'refuse.obj'
New-Item -ItemType Directory -Force -Path $obj | Out-Null
Invoke-Native 'cl.exe' @(
    '/nologo', '/std:c11', '/W4', '/WX', '/I', 'crates\weida-c\include', "/FI$root\crates\weida-c\include\weida_dyn.h",
    "$tests\refuse.c", "$out\weida_dyn_refused.obj", "/Fo$obj/", "/Fe$out\refuse.exe"
)
Invoke-Native "$out\refuse.exe" @(
    (Join-Path $release 'weida.dll'), (Join-Path $release 'weida_mqtt.dll'), $version, (Join-Path $out 'missing.dll')
)

Write-Host '== dyn: one instance per file'
# A glue DLL with its own copy of the stub, built from the stub's object
# above.
function Build-Twin([string]$Name, [string]$Lib, [string]$Dir) {
    $obj = Join-Path $out "twin_$Name.obj"
    New-Item -ItemType Directory -Force -Path $obj | Out-Null
    Invoke-Native 'cl.exe' @(
        '/nologo', '/std:c11', '/W4', '/WX', '/LD', '/I', "$Dir\include", "/FI$root\$Dir\include\$($Lib)_dyn.h",
        "/DDYN_PREFIX=$Lib", "$tests\twin.c", "$out\$($Lib)_dyn.obj", "/Fo$obj/", "/Fe$out\twin_$Name.dll"
    )
}
Build-Twin 'a' 'weida' 'crates\weida-c'
Build-Twin 'b' 'weida' 'crates\weida-c'
Build-Twin 'c' 'weida_mqtt' 'crates\mqtt\weida-mqtt-c'
Build-Twin 'd' 'weida' 'crates\weida-c'
Copy-Item -Force -LiteralPath $full -Destination (Join-Path $out 'copy\weida_full.dll')
$obj = Join-Path $out 'twins.obj'
New-Item -ItemType Directory -Force -Path $obj | Out-Null
Invoke-Native 'cl.exe' @('/nologo', '/std:c11', '/W4', '/WX', "$tests\twins.c", "/Fo$obj/", "/Fe$out\twins.exe")
Invoke-Native "$out\twins.exe" @(
    "$out\twin_a.dll", "$out\twin_b.dll", "$out\twin_c.dll", "$out\twin_d.dll",
    $full, (Join-Path $out 'copy\weida_full.dll'), (Join-Path $release 'weida.dll')
)
