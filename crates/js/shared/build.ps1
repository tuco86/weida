# The build of every package in crates/js on Windows, the twin of build.sh:
# fills the package's prebuilds\win32-x64\ with the native library
# <Library>.dll from $env:WEIDA_LIB_DIR and, for a package with an addon,
# compiles <Library>.node beside it with MSVC, and copies lib\ of this
# directory into the package's lib\shared\.
#
# The addon is the package's sources, src\ of this directory and the loader
# stub of the library's C crate (src\<Library>_dyn.c, against its include\),
# with <LIBRARY>_DYN_EXPECTED_VERSION the workspace version. It does not link
# the library: lib\shared\load.js has it open one by path at run time. It
# links node.lib delay-loaded, which src\win32.c binds to the running
# executable.
#
# An addon needs $env:NODE_API_DIR, a directory holding include\node\node_api.h
# (from node-v<version>-headers.tar.gz) and node.lib (from win-x64/node.lib on
# nodejs.org).
#
# Usage: build.ps1 -Package <dir> -Library <weida, weida_<p> or weida_full>
#                  [-Crate <the C crate, from the workspace root or absolute>
#                   -Sources <the addon's C files, relative to the package>]
param(
    [Parameter(Mandatory = $true)][string]$Package,
    [Parameter(Mandatory = $true)][string]$Library,
    [string]$Crate,
    [string[]]$Sources = @()
)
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

$shared = $PSScriptRoot
$root = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $shared))
$Package = (Resolve-Path -LiteralPath $Package).Path
$tools = Join-Path $shared 'tools.mjs'

if (-not $env:WEIDA_LIB_DIR) {
    throw "build.ps1: set WEIDA_LIB_DIR to the directory holding $Library.dll"
}
$dll = Join-Path $env:WEIDA_LIB_DIR "$Library.dll"
if (-not (Test-Path -LiteralPath $dll)) {
    throw "build.ps1: $dll does not exist"
}

$target = node -p "process.platform + '-' + process.arch"
$out = Join-Path $Package "prebuilds\$target"
New-Item -ItemType Directory -Force -Path $out | Out-Null
Copy-Item -Force -LiteralPath $dll -Destination $out

if (-not $Crate) {
    Write-Host "built $out with $dll"
    return
}
if (-not [IO.Path]::IsPathRooted($Crate)) {
    $Crate = Join-Path $root $Crate
}

$napiInclude = $null
$nodeLib = $null
if ($env:NODE_API_DIR) {
    $napiInclude = Join-Path $env:NODE_API_DIR 'include\node'
    $nodeLib = Join-Path $env:NODE_API_DIR 'node.lib'
}
if (-not $env:NODE_API_DIR -or -not (Test-Path -LiteralPath (Join-Path $napiInclude 'node_api.h')) -or
    -not (Test-Path -LiteralPath $nodeLib)) {
    throw 'build.ps1: set NODE_API_DIR to a directory holding include\node\node_api.h and node.lib'
}
$version = node $tools version
if ($LASTEXITCODE -ne 0) {
    throw 'build.ps1: reading the workspace version failed'
}

# MSVC's environment from vcvars64.bat when cl.exe is not on PATH yet.
if ($null -eq (Get-Command cl.exe -ErrorAction SilentlyContinue)) {
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    $vs = $null
    if (Test-Path -LiteralPath $vswhere) {
        $vs = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    }
    if (-not $vs) {
        throw 'build.ps1: no MSVC: vswhere found no Visual Studio with the x64 C++ tools'
    }
    $vcvars = Join-Path $vs 'VC\Auxiliary\Build\vcvars64.bat'
    $lines = & cmd.exe /s /c "`"$vcvars`" >nul && set"
    if ($LASTEXITCODE -ne 0) {
        throw "build.ps1: $vcvars failed with exit code $LASTEXITCODE"
    }
    foreach ($line in $lines) {
        $eq = $line.IndexOf('=')
        if ($eq -gt 0) {
            [Environment]::SetEnvironmentVariable($line.Substring(0, $eq), $line.Substring($eq + 1), 'Process')
        }
    }
}

$files = @($Sources | ForEach-Object { Join-Path $Package $_ }) + @(
    (Join-Path $shared 'src\shared.c'), (Join-Path $shared 'src\waiter.c'), (Join-Path $shared 'src\load.c'),
    (Join-Path $shared 'src\win32.c'),
    (Join-Path $Crate "src\$($Library)_dyn.c")
)
$obj = Join-Path $env:TEMP "weida-js-build-$PID"
New-Item -ItemType Directory -Force -Path $obj | Out-Null
try {
    # The expected version through a forced include rather than /D, whose
    # quotes Windows PowerShell 5.1 and 7 pass to cl.exe differently.
    $expected = Join-Path $obj 'expected.h'
    Set-Content -LiteralPath $expected -Encoding ASCII -Value "#define $($Library.ToUpperInvariant())_DYN_EXPECTED_VERSION `"$version`""
    # /Fo ends in '/': a trailing backslash before the closing quote escapes
    # the quote on the Windows command line. /IMPLIB keeps the addon's import
    # library and its .exp out of prebuilds. /MT links the C runtime
    # statically, as node-gyp's Release default does.
    Invoke-Native 'cl.exe' (@(
        '/nologo', '/std:c11', '/O2', '/W3', '/WX', '/MT', '/LD',
        '/I', $napiInclude, '/I', (Join-Path $Crate 'include'),
        '/I', (Join-Path $Package 'src'), '/I', (Join-Path $shared 'src'), "/FI$expected"
    ) + $files + @(
        "/Fo$obj/", "/Fe$out\$Library.node",
        '/link', "/IMPLIB:$obj\$Library-node.lib", $nodeLib,
        'ws2_32.lib', 'delayimp.lib', '/DELAYLOAD:node.exe'
    ))
} finally {
    Remove-Item -Recurse -Force -LiteralPath $obj -ErrorAction SilentlyContinue
}
Invoke-Native 'node' @($tools, 'copy', $Package)
Write-Host "built $out\$Library.node, opening $Library.dll at $version, with $dll beside it"
