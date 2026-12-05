# /// ci
# on = ["push main", "tag v*", "nightly"]
# machine = "wohnzimmer"
# timeout_minutes = 60
# ///
# weida for JavaScript on wohnzimmer's host (docs/libraries/weida-js.md).
# The native libraries (weida.dll, and weida_full.dll for weida-native-full)
# are built here, statically linked to the C runtime, in the warm workspace
# check-windows-amd64 uses (Build-NativeLibs of windows.ps1, as
# python-windows-amd64 builds them). The runtimes are downloaded once into
# .ci-cache\js, at the js image's versions (build.sh, js_env). The rest
# mirrors js_check of build.sh, with build.ps1 and package.ps1; the job hands
# prebuilds/win32-x64/ on to publish-npm. The nightly and a release tag also
# run the loader stubs' C test (crates\weida-c-core\tools\dynload\test.ps1,
# test.sh's twin; c-abi runs test.sh on linux), the stubs' Windows coverage.
. (Join-Path $env:CI_WORKSPACE '.zeughaus-ci\windows.ps1')
# Windows PowerShell 5.1's progress bar slows Invoke-WebRequest down.
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$tier = if ($env:CI_EVENT -eq 'nightly' -or $env:CI_EVENT -eq 'tag') { 'ci' } else { 'default' }

$nodeVersion = '26.13.0'
$bunVersion = '1.4.4'
$denoVersion = '2.9.8'
$js = Join-Path $cache 'js'
New-Item -ItemType Directory -Force -Path $js | Out-Null
Get-ChildItem -Path $js -Filter 'dl.*' -Directory | Remove-Item -Recurse -Force

$nodeDir = Join-Path $js "node-v$nodeVersion-win-x64"
Install-Download $nodeDir 'node.exe' {
    param($tmp)
    $zip = Join-Path $tmp 'download.zip'
    Invoke-WebRequest -UseBasicParsing -Uri "https://nodejs.org/dist/v$nodeVersion/node-v$nodeVersion-win-x64.zip" -OutFile $zip
    Expand-Archive -Path $zip -DestinationPath $tmp
    Rename-Item -LiteralPath (Join-Path $tmp "node-v$nodeVersion-win-x64") -NewName 'out'
}

$apiDir = Join-Path $js "node-v$nodeVersion-api"
Install-Download $apiDir 'node.lib' {
    param($tmp)
    $tgz = Join-Path $tmp 'headers.tar.gz'
    Invoke-WebRequest -UseBasicParsing -Uri "https://nodejs.org/dist/v$nodeVersion/node-v$nodeVersion-headers.tar.gz" -OutFile $tgz
    # By full path, so Git's tar never runs.
    Run "$env:SystemRoot\System32\tar.exe" @('-xzf', $tgz, '-C', $tmp)
    New-Item -ItemType Directory -Force -Path (Join-Path $tmp 'out') | Out-Null
    Move-Item -LiteralPath (Join-Path $tmp "node-v$nodeVersion\include") -Destination (Join-Path $tmp 'out\include')
    Invoke-WebRequest -UseBasicParsing -Uri "https://nodejs.org/dist/v$nodeVersion/win-x64/node.lib" -OutFile (Join-Path $tmp 'out\node.lib')
}

$bunDir = Join-Path $js "bun-$bunVersion"
Install-Download $bunDir 'bun.exe' {
    param($tmp)
    $zip = Join-Path $tmp 'download.zip'
    Invoke-WebRequest -UseBasicParsing -Uri "https://github.com/oven-sh/bun/releases/download/bun-v$bunVersion/bun-windows-x64.zip" -OutFile $zip
    Expand-Archive -Path $zip -DestinationPath $tmp
    Rename-Item -LiteralPath (Join-Path $tmp 'bun-windows-x64') -NewName 'out'
}

$denoDir = Join-Path $js "deno-$denoVersion"
Install-Download $denoDir 'deno.exe' {
    param($tmp)
    $zip = Join-Path $tmp 'download.zip'
    Invoke-WebRequest -UseBasicParsing -Uri "https://github.com/denoland/deno/releases/download/v$denoVersion/deno-x86_64-pc-windows-msvc.zip" -OutFile $zip
    Expand-Archive -Path $zip -DestinationPath (Join-Path $tmp 'out')
}

$env:PATH = "$nodeDir;$bunDir;$denoDir;$env:PATH"
Run 'node' @('--version')
Run 'bun' @('--version')
Run 'deno' @('--version')

# Only this job and python-windows-amd64 build `release` in this workspace,
# with the same RUSTFLAGS, so the check job's debug build keeps its cache.
# The stub test's cargo build of the libraries and its peers shares them.
$env:RUSTFLAGS = '-C target-feature=+crt-static'
Build-NativeLibs
if ($tier -eq 'ci') {
    Run 'powershell' @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', 'crates\weida-c-core\tools\dynload\test.ps1')
}
Remove-Item Env:RUSTFLAGS

$env:WEIDA_LIB_DIR = Join-Path $env:CARGO_TARGET_DIR 'release'
$env:NODE_API_DIR = $apiDir
Run 'powershell' @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', 'crates\js\weida-js\build.ps1')
Run 'powershell' @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', 'crates\js\weida-native-full\build.ps1')
Run 'node' @('crates\js\shared\tools.mjs', 'check', 'crates\js\weida-js')
Run 'node' @('--test', 'crates/js/shared/test/*.test.js')
Set-Location (Join-Path $env:CI_WORKSPACE 'crates\js\weida-js')

if ($tier -eq 'ci') {
    $tests = 'test'
    $transports = @('inproc', 'quic')
} else {
    $tests = 'test/unit'
    $transports = @('inproc')
}
Run 'node' @('--test', $tests)
foreach ($t in $transports) {
    Run 'node' @('smoke.mjs', $t)
    Run 'bun' @('smoke.mjs', $t)
    Run 'deno' @('run', '--allow-read', '--allow-env', '--allow-ffi', 'smoke.mjs', $t)
}
if ($tier -eq 'ci') {
    Run 'powershell' @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', '.\package.ps1')
    Run 'powershell' @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', '..\weida-native-full\package.ps1')
    Run 'node' @('..\shared\combine.mjs')
}

New-Item -ItemType Directory -Force -Path (Join-Path $env:CI_OUTPUT 'prebuilds') | Out-Null
Copy-Item -Recurse -Force -LiteralPath 'prebuilds\win32-x64' -Destination (Join-Path $env:CI_OUTPUT 'prebuilds')
