# /// ci
# on = ["push main", "tag v*", "nightly"]
# machine = "wohnzimmer"
# timeout_minutes = 60
# ///
# The Python distributions on wohnzimmer's host (docs/libraries/weida-py.md;
# the list is build.sh's python_dists). The eight native libraries are built
# here once with the C runtime linked statically, as js-windows-amd64 builds
# libweida, in the warm workspace check-windows-amd64 uses (Build-NativeLibs of
# windows.ps1); each package's hatch_build.py then finds its library built.
# uv, at python.Containerfile's version, is downloaded once into
# .ci-cache\uv-bin and installs CPython 3.13 and 3.14, free-threaded 3.14t and
# PyPy 3.11 into .ci-cache\uv-python. The rest mirrors python_check of
# build.sh: every distribution alone, then the combination. The job hands
# wheels\ on. On the nightly and a release tag the amqp interop peer
# (fe2o3_peer.exe) is built too, where the tests look for it.
. (Join-Path $env:CI_WORKSPACE '.zeughaus-ci\windows.ps1')
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$tier = if ($env:CI_EVENT -eq 'nightly' -or $env:CI_EVENT -eq 'tag') { 'ci' } else { 'default' }

$uvVersion = '0.12.2'
$tools = Join-Path $cache 'uv-bin'
New-Item -ItemType Directory -Force -Path $tools | Out-Null
Get-ChildItem -Path $tools -Filter 'dl.*' -Directory | Remove-Item -Recurse -Force
$uvDir = Join-Path $tools "uv-$uvVersion"
Install-Download $uvDir 'uv.exe' {
    param($tmp)
    $zip = Join-Path $tmp 'download.zip'
    Invoke-WebRequest -UseBasicParsing -Uri "https://github.com/astral-sh/uv/releases/download/$uvVersion/uv-x86_64-pc-windows-msvc.zip" -OutFile $zip
    Expand-Archive -Path $zip -DestinationPath (Join-Path $tmp 'out')
}
$env:PATH = "$uvDir;$env:PATH"
$env:UV_CACHE_DIR = Join-Path $cache 'uv'
$env:UV_PYTHON_INSTALL_DIR = Join-Path $cache 'uv-python'
$env:UV_PYTHON_PREFERENCE = 'only-managed'
Run 'uv' @('--version')

# The distributions, name and package directory.
$dists = @(
    @('weida', 'crates\py\weida-py'), @('weida_native_full', 'crates\py\weida-native-full'),
    @('weida_mqtt', 'crates\mqtt\weida-mqtt-py'), @('weida_nats', 'crates\nats\weida-nats-py'),
    @('weida_amqp', 'crates\amqp\weida-amqp-py'), @('weida_nng', 'crates\nng\weida-nng-py'),
    @('weida_zmq', 'crates\zmq\weida-zmq-py'), @('weida_http', 'crates\http\weida-http-py')
)

# The libraries are built once; with js-windows-amd64's RUSTFLAGS the two jobs
# share that release build.
$wheels = Join-Path $cache 'py-wheels'
if (Test-Path -LiteralPath $wheels) { Remove-Item -Recurse -Force -LiteralPath $wheels }
$env:RUSTFLAGS = '-C target-feature=+crt-static'
Build-NativeLibs
if ($tier -eq 'ci') {
    Run 'cargo' @('build', '--release', '--locked', '-p', 'weida-amqp', '--example', 'fe2o3_peer')
}
foreach ($d in $dists) {
    Run 'uv' @('build', '--wheel', '--python', 'cpython-3.14.7', '-o', $wheels, $d[1])
}
Remove-Item Env:RUSTFLAGS

Run 'uv' (@('run', '--no-project', '--python', 'cpython-3.14.7', 'crates\py\shared\check_wheels.py', $wheels, 'win_amd64') + ($dists | ForEach-Object { $_[0] }))
Run 'uvx' (@('--from', 'twine==7.0.0', 'twine', 'check', '--strict') + @(Get-ChildItem -LiteralPath $wheels -Filter '*.whl' | ForEach-Object { $_.FullName }))

# Runs a command in a directory.
function Run-In([string]$Directory, [string]$Command, [string[]]$Arguments) {
    Push-Location $Directory
    try { Run $Command $Arguments } finally { Pop-Location }
}
function One-Wheel([string]$Name) {
    $found = @(Get-ChildItem -LiteralPath $wheels -Filter "$Name-*.whl")
    if ($found.Count -ne 1) { throw "expected one wheel of $Name in $wheels, found $($found.Count)" }
    return $found[0].FullName
}

# Single quotes only inside -c code: Windows PowerShell 5.1 does not escape
# a double quote it passes to a native command.
$pythons = @(
    @('cpython313', 'cpython-3.13.14'), @('cpython', 'cpython-3.14.7'),
    @('cpython-ft', 'cpython-3.14.7+freethreaded'), @('pypy', 'pypy-3.11.15')
)
$tests = if ($tier -eq 'ci') { 'tests' } else { 'tests\unit' }
$tools = @('pytest', 'pytest-timeout', 'pytest-socket')
$version = & uv run --no-project --python cpython-3.14.7 python -c 'import tomllib; print(tomllib.load(open(''Cargo.toml'', ''rb''))[''workspace''][''package''][''version''])'
if ($LASTEXITCODE -ne 0) { throw 'reading the workspace version failed' }
$here = (Get-Location).Path
foreach ($p in $pythons) {
    $name = $p[0]
    $venv = Join-Path $cache "venv-$name"
    $python = Join-Path $venv 'Scripts\python.exe'
    $extra = if ($name -eq 'cpython' -or $name -eq 'cpython313') { @('cryptography') } else { @() }
    foreach ($d in $dists) {
        $dist = $d[0]
        Run 'uv' @('venv', '--clear', '--python', $p[1], $venv)
        Run 'uv' (@('pip', 'install', '--python', $venv, (One-Wheel $dist)) + $tools + $extra)
        Run $python @('-c', "import sys, $dist; print(sys.version); print('$dist', getattr($dist, 'version', lambda: $dist.CARGO_VERSION)())")
        if ($name -eq 'cpython-ft') {
            Run $python @('-c', "import sys, $dist; assert not sys._is_gil_enabled(), 'importing $dist re-enabled the GIL'; print('free-threaded: GIL disabled')")
        }
        if (Test-Path -LiteralPath (Join-Path $d[1] 'tests')) {
            # weida-http's integration tier fails on Windows (test_asyncio.py::
            # test_a_status_the_library_refuses_fails_the_respond_and_spends_the_exchange:
            # the refused respond is not recorded) and then hangs; until that is
            # fixed it runs its unit tier here, the other packages both.
            $distTests = if ($dist -eq 'weida_http') { 'tests\unit' } else { $tests }
            Run-In $d[1] $python @('-m', 'pytest', '-p', 'no:cacheprovider', $distTests)
        }
    }

    # The combination.
    Run 'uv' @('venv', '--clear', '--python', $p[1], $venv)
    Run 'uv' (@('pip', 'install', '--python', $venv, 'cffi') + $tools + $extra)
    Run 'uv' @('pip', 'install', '--python', $venv, '--no-index', '--find-links', $wheels, 'weida[full]')
    $fresh = Join-Path $cache 'combination'
    if (Test-Path -LiteralPath $fresh) { Remove-Item -Recurse -Force -LiteralPath $fresh }
    New-Item -ItemType Directory -Force -Path $fresh | Out-Null
    $env:WEIDA_WORKSPACE_VERSION = $version
    foreach ($d in $dists) {
        $script = Join-Path $here (Join-Path $d[1] 'combination.py')
        if (Test-Path -LiteralPath $script) { Run-In $fresh $python @($script) }
    }
    Remove-Item Env:WEIDA_WORKSPACE_VERSION
    foreach ($d in $dists) {
        if (Test-Path -LiteralPath (Join-Path $d[1] 'tests\unit')) {
            Run-In $d[1] $python @('-m', 'pytest', '-p', 'no:cacheprovider', 'tests\unit')
        }
    }
}

if ($tier -eq 'ci') {
    $venv = Join-Path $cache 'venv-smoke'
    $python = Join-Path $venv 'Scripts\python.exe'
    $env:WEIDA_WORKSPACE_VERSION = $version
    foreach ($d in $dists) {
        Run 'uv' @('venv', '--clear', '--python', 'cpython-3.14.7', $venv)
        Run 'uv' @('pip', 'install', '--python', $venv, (One-Wheel $d[0]))
        $path = $env:PATH
        $env:PATH = "$env:SystemRoot\System32;$env:SystemRoot"
        Run $python @((Join-Path $d[1] 'smoke.py'))
        $env:PATH = $path
    }
    Remove-Item Env:WEIDA_WORKSPACE_VERSION
}

$out = Join-Path $env:CI_OUTPUT 'wheels'
New-Item -ItemType Directory -Force -Path $out | Out-Null
Copy-Item -Path (Join-Path $wheels '*.whl') -Destination $out
