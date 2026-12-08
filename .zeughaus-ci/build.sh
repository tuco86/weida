# Sourced by the platform check jobs, the c-abi jobs, the language jobs
# (python-, js-, jvm-, beam-, go-linux-*, js-darwin-arm64, python-darwin-arm64,
# swift-darwin-arm64, android-libweida), publish.sh, publish-npm.sh, publish-pypi.sh, audit.sh
# and fuzz.sh; no header, so not a job.
# Run from the workspace root, with CI_PLATFORM set by the job's `platform`.

# The scheduled nightly round, as opposed to a nightly that `ci_run` or a
# rerun queued on demand (CI_ACTOR is then `<user>@<host>` or `rerun of #n`):
# fuzz.sh runs its fuzz round only there.
scheduled_nightly() {
    [ "$CI_EVENT" = nightly ] && [ "${CI_ACTOR:-}" = nightly ]
}

# Cargo's home and target directory live in the workspace, which the jobs of
# one place share and keep warm.
cargo_env() {
    cache="$CI_WORKSPACE/.ci-cache"
    export CARGO_HOME="$cache/cargo"
    export CARGO_TARGET_DIR="$cache/target"
    export CARGO_TERM_COLOR=always
}

# Runs one command as a visible, timed step. Its failure returns the
# command's code, so under `set -e` the job stops there; the `if` only
# switches `set -e` off for the command's own body.
step() {
    printf '\n== %s\n' "$*"
    step_start=$(date +%s)
    if "$@"; then
        printf '== %s: %s s\n' "$*" "$(( $(date +%s) - step_start ))"
    else
        step_code=$?
        printf '== %s failed after %s s\n' "$*" "$(( $(date +%s) - step_start ))"
        return "$step_code"
    fi
}

# cargo-nextest from its prebuilt release into the workspace's cargo home,
# where cargo finds subcommands; kept between runs by the warm workspace.
nextest_env() {
    [ -x "$CARGO_HOME/bin/cargo-nextest" ] && return
    case "$CI_PLATFORM" in
        linux-amd64) asset=linux ;;
        linux-arm64) asset=linux-arm ;;
        darwin-arm64) asset=mac ;;
        *) echo "no cargo-nextest for $CI_PLATFORM" >&2; return 1 ;;
    esac
    mkdir -p "$CARGO_HOME/bin"
    curl -LsSf "https://get.nexte.st/0.9/$asset" | tar zxf - -C "$CARGO_HOME/bin"
}

# The feature rows of docs/LOOP.md §6: crate:feature.
features="weida:swarm weida:full weida-zmq:blocking weida-mqtt:blocking weida-nng:blocking weida-http:h3"

# The nextest profile (`.config/nextest.toml`): a push or manual run takes the
# unit tier; the nightly and a release tag take both tiers.
tier() {
    case "$CI_EVENT" in
        nightly | tag) echo ci ;;
        *) echo default ;;
    esac
}

# clippy, the tests and the doctests, which nextest does not run: what every
# platform checks. `$exclude` is empty except where a job sets it.
check_platform() {
    t=$(tier)
    step cargo clippy --locked --workspace $exclude --all-targets -- -D warnings
    step cargo clippy --locked -p weida --no-default-features --all-targets -- -D warnings
    nextest_env
    step cargo nextest run --locked --workspace $exclude --profile "$t" --no-fail-fast
    for row in $features; do
        crate=${row%%:*} feature=${row#*:}
        step cargo clippy --locked -p "$crate" --features "$feature" --all-targets -- -D warnings
        step cargo nextest run --locked -p "$crate" --features "$feature" --profile "$t" --no-fail-fast
    done
    step cargo test --locked --workspace $exclude --doc
}

# The doc step of docs/LOOP.md §6, with warnings as errors.
check_docs() {
    step cargo clean --doc
    export RUSTDOCFLAGS="-D warnings"
    step cargo doc --locked --workspace --no-deps
    for c in weida weida-mqtt weida-amqp weida-nats weida-nng weida-http; do
        step cargo doc --locked -q -p "$c" --no-default-features --no-deps
    done
    for c in weida weida-zmq weida-mqtt weida-nng weida-broker weida-http; do
        step cargo doc --locked -q -p "$c" --all-features --no-deps
    done
    unset RUSTDOCFLAGS
}

# The Python distributions, name=directory: the wheel file stem and the
# package. Every python- job builds or takes one wheel of each, tests it
# standalone and in the combination, and hands the set on; publish-pypi
# uploads it.
python_dists="weida=crates/py/weida-py weida_native_full=crates/py/weida-native-full weida_mqtt=crates/mqtt/weida-mqtt-py weida_nats=crates/nats/weida-nats-py weida_amqp=crates/amqp/weida-amqp-py weida_nng=crates/nng/weida-nng-py weida_zmq=crates/zmq/weida-zmq-py weida_http=crates/http/weida-http-py"

# The native libraries (plans/protocol-libraries/README.md §1): libweida,
# the six libweida_<p> and libweida_full, one cargo invocation for all eight
# crates so that they share one target directory and their dependencies build
# once. Each crate's `header.sh --verify` checks its committed header and
# loader stub; libweida_full's checks its include/ copies of every header.
native_crates="weida-c weida-mqtt-c weida-nats-c weida-amqp-c weida-nng-c weida-zmq-c weida-http-c weida-full-c"
native_libs="weida weida_mqtt weida_nats weida_amqp weida_nng weida_zmq weida_http weida_full"
native_header_dirs="crates/weida-c crates/mqtt/weida-mqtt-c crates/nats/weida-nats-c crates/amqp/weida-amqp-c crates/nng/weida-nng-c crates/zmq/weida-zmq-c crates/http/weida-http-c crates/weida-full-c"

# The dynamic library suffix of this platform (unix; Windows has its own
# function in windows.ps1).
native_ext() {
    case "$CI_PLATFORM" in
        darwin-*) echo dylib ;;
        *) echo so ;;
    esac
}

# header.sh --verify of every native library.
native_headers() {
    for d in $native_header_dirs; do
        step "$d/header.sh" --verify
    done
}

# The dynamic libraries of all eight crates into $CARGO_TARGET_DIR/release,
# which is what the darwin and Windows language jobs call instead of building
# `-p weida-c` on their own (windows.ps1 has the PowerShell twin,
# Build-NativeLibs). The static libweida_full.a is built separately
# (native_static): a staticlib is never a manifest crate type, because on
# Windows a third crate type made the debug links fail on the PDB.
native_build() {
    set --
    for c in $native_crates; do
        set -- "$@" -p "$c"
    done
    step cargo build --release --locked "$@"
}

# libweida_full.a, the only static archive Go and Swift link (the Swift job
# builds its own Apple slices).
native_static() {
    step cargo rustc --release --locked -p weida-full-c --lib --crate-type staticlib
}

# libweida_full.a as the Go module links and publishes it: the built archive
# without its LTO and embedded linker-option sections, by the platform's own
# GNU objcopy. The go command refuses a #cgo -L directory that holds an
# archive with such sections (Go 1.27's checkLinkerFlags), which a program
# built with weida-fetch's link file has (docs/libraries/weida-go.md,
# "Packaging"), and Rust's standard library objects carry LLVM bitcode
# (.llvmbc, .llvmcmd), which only LTO reads. $1 is the archive, $2 the copy.
go_static() {
    step objcopy --remove-section=.llvmbc --remove-section=.llvmcmd --remove-section='.llvm.lto*' \
        --remove-section='.gnu.lto_*' --remove-section=.linker-options --remove-section=.deplibs "$1" "$2"
    step ls -l "$1" "$2"
}

# The C ABI and the Python package on it (docs/decisions/0045): every native
# library's committed header matches what cbindgen derives, the Python tests
# run against an editable install, and the native libraries and the wheel are
# handed on in $CI_OUTPUT for the language jobs:
#   lib/         every dynamic library (libweida, libweida_<p> for p in
#                mqtt nats amqp nng zmq http, libweida_full)
#   lib-static/  libweida_full.a without its LTO sections (go_static), apart
#                from lib/ so that a -L to lib/ cannot pick a static library
#   include/     every header (weida.h, weida_easy.h, weida_<p>.h)
#   wheels/      one wheel per Python distribution (python_dists)
# The python-linux- jobs retag the wheel manylinux and install it, the js-,
# jvm- and beam- jobs build their native glue against lib/, the go- jobs link
# lib-static/'s libweida_full.a. The nightly and a release tag also run every
# library's C smoke (the crates' smoke.sh, then the peerless ones again
# against the handed-on files), the C test of the loader stubs (every smoke
# through its stub, on its own library and on libweida_full, and one
# instance per file), the export check of libweida_full and the wheel's
# smoke in a fresh virtualenv.
c_abi() {
    native_headers

    venv="$CI_WORKSPACE/.ci-cache/venv"
    step python3 -m venv "$venv"
    step "$venv/bin/pip" install cffi hatchling pytest pytest-timeout pytest-socket cryptography
    step "$venv/bin/pip" install --no-build-isolation -e crates/py/weida-py

    case $(tier) in
        ci) step "$venv/bin/python" -m pytest crates/py/weida-py/tests ;;
        *) step "$venv/bin/python" -m pytest crates/py/weida-py/tests/unit ;;
    esac

    mkdir -p "$CI_OUTPUT/lib" "$CI_OUTPUT/lib-static" "$CI_OUTPUT/include" "$CI_OUTPUT/wheels"
    for d in $python_dists; do
        step "$venv/bin/pip" wheel --no-build-isolation --no-deps -w "$CI_OUTPUT/wheels" "${d#*=}"
    done
    native_build
    native_static
    ext=$(native_ext)
    for n in $native_libs; do
        cp "$CARGO_TARGET_DIR/release/lib$n.$ext" "$CI_OUTPUT/lib/"
    done
    go_static "$CARGO_TARGET_DIR/release/libweida_full.a" "$CI_OUTPUT/lib-static/libweida_full.a"
    # libweida_full's include/ holds a verified copy of every header.
    cp crates/weida-full-c/include/*.h "$CI_OUTPUT/include/"
    echo "== hand-off in $CI_OUTPUT"
    (cd "$CI_OUTPUT" && find lib lib-static include wheels -type f | sort)

    if [ "$(tier)" = ci ]; then
        for d in $native_header_dirs; do
            step "$d/smoke.sh"
        done
        step crates/weida-c-core/tools/dynload/test.sh
        step crates/weida-full-c/exports.sh
        # The standalone libraries without a loopback peer and libweida_full,
        # again against the files handed on.
        for n in weida full http nng; do
            WEIDA_SMOKE_DIR="$CI_OUTPUT" smoke_libweida "$n"
        done
        WEIDA_PY_PYTHON="$venv/bin/python" step crates/py/weida-py/package.sh
        # The foreign peer of the amqp interop tests, built once here and
        # handed on for the python- jobs (python_peers puts it where the
        # tests look).
        step cargo build --release --locked -p weida-amqp --example fe2o3_peer
        mkdir -p "$CI_OUTPUT/peers"
        cp "$CARGO_TARGET_DIR/release/examples/fe2o3_peer" "$CI_OUTPUT/peers/"
    fi
}

# The native libraries a c-abi job of this platform handed on (c_abi's layout).
libweida_input() {
    echo "$CI_INPUTS/c-abi-$CI_PLATFORM"
}

# Compiles a C smoke with this image's C compiler against the handed-on
# headers and library and runs it: proves the C toolchain every binding's glue
# needs, and that the library, built on trixie, loads with this image's libc.
# Prints "c smoke: ok". $1 names the library: weida (the default, and what
# every language job runs), full (libweida_full, running weida's smoke), or
# a standalone library whose smoke needs no peer: http, nng. The others
# (mqtt, nats, amqp, zmq) start a loopback peer and are run by their crates'
# smoke.sh in c_abi. $WEIDA_SMOKE_DIR overrides libweida_input (c_abi itself).
smoke_libweida() {
    in="${WEIDA_SMOKE_DIR:-$(libweida_input)}"
    case "${1:-weida}" in
        weida) lib=weida src=crates/weida-c/tests/c/smoke.c ;;
        full) lib=weida_full src=crates/weida-c/tests/c/smoke.c ;;
        http) lib=weida_http src=crates/http/weida-http-c/tests/c/smoke.c ;;
        nng) lib=weida_nng src=crates/nng/weida-nng-c/tests/c/smoke.c ;;
        *) echo "smoke_libweida: no peerless smoke for $1" >&2; return 1 ;;
    esac
    step cc -std=c11 -Wall -Wextra -Werror -I "$in/include" "$src" \
        -L "$in/lib" "-l$lib" -o "/tmp/$lib-smoke"
    step env LD_LIBRARY_PATH="$in/lib" "/tmp/$lib-smoke"
}

# Node, Bun and Deno for a host job, at the js image's versions: the image
# node:26-trixie ran Node 26.13.0 in pipeline #214, and js.Containerfile pins
# Bun 1.4.4 and Deno 2.9.8. These versions must follow js.Containerfile, and
# so must js-windows-amd64.ps1's.
# Each tool is downloaded once into the warm workspace, through a temporary
# directory, so an interrupted download never leaves a half directory at
# the final path.
js_env() {
    node_version=26.13.0 bun_version=1.4.4 deno_version=2.9.8
    case "$CI_PLATFORM" in
        darwin-arm64) node_asset=darwin-arm64 bun_asset=bun-darwin-aarch64 deno_asset=deno-aarch64-apple-darwin ;;
        *) echo "no JavaScript runtimes for $CI_PLATFORM" >&2; return 1 ;;
    esac
    js="$CI_WORKSPACE/.ci-cache/js"
    node_dir="$js/node-v$node_version-$node_asset"
    bun_dir="$js/bun-$bun_version"
    deno_dir="$js/deno-$deno_version"
    mkdir -p "$js"
    rm -rf "$js"/dl.*

    if [ ! -x "$node_dir/bin/node" ]; then
        tmp=$(mktemp -d "$js/dl.XXXXXX")
        curl -fLsS "https://nodejs.org/dist/v$node_version/node-v$node_version-$node_asset.tar.gz" |
            tar xzf - -C "$tmp"
        [ -x "$tmp/node-v$node_version-$node_asset/bin/node" ]
        mv "$tmp/node-v$node_version-$node_asset" "$node_dir"
        rm -rf "$tmp"
    fi
    if [ ! -x "$bun_dir/bun" ]; then
        js_fetch_zip "https://github.com/oven-sh/bun/releases/download/bun-v$bun_version/$bun_asset.zip" bun "$bun_dir"
    fi
    if [ ! -x "$deno_dir/deno" ]; then
        js_fetch_zip "https://github.com/denoland/deno/releases/download/v$deno_version/$deno_asset.zip" deno "$deno_dir"
    fi
    export PATH="$node_dir/bin:$bun_dir:$deno_dir:$PATH"
}

# js_env's download of one zip holding the executable <binary> into <dir>.
js_fetch_zip() {
    tmp=$(mktemp -d "$js/dl.XXXXXX")
    curl -fLsS -o "$tmp/download.zip" "$1"
    unzip -oqj "$tmp/download.zip" -d "$tmp/out"
    [ -x "$tmp/out/$2" ]
    mv "$tmp/out" "$3"
    rm -rf "$tmp"
}

# uv for a host job, at python.Containerfile's version (keep them equal),
# downloaded once into the warm workspace through a temporary directory.
# Its interpreters go to the workspace too, and only uv-managed ones are used,
# never the host's (atik's is Xcode's).
uv_env() {
    uv_version=0.12.2
    case "$CI_PLATFORM" in
        darwin-arm64) uv_asset=uv-aarch64-apple-darwin ;;
        *) echo "no uv for $CI_PLATFORM" >&2; return 1 ;;
    esac
    tools="$CI_WORKSPACE/.ci-cache/uv-bin"
    uv_dir="$tools/uv-$uv_version"
    mkdir -p "$tools"
    rm -rf "$tools"/dl.*
    if [ ! -x "$uv_dir/uv" ]; then
        tmp=$(mktemp -d "$tools/dl.XXXXXX")
        curl -fLsS "https://github.com/astral-sh/uv/releases/download/$uv_version/$uv_asset.tar.gz" |
            tar xzf - -C "$tmp"
        [ -x "$tmp/$uv_asset/uv" ]
        mv "$tmp/$uv_asset" "$uv_dir"
        rm -rf "$tmp"
    fi
    export PATH="$uv_dir:$PATH"
    export UV_CACHE_DIR="$CI_WORKSPACE/.ci-cache/uv"
    export UV_PYTHON_INSTALL_DIR="$CI_WORKSPACE/.ci-cache/uv-python"
    export UV_PYTHON_PREFERENCE=only-managed
}

# Runs a command in a directory (a function, so `step` can time it).
in_dir() {
    dir=$1
    shift
    (cd "$dir" && "$@")
}

# The tests of a distribution's package: both tiers on the nightly and a
# release tag, the unit tier otherwise.
python_tests() {
    case $(tier) in
        ci) echo tests ;;
        *) echo tests/unit ;;
    esac
}

# Each python- job's check of the wheels in the directory $1 (docs/decisions/0046),
# on the interpreters that follow as name:uv-request; $2 is the platform tag
# pattern the wheels must carry. First crates/py/shared/check_wheels.py (one
# wheel per distribution of python_dists, the workspace version, py3-none and
# $2, one native library, the shared sources equal to crates/py/shared) and
# `twine check --strict`. Then, per interpreter:
#   - every distribution on its own, in a fresh virtualenv with only its wheel
#     and the test tools: it imports (on the free-threaded one, name
#     cpython-ft, leaving the GIL disabled) and its tests run against the
#     installed wheel from the package directory: the unit tier on a push or
#     manual run, both tiers on the nightly and a release tag. Interop tests
#     skip where their peer is absent (WP-32); the amqp peer is
#     $CARGO_TARGET_DIR/release/examples/fe2o3_peer where a job provides it.
#   - the combination: `weida[full]` installed from the wheels (find-links, no
#     index), each package's combination.py (both packages open the one
#     libweida_full), then weida's tests and each protocol's unit tests in
#     that environment.
# `cryptography` goes into the CPython venvs that have a GIL only (decision
# 0047: the package works without it). The nightly and a release tag also run
# every smoke.py in a virtualenv that holds only its wheel, with no cargo on PATH.
python_check() {
    wheels=$1 tag=$2
    shift 2
    names=
    for d in $python_dists; do names="$names ${d%%=*}"; done
    step uv run --no-project --python cpython-3.14.7 crates/py/shared/check_wheels.py "$wheels" "$tag" $names
    step uvx --from twine==7.0.0 twine check --strict "$wheels"/*.whl
    tools="pytest pytest-timeout pytest-socket"
    for pair in "$@"; do
        name=${pair%%:*} request=${pair#*:}
        case $name in cpython | cpython313) extra=cryptography ;; *) extra= ;; esac
        venv="$CI_WORKSPACE/.ci-cache/venv-$name"
        for d in $python_dists; do
            dist=${d%%=*} dir=${d#*=}
            step uv venv --clear --python "$request" "$venv"
            step uv pip install --python "$venv" "$wheels/$dist"-*.whl $tools $extra
            step "$venv/bin/python" -c "import sys, $dist; print(sys.version); print('$dist', getattr($dist, 'version', lambda: $dist.CARGO_VERSION)())"
            if [ "$name" = cpython-ft ]; then
                step "$venv/bin/python" -c "import sys, $dist; assert not sys._is_gil_enabled(), 'importing $dist re-enabled the GIL'; print('free-threaded: GIL disabled')"
            fi
            if [ -d "$dir/tests" ]; then
                step in_dir "$dir" "$venv/bin/python" -m pytest -p no:cacheprovider "$(python_tests)"
            fi
        done

        # The combination. `--no-cache`: a wheel found through --find-links is
        # cached by its file name, which a `-dev` version keeps from one
        # pipeline to the next, so uv would install an earlier pipeline's wheel.
        step uv venv --clear --python "$request" "$venv"
        step uv pip install --python "$venv" cffi $tools $extra
        step uv pip install --python "$venv" --no-cache --no-index --find-links "$wheels" "weida[full]"
        version=$("$venv/bin/python" -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["workspace"]["package"]["version"])')
        here=$(pwd)
        fresh=$(mktemp -d)
        for d in $python_dists; do
            dir=${d#*=}
            if [ -f "$dir/combination.py" ]; then
                step in_dir "$fresh" env WEIDA_WORKSPACE_VERSION="$version" "$venv/bin/python" "$here/$dir/combination.py"
            fi
        done
        rm -rf "$fresh"
        for d in $python_dists; do
            dir=${d#*=}
            if [ -d "$dir/tests/unit" ]; then
                step in_dir "$dir" "$venv/bin/python" -m pytest -p no:cacheprovider tests/unit
            fi
        done
    done
    if [ "$(tier)" = ci ]; then
        venv="$CI_WORKSPACE/.ci-cache/venv-smoke"
        for d in $python_dists; do
            dist=${d%%=*} dir=${d#*=}
            step uv venv --clear --python cpython-3.14.7 "$venv"
            step uv pip install --python "$venv" "$wheels/$dist"-*.whl
            version=$("$venv/bin/python" -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["workspace"]["package"]["version"])')
            step env PATH=/usr/bin:/bin WEIDA_WORKSPACE_VERSION="$version" "$venv/bin/python" "$dir/smoke.py"
        done
    fi
}

# The JavaScript packages' check (docs/libraries/weida-js.md) against the
# native libraries in the directory $1: crates/js/shared/check.mjs finds
# every package of crates/js and checks each by the package contract of
# crates/js/shared/README.md (its build, shared copies, unit tests and
# in-process smoke under Node, Bun and Deno; the nightly and a release tag
# add its integration tests, its full smoke and its tarball in a fresh
# project, then the combination of all of them), so a new package needs no
# job edit. Each package's prebuild is handed on as
# $CI_OUTPUT/prebuilds/<package>/<target>/, which publish-npm reads as
# $CI_INPUTS/<job>/prebuilds/<package>/<target>/.
js_check() {
    step node --version
    step bun --version
    step deno --version
    step cc --version
    step node crates/js/shared/check.mjs "$(tier)" "$1" "$CI_OUTPUT"
}

# The JVM packages' check (docs/libraries/weida-jvm.md) against the native
# libraries in the directory $1: crates/jvm/shared/check.sh finds every
# package of crates/jvm and checks each by the package contract of
# crates/jvm/shared/README.md (its build, natives inside its jar, and its
# unit tests; the nightly and a release tag add its io tests and its jar
# alone in a fresh directory with its smoke, then the combination of all of
# them), so a new package needs no job edit. Each package's jar, with this
# platform's natives inside, is handed on as $CI_OUTPUT/jars/<name>.jar, which
# a publish job reads as $CI_INPUTS/<job>/jars/<name>.jar.
jvm_check() {
    step java -version
    step cc --version
    step crates/jvm/shared/check.sh "$(tier)" "$1" "$CI_OUTPUT"
}

# The BEAM applications' check (docs/libraries/weida-beam.md) against the
# native libraries in the directory $1: crates/beam/shared/check.sh finds
# every application of crates/beam and checks each by the application
# contract of crates/beam/shared/README.md (its NIF and libraries in
# priv/<platform>/, its EUnit unit tier and its in-process Elixir smoke; the
# nightly and a release tag add its integration tier, its full smoke and the
# application as its package in a fresh directory, then the combination of
# all of them), so a new application needs no job edit. Each application's
# priv/<platform>/ is handed on as $CI_OUTPUT/beam/<app>/priv/<platform>/,
# which publish-hex reads as $CI_INPUTS/<job>/beam/<app>/priv/<platform>/,
# stripped of its symbol tables as Debian strips a shared library (the
# dynamic symbols, which dlopen and the loader stubs use, stay): with them,
# weida_native_full's libweida_full of both Linux platforms is over the
# 16 MiB a Hex package may have. publish-hex installs the stripped
# linux-amd64 natives and runs their smoke.
beam_check() {
    step erl -noshell -eval 'io:format("~s~n",[erlang:system_info(otp_release)]),halt().'
    step elixir --version
    step rebar3 version
    step cc --version
    step crates/beam/shared/check.sh "$(tier)" "$1" "$CI_OUTPUT"
    step find "$CI_OUTPUT/beam" -type f -name '*.so' -exec strip --strip-unneeded {} +
    step du -ab "$CI_OUTPUT/beam"
}

# The Go module's check (docs/libraries/weida-go.md) against the static
# libweida_full.a in the directory $1: crates/go/weida/check.sh checks
# include/ against the workspace's headers, vets and tests every package of
# the module (`./...`, so a new package needs no job edit; the nightly and a
# release tag add the integration tier), builds the combination of every
# package and the QUIC smoke, checks that neither needs a weida shared
# library and that the libraries' machinery is linked once, and runs them
# (the smoke, which needs sockets, on the nightly and a release tag). Then
# crates/github-release, the GitHub client of publish-go and publish-swift:
# gofmt and vet, and on the nightly and a release tag its tests against a
# stand-in of GitHub's release API on a local HTTP server.
go_check() {
    step cc --version
    export GOCACHE="$CI_WORKSPACE/.ci-cache/go-build"
    step crates/go/weida/check.sh "$(tier)" "$1"
    step sh -c 'unformatted=$(gofmt -l crates/github-release); [ -z "$unformatted" ] || { echo "not gofmt-formatted: $unformatted" >&2; exit 1; }'
    step go -C crates/github-release vet -tags integration ./...
    if [ "$(tier)" = ci ]; then
        step go -C crates/github-release test -count=1 -tags integration ./...
    fi
}
