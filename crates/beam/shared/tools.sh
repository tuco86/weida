# What the scripts of crates/beam/shared share (README.md): the workspace,
# the application contract's files and the platform. Sourced, not run: each
# script sets $shared to this directory first.

root=$(cd "$shared/../../.." && pwd)
beam="$root/crates/beam"

fail() {
    echo "$(basename "$0"): $*" >&2
    exit 1
}

# Runs one command as a visible, timed step, like the CI's `step`.
run() {
    printf '== %s\n' "$*"
    run_start=$(date +%s)
    if "$@"; then
        printf '== %s: %s s\n' "$*" "$(($(date +%s) - run_start))"
    else
        run_code=$?
        printf '== %s failed after %s s\n' "$*" "$(($(date +%s) - run_start))"
        return "$run_code"
    fi
}

# Runs a command in a directory (a function, so `run` can time it).
in_dir() {
    (cd "$1" && shift && "$@")
}

# The [workspace.package] version of the root Cargo.toml.
workspace_version() {
    awk '
        /^\[/ { section = $0 }
        section == "[workspace.package]" && $1 == "version" { gsub(/"/, "", $3); print $3; exit }
    ' "$root/Cargo.toml"
}

# This host's platform as priv/ names it (weida_core:platform/0, prebuilt.sh):
# linux-amd64, linux-arm64, darwin-arm64.
host_platform() {
    case $(uname -s) in
        Linux) os=linux ;;
        Darwin) os=darwin ;;
        *) fail "no NIF build for $(uname -s)" ;;
    esac
    case $(uname -m) in
        x86_64 | amd64) arch=amd64 ;;
        aarch64 | arm64) arch=arm64 ;;
        *) arch=$(uname -m) ;;
    esac
    echo "$os-$arch"
}

# The dynamic library suffix of this host.
library_ext() {
    case $(uname -s) in
        Darwin) echo dylib ;;
        *) echo so ;;
    esac
}

# The directory of erl_nif.h of the `erl` on PATH.
erts_include() {
    erl -noshell -eval \
        'io:format("~s/erts-~s/include", [code:root_dir(), erlang:system_info(version)]), halt().'
}

# Prepares this host for compiling a NIF and sets $nif_link to its link
# flags: on macOS the VM's functions resolve when it loads the NIF
# (-undefined dynamic_lookup), and SDKROOT is the SDK of the selected
# developer directory, as rustc picks it (without it cc takes xcrun's default
# SDK, which can be a newer CommandLineTools SDK whose .tbd files that
# toolchain's ld cannot read).
nif_host() {
    case $(uname -s) in
        Darwin)
            nif_link="-undefined dynamic_lookup"
            if [ -z "${SDKROOT:-}" ]; then
                SDKROOT=$(xcrun --sdk macosx --show-sdk-path)
                export SDKROOT
            fi
            ;;
        *) nif_link= ;;
    esac
}

# Copies an application as rebar3 built it (<built> is _build/default/lib/<name>
# or a checkout of it) to <dest>: its ebin/ and its priv/, links followed, as
# a release or an installed package holds it.
copy_app() {
    mkdir -p "$2"
    cp -R "$1/ebin" "$2/"
    if [ -e "$1/priv" ]; then
        cp -RL "$1/priv" "$2/"
    fi
}

# The name of the application in <app-dir>: the <name> of its
# src/<name>.app.src; empty for a directory that is none.
app_name() {
    for app_src in "$1"/src/*.app.src; do
        if [ -f "$app_src" ]; then
            basename "$app_src" .app.src
        fi
        return 0
    done
}

# Every application of crates/beam (a directory with src/<name>.app.src), one
# absolute path per line, in check order: weida_core, which every other one
# depends on; weida_native_full; the protocol applications by name; weida
# last, as crates/jvm/shared/tools.sh orders the JVM packages.
apps() {
    for d in "$beam"/*/; do
        d=${d%/}
        name=$(app_name "$d")
        [ -n "$name" ] || continue
        case $name in
            weida_core) rank=0 ;;
            weida_native_full) rank=1 ;;
            weida) rank=3 ;;
            *) rank=2 ;;
        esac
        printf '%s %s %s\n' "$rank" "$name" "$d"
    done | sort -k1,1n -k2,2 | cut -d' ' -f3-
}

# The EUnit modules of one tier of <app-dir>, comma-separated for `rebar3
# eunit --module=`: `unit` the test/*_tests.erl whose name does not end in
# _io_tests, `io` those that do (README.md, "The application contract").
test_modules() {
    for test_file in "$1"/test/*_tests.erl; do
        [ -f "$test_file" ] || continue
        test_module=$(basename "$test_file" .erl)
        case $test_module in
            *_io_tests) [ "$2" = io ] || continue ;;
            *) [ "$2" = unit ] || continue ;;
        esac
        printf '%s\n' "$test_module"
    done | paste -sd, -
}

# ERL_LIBS for an application built by rebar3 in <app-dir>: its own
# applications and its checkout dependencies (weida_core).
erl_libs() {
    printf '%s:%s' "$1/_build/default/lib" "$1/_build/default/checkouts"
}

# The hex sha256 of a file.
sha256_hex() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d' ' -f1
    else
        shasum -a 256 "$1" | cut -d' ' -f1
    fi
}

# Fails when the NIF <file> links a weida library: it opens its C library at
# run time (<library>_dyn.h), so it has no NEEDED entry (ELF) or load command
# (Mach-O) for one.
no_weida_needed() {
    case $(head -c 4 "$1" | od -An -c | tr -d ' ') in
        177ELF) linked=$(readelf -d "$1" | grep NEEDED || true) ;;
        # The first entry of a Mach-O file is itself.
        *) linked=$(otool -L "$1" | tail -n +2 || true) ;;
    esac
    if printf '%s\n' "$linked" | grep -q 'libweida'; then
        printf '%s\n' "$linked" >&2
        fail "$1 links a weida library; a NIF opens its library at run time"
    fi
    echo "$1: links no weida library"
}
