# What the scripts of crates/jvm/shared share (crates/jvm/shared/README.md):
# the workspace, the package contract's files, the generated sources and the
# JNI library's compile. Sourced, not run: each script sets $shared to this
# directory first.

root=$(cd "$shared/../../.." && pwd)
core="$root/crates/jvm/weida-jvm-core"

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

# The [workspace.package] version of the root Cargo.toml.
workspace_version() {
    awk '
        /^\[/ { section = $0 }
        section == "[workspace.package]" && $1 == "version" { gsub(/"/, "", $3); print $3; exit }
    ' "$root/Cargo.toml"
}

# JAVA_HOME from the environment; else the selected JDK on macOS
# (/usr/bin/javac there is a launcher, not the JDK's), else the JDK of javac
# on PATH.
java_home() {
    if [ -z "${JAVA_HOME:-}" ]; then
        if [ -x /usr/libexec/java_home ]; then
            JAVA_HOME=$(/usr/libexec/java_home)
        else
            javac_path=$(command -v javac) || fail "set JAVA_HOME, or put javac on PATH"
            # readlink -f resolves the /usr/bin/javac symlink chain to the JDK.
            JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$javac_path")")")
        fi
    fi
    export JAVA_HOME
}

# This host's platform as the jars name it (weida-jvm-core's Natives):
# linux-amd64, linux-arm64, darwin-arm64.
host_platform() {
    case $(uname -s) in
        Linux) os=linux ;;
        Darwin) os=darwin ;;
        *) fail "no JVM package build for $(uname -s)" ;;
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

# The value of <key> in <package-dir>/package.properties; empty when absent.
prop() {
    awk -v key="$2" '
        /^[ \t]*#/ { next }
        { i = index($0, "=") }
        i > 0 && substr($0, 1, i - 1) == key { print substr($0, i + 1); exit }
    ' "$1/package.properties"
}

# Every package of crates/jvm (a directory with a package.properties), one
# absolute path per line, in build order: weida-jvm-core, which every other
# one compiles against; weida-native-full; the protocol packages by name;
# weida-jvm last, as crates/js/shared/tools.mjs orders the npm packages.
packages() {
    for d in "$root"/crates/jvm/*/; do
        d=${d%/}
        [ -f "$d/package.properties" ] || continue
        name=$(prop "$d" name)
        case $name in
            weida-jvm-core) rank=0 ;;
            weida-native-full) rank=1 ;;
            weida-jvm) rank=3 ;;
            *) rank=2 ;;
        esac
        printf '%s %s %s\n' "$rank" "$name" "$d"
    done | sort -k1,1n -k2,2 | cut -d' ' -f3-
}

# The jar a package's build.sh makes.
jar_of() {
    echo "$1/build/$(prop "$1" name).jar"
}

# The hex sha256 of a file.
sha256_hex() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d' ' -f1
    else
        shasum -a 256 "$1" | cut -d' ' -f1
    fi
}

# Fails when the JNI library <file> links a weida library: it opens its C
# library at run time (weida_dyn.h), so it has no NEEDED entry (ELF) or load
# command (Mach-O) for one. [readelf] is the ELF reader to use (the NDK's
# llvm-readelf for the Android builds; default readelf).
no_weida_needed() {
    case $(head -c 4 "$1" | od -An -c | tr -d ' ') in
        177ELF) linked=$("${2:-readelf}" -d "$1" | grep NEEDED || true) ;;
        # The first entry of a dylib is its own install name.
        *) linked=$(otool -L "$1" | tail -n +2 | grep -vF "$(basename "$1") (" || true) ;;
    esac
    if printf '%s\n' "$linked" | grep -q 'libweida'; then
        printf '%s\n' "$linked" >&2
        fail "$1 links a weida library; a JNI library opens its library at run time"
    fi
    echo "$1: links no weida library"
}

# The sources a package's build generates, into <out>/java and <out>/c
# (README.md, "Kind tables"): Kind.java and kinds.c from src/main/kinds.txt
# (crates/jvm/shared/tools/Kinds.java), and the class version.class names,
# holding the workspace version as VERSION, both in java.package.
generate() {
    gen_pkg=$1 gen_out=$2
    rm -rf "$gen_out"
    mkdir -p "$gen_out/java" "$gen_out/c"
    gen_package=$(prop "$gen_pkg" java.package)
    gen_dir="$gen_out/java/$(printf '%s' "$gen_package" | tr . /)"
    if [ -f "$gen_pkg/src/main/kinds.txt" ]; then
        [ -n "$gen_package" ] || fail "$gen_pkg: src/main/kinds.txt needs java.package in package.properties"
        gen_library=$(prop "$gen_pkg" library)
        # The class path is the generator's own directory: the launcher looks
        # up the unnamed package on it, and the default, the working
        # directory, may hold names the platform's encoding cannot read.
        "$JAVA_HOME/bin/java" -cp "$shared/tools" "$shared/tools/Kinds.java" "$gen_pkg/src/main/kinds.txt" \
            "$root/$(prop "$gen_pkg" crate)/include/$gen_library.h" "$gen_package" \
            "$gen_dir/Kind.java" "$gen_out/c/kinds.c"
    elif [ -d "$gen_pkg/src/main/c" ]; then
        fail "$gen_pkg: a JNI library (src/main/c) needs src/main/kinds.txt"
    fi
    gen_class=$(prop "$gen_pkg" version.class)
    if [ -n "$gen_class" ]; then
        [ -n "$gen_package" ] || fail "$gen_pkg: version.class needs java.package in package.properties"
        mkdir -p "$gen_dir"
        cat >"$gen_dir/$gen_class.java" <<EOF
// Generated by crates/jvm/shared/tools.sh (generate); do not edit.
package $gen_package;

/** The workspace version this package was built at. */
final class $gen_class {
    private $gen_class() {}

    static final String VERSION = "$(workspace_version)";
}
EOF
    fi
}

# Compiles the JNI library of <pkg> with the C compiler <cc> into <out>: the
# package's src/main/c, the shared sources of src/, the generated kinds.c of
# <generated>/c and the loader stub of its C crate (src/<library>_dyn.c),
# with <LIBRARY>_DYN_EXPECTED_VERSION the workspace version. It does not link
# the library. Further arguments go to the compiler before the sources (the
# JDK's include directories for jni.h; the NDK's clang has its own).
jni_compile() {
    jni_cc=$1 jni_pkg=$2 jni_generated=$3 jni_out=$4
    shift 4
    jni_library=$(prop "$jni_pkg" library)
    jni_crate="$root/$(prop "$jni_pkg" crate)"
    jni_expected=$(printf '%s' "$jni_library" | tr '[:lower:]' '[:upper:]')_DYN_EXPECTED_VERSION
    "$jni_cc" -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared "$@" \
        -I "$jni_crate/include" -I "$jni_pkg/src/main/c" -I "$shared/src" \
        "-D$jni_expected=\"$(workspace_version)\"" \
        "$jni_pkg"/src/main/c/*.c "$shared"/src/*.c "$jni_generated/c/kinds.c" \
        "$jni_crate/src/${jni_library}_dyn.c" \
        -ldl -o "$jni_out"
}
