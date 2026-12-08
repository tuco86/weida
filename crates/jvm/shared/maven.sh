#!/bin/sh
# The Maven Central artifacts of every package of crates/jvm (README.md,
# "Publishing"), as a Maven repository under <repo-dir>:
# io/github/tuco86/<artifactId>/<version>/. .zeughaus-ci/publish-maven.sh
# runs it with what the jvm-linux-* jobs and android-libweida hand on; no
# package is named anywhere but in its own package.properties.
#
#   maven.sh stage <repo-dir> <android-dir> <jars-dir>...
#     Per package, in build order (tools.sh, packages), two components:
#     <name>, packaging jar: the jar of the first <jars-dir> (one per platform
#       job: jvm-linux-amd64's and jvm-linux-arm64's jars/) with the
#       native/<platform>/ trees of all of them merged in; every other entry
#       must be the same in each;
#     <name>-android, packaging aar: an AAR of <android-dir>/<name>/
#       (android-libweida's classes.jar and jni/<abi>/), with an
#       AndroidManifest.xml (package: java.package; minSdk 24), an empty R.txt
#       and proguard.txt (consumer-rules.pro, then the package's own
#       src/main/consumer-rules.pro);
#     each with its POM, a sources jar (src/main/java and the generated
#     sources) and a javadoc jar.
#   maven.sh sign <repo-dir> <key> <passphrase-file>
#     Beside every file: <file>.asc (gpg's detached signature with <key> of
#     $GNUPGHOME), <file>.md5 and <file>.sha1.
#   maven.sh check <repo-dir>
#     Every component complete, as Maven Central requires: its main file,
#     POM, sources and javadoc jars, each with a signature that verifies and
#     checksums that match; the POM's required fields; a jar's natives each
#     with its .sha256, an AAR's manifest, classes and rules. Lists every
#     file.
#   maven.sh bundle <repo-dir> <zip> [<artifactId>...]
#     The Central Portal's upload bundle: the components named (default all),
#     their directories in one zip.
#   maven.sh components
#     The artifactId of every component, one per line.
#   maven.sh group
#     The groupId, which is also the Central Portal namespace.
set -eu

shared=$(cd "$(dirname "$0")" && pwd)
. "$shared/tools.sh"

group=io.github.tuco86
group_path=$(echo "$group" | tr . /)
abis="arm64-v8a armeabi-v7a x86_64 x86"

usage() {
    sed -n '/^#   maven.sh/,/^set -eu/p' "$0" | grep '^#   maven.sh' | sed 's/^# *//' >&2
    exit 2
}

# A [workspace.package] string of the root Cargo.toml.
cargo_field() {
    awk -v key="$1" '
        /^\[/ { section = $0 }
        section == "[workspace.package]" && $1 == key { gsub(/"/, "", $3); print $3; exit }
    ' "$root/Cargo.toml"
}

xml() {
    printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'
}

# pom <artifactId> <packaging> <description> [<artifactId>:<type>:<optional>]...
pom() {
    p_artifact=$1 p_packaging=$2 p_description=$3
    shift 3
    p_homepage=$(cargo_field homepage)
    p_repository=$(cargo_field repository)
    cat <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>$group</groupId>
  <artifactId>$p_artifact</artifactId>
  <version>$version</version>
  <packaging>$p_packaging</packaging>
  <name>$p_artifact</name>
  <description>$(xml "$p_description")</description>
  <url>$p_homepage</url>
  <licenses>
    <license>
      <name>MIT</name>
      <url>https://opensource.org/license/mit</url>
      <distribution>repo</distribution>
      <comments>MIT OR Apache-2.0, at the user's option</comments>
    </license>
    <license>
      <name>Apache-2.0</name>
      <url>https://www.apache.org/licenses/LICENSE-2.0</url>
      <distribution>repo</distribution>
      <comments>MIT OR Apache-2.0, at the user's option</comments>
    </license>
  </licenses>
  <developers>
    <developer>
      <id>tuco86</id>
      <name>Hannes Uebelacker</name>
      <url>https://github.com/tuco86</url>
    </developer>
  </developers>
  <scm>
    <connection>scm:git:$p_repository.git</connection>
    <developerConnection>scm:git:$p_repository.git</developerConnection>
    <url>$p_repository</url>
  </scm>
  <issueManagement>
    <system>GitHub</system>
    <url>$p_repository/issues</url>
  </issueManagement>
EOF
    if [ $# -gt 0 ]; then
        echo "  <dependencies>"
        for p_dep in "$@"; do
            p_id=${p_dep%%:*} p_rest=${p_dep#*:}
            p_type=${p_rest%%:*} p_optional=${p_rest#*:}
            echo "    <dependency>"
            echo "      <groupId>$group</groupId>"
            echo "      <artifactId>$p_id</artifactId>"
            echo "      <version>$version</version>"
            [ "$p_type" = jar ] || echo "      <type>$p_type</type>"
            [ "$p_optional" = true ] && echo "      <optional>true</optional>"
            echo "    </dependency>"
        done
        echo "  </dependencies>"
    fi
    echo "</project>"
}

# merge <out-jar> <name> <jars-dir>...: the first jar with every jar's
# native/ merged in; fails when any other entry differs.
merge() {
    m_out=$1 m_name=$2
    shift 2
    m_work=$(mktemp -d)
    m_first= m_n=0
    for m_dir in "$@"; do
        m_jar="$m_dir/$m_name.jar"
        [ -f "$m_jar" ] || fail "$m_jar is missing: that job handed on no jar of $m_name"
        m_n=$((m_n + 1))
        mkdir "$m_work/$m_n"
        (cd "$m_work/$m_n" && "$JAVA_HOME/bin/jar" xf "$m_jar")
        if [ -z "$m_first" ]; then
            m_first="$m_work/$m_n"
            continue
        fi
        diff -r -x native -x META-INF "$m_first" "$m_work/$m_n" >&2 ||
            fail "$m_jar differs from $1/$m_name.jar outside native/: the jobs built different classes"
        if [ -d "$m_work/$m_n/native" ]; then
            mkdir -p "$m_first/native"
            cp -R "$m_work/$m_n/native/." "$m_first/native/"
        fi
    done
    mv "$m_first/META-INF/MANIFEST.MF" "$m_work/MANIFEST.MF"
    "$JAVA_HOME/bin/jar" --create --file "$m_out" --manifest "$m_work/MANIFEST.MF" -C "$m_first" .
    rm -rf "$m_work"
}

# Fails unless <jar> carries <entry>.
has_entry() {
    "$JAVA_HOME/bin/jar" tf "$1" | grep -qxF "$2" || fail "$1 lacks $2"
}

stage() {
    [ $# -ge 3 ] || usage
    repo=$1 android=$2
    shift 2
    mkdir -p "$repo"
    repo=$(cd "$repo" && pwd)
    core_jar="$1/$(prop "$core" name).jar"
    list=$(packages)
    saved_ifs=$IFS
    IFS='
'
    for pkg in $list; do
        IFS=$saved_ifs
        name=$(prop "$pkg" name)
        library=$(prop "$pkg" library)
        description=$(prop "$pkg" description)
        java_package=$(prop "$pkg" java.package)
        [ -n "$description" ] || fail "$pkg/package.properties has no description, which a POM needs"
        [ -n "$java_package" ] || fail "$pkg/package.properties has no java.package, which an AAR's manifest needs"
        printf '\n== %s %s\n' "$name" "$version"
        work=$(mktemp -d)

        # The jar, its natives of every platform job.
        dir="$repo/$group_path/$name/$version"
        mkdir -p "$dir"
        jar="$dir/$name-$version.jar"
        merge "$jar" "$name" "$@"
        if [ -n "$library" ]; then
            platforms=$("$JAVA_HOME/bin/jar" tf "$jar" | sed -n 's:^native/\([^/]*\)/.*:\1:p' | sort -u)
            [ "$(echo "$platforms" | wc -l)" -eq $# ] ||
                fail "$jar carries the natives of [$(echo $platforms)], not of each of the $# platform jobs"
            for platform in $platforms; do
                case $platform in darwin-*) ext=dylib ;; *) ext=so ;; esac
                files="lib$library.$ext"
                [ -d "$pkg/src/main/c" ] && files="$files lib${library}_jni.$ext"
                for f in $files; do
                    has_entry "$jar" "native/$platform/$f"
                    has_entry "$jar" "native/$platform/$f.sha256"
                done
            done
            echo "$name-$version.jar: classes and the natives of $(echo $platforms)"
        fi

        # Sources and javadoc, shared by the jar and the AAR.
        generate "$pkg" "$work/generated"
        "$JAVA_HOME/bin/jar" --create --file "$dir/$name-$version-sources.jar" \
            -C "$pkg/src/main/java" . -C "$work/generated/java" .
        find "$pkg/src/main/java" "$work/generated/java" -name '*.java' >"$work/sources.txt"
        classpath=
        [ "$pkg" = "$core" ] || classpath=$core_jar
        # In the work directory: without a class path javadoc reads the
        # working directory's, which may hold names the platform's encoding
        # cannot read (Kinds.java's launch in tools.sh met the same).
        # shellcheck disable=SC2086 # the class path option is two words or none
        (cd "$work" && "$JAVA_HOME/bin/javadoc" -quiet -Xdoclint:none --release 17 -encoding UTF-8 \
            ${classpath:+-cp "$classpath"} -d "$work/javadoc" @"$work/sources.txt")
        "$JAVA_HOME/bin/jar" --create --file "$dir/$name-$version-javadoc.jar" -C "$work/javadoc" .

        deps=
        if [ "$pkg" != "$core" ]; then
            deps="$(prop "$core" name):jar:false"
            if [ -n "$library" ] && [ "$library" != weida_full ]; then
                deps="$deps weida-native-full:jar:true"
            fi
        fi
        # shellcheck disable=SC2086 # $deps is a list on purpose
        pom "$name" jar "$description" $deps >"$dir/$name-$version.pom"

        # The AAR, from android-libweida's hand-off.
        from="$android/$name"
        [ -f "$from/classes.jar" ] || fail "$from/classes.jar is missing: android-libweida handed on no classes of $name"
        aar_name="$name-android"
        aar_dir="$repo/$group_path/$aar_name/$version"
        mkdir -p "$aar_dir" "$work/aar"
        cp "$from/classes.jar" "$work/aar/classes.jar"
        if [ -n "$library" ]; then
            for abi in $abis; do
                files="lib$library.so"
                [ -d "$pkg/src/main/c" ] && files="$files lib${library}_jni.so"
                for f in $files; do
                    [ -f "$from/jni/$abi/$f" ] || fail "$from/jni/$abi/$f is missing"
                done
            done
            cp -R "$from/jni" "$work/aar/jni"
        fi
        cat >"$work/aar/AndroidManifest.xml" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<manifest xmlns:android="http://schemas.android.com/apk/res/android" package="$java_package">
    <uses-sdk android:minSdkVersion="24" />
</manifest>
EOF
        : >"$work/aar/R.txt"
        cp "$shared/consumer-rules.pro" "$work/aar/proguard.txt"
        if [ -f "$pkg/src/main/consumer-rules.pro" ]; then
            cat "$pkg/src/main/consumer-rules.pro" >>"$work/aar/proguard.txt"
        fi
        "$JAVA_HOME/bin/jar" --create --no-manifest --file "$aar_dir/$aar_name-$version.aar" -C "$work/aar" .
        cp "$dir/$name-$version-sources.jar" "$aar_dir/$aar_name-$version-sources.jar"
        cp "$dir/$name-$version-javadoc.jar" "$aar_dir/$aar_name-$version-javadoc.jar"
        deps=
        if [ "$pkg" != "$core" ]; then
            deps="$(prop "$core" name)-android:aar:false"
            if [ -n "$library" ] && [ "$library" != weida_full ]; then
                deps="$deps weida-native-full-android:aar:true"
            fi
        fi
        aar_description="$description (the Android AAR, API 24 and up"
        [ -z "$library" ] || aar_description="$aar_description, with its native libraries for $(echo $abis | sed 's/ /, /g')"
        # shellcheck disable=SC2086 # $deps is a list on purpose
        pom "$aar_name" aar "$aar_description)" $deps >"$aar_dir/$aar_name-$version.pom"
        echo "$aar_name-$version.aar: $(if [ -n "$library" ]; then echo "classes and jni/ of $abis"; else echo classes; fi)"
        rm -rf "$work"
    done
    IFS=$saved_ifs
}

# The main files of every component: every file but a signature or checksum.
signed_files() {
    find "$1" -type f ! -name '*.asc' ! -name '*.md5' ! -name '*.sha1' | sort
}

digest() {
    openssl dgst "-$1" -r "$2" | cut -d' ' -f1
}

sign() {
    [ $# -eq 3 ] || usage
    signed_files "$1" | while read -r f; do
        digest md5 "$f" >"$f.md5"
        digest sha1 "$f" >"$f.sha1"
        gpg --batch --yes --quiet --pinentry-mode loopback --passphrase-file "$3" --local-user "$2" \
            --armor --detach-sign --output "$f.asc" "$f"
    done
    echo "signed $(signed_files "$1" | wc -l | tr -d ' ') files with $2"
}

check() {
    [ $# -eq 1 ] || usage
    repo=$(cd "$1" && pwd)
    problems=$(mktemp)
    find "$repo" -name '*.pom' | sort | while read -r pom; do
        base=${pom%.pom}
        packaging=$(sed -n 's:.*<packaging>\(.*\)</packaging>.*:\1:p' "$pom")
        for f in "$base.$packaging" "$pom" "$base-sources.jar" "$base-javadoc.jar"; do
            if [ ! -f "$f" ]; then
                echo "$f is missing" >>"$problems"
                continue
            fi
            [ "$(cat "$f.md5" 2>/dev/null)" = "$(digest md5 "$f")" ] || echo "$f.md5 is missing or wrong" >>"$problems"
            [ "$(cat "$f.sha1" 2>/dev/null)" = "$(digest sha1 "$f")" ] || echo "$f.sha1 is missing or wrong" >>"$problems"
            gpg --batch --quiet --verify "$f.asc" "$f" 2>/dev/null || echo "$f.asc does not verify" >>"$problems"
        done
        for field in groupId artifactId version name description url; do
            grep -q "^  <$field>..*</$field>" "$pom" || echo "$pom has no $field" >>"$problems"
        done
        for field in license/name developer/name scm/url scm/connection; do
            outer=${field%/*} inner=${field#*/}
            awk -v outer="$outer" -v inner="$inner" '
                $0 ~ "<" outer ">" { in_outer = 1 }
                in_outer && $0 ~ "<" inner ">.+</" inner ">" { found = 1 }
                $0 ~ "</" outer ">" { in_outer = 0 }
                END { exit !found }
            ' "$pom" || echo "$pom has no $field" >>"$problems"
        done
        main="$base.$packaging"
        [ -f "$main" ] || continue
        case $packaging in
            jar)
                "$JAVA_HOME/bin/jar" tf "$main" | grep '^native/.*[^/]$' | grep -v '\.sha256$' | while read -r n; do
                    "$JAVA_HOME/bin/jar" tf "$main" | grep -qxF "$n.sha256" || echo "$main: $n has no .sha256" >>"$problems"
                done
                ;;
            aar)
                for entry in AndroidManifest.xml classes.jar proguard.txt R.txt; do
                    "$JAVA_HOME/bin/jar" tf "$main" | grep -qxF "$entry" || echo "$main lacks $entry" >>"$problems"
                done
                ;;
            *) echo "$pom: packaging $packaging" >>"$problems" ;;
        esac
    done
    if [ -s "$problems" ]; then
        cat "$problems" >&2
        rm -f "$problems"
        fail "the artifacts are not what Maven Central takes"
    fi
    rm -f "$problems"
    echo "every component is complete, signed and checksummed:"
    find "$repo" -type f | sort | while read -r f; do
        printf '  %10s  %s\n' "$(wc -c <"$f" | tr -d ' ')" "${f#"$repo"/}"
    done
    find "$repo" -name '*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' -o -name '*.aar' | sort |
        while read -r f; do
            echo "${f#"$repo"/}:"
            "$JAVA_HOME/bin/jar" tf "$f" | grep -E '^(native/|jni/).*[^/]$|^(AndroidManifest.xml|classes.jar|proguard.txt|R.txt)$' |
                sed 's/^/    /'
        done
}

components() {
    list=$(packages)
    saved_ifs=$IFS
    IFS='
'
    for pkg in $list; do
        name=$(prop "$pkg" name)
        echo "$name"
        echo "$name-android"
    done
    IFS=$saved_ifs
}

bundle() {
    [ $# -ge 2 ] || usage
    b_repo=$(cd "$1" && pwd) b_zip=$2
    shift 2
    # shellcheck disable=SC2046 # one artifactId per word
    [ $# -gt 0 ] || set -- $(components)
    b_args=
    for a in "$@"; do
        [ -d "$b_repo/$group_path/$a/$version" ] || fail "$b_repo/$group_path/$a/$version does not exist"
        b_args="$b_args -C $b_repo $group_path/$a/$version"
    done
    rm -f "$b_zip"
    # shellcheck disable=SC2086 # a list of -C <dir> <path> pairs on purpose
    "$JAVA_HOME/bin/jar" --create --no-manifest --file "$b_zip" $b_args
    echo "bundled $* into $b_zip ($(wc -c <"$b_zip" | tr -d ' ') bytes)"
}

java_home
version=$(workspace_version)
[ $# -ge 1 ] || usage
command=$1
shift
case $command in
    stage) stage "$@" ;;
    sign) sign "$@" ;;
    check) check "$@" ;;
    bundle) bundle "$@" ;;
    components) components ;;
    group) echo "$group" ;;
    *) usage ;;
esac
