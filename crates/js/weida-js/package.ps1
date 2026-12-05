# Packs the package and proves the tarball works with no Rust toolchain
# present (crates\js\shared\package.mjs): the workspace version goes into the
# packed package.json, the tarball installs offline into a fresh empty
# project, and smoke.mjs runs there over both transports under node, bun and
# deno, with PATH reduced to those three runtimes plus %SystemRoot%\System32
# and %SystemRoot%. The Windows twin of package.sh.
#
# Needs prebuilds\<target>\weida.node (build.ps1) first; packs every prebuild
# present. The tarball stays in $env:CARGO_TARGET_DIR\npm.
& node (Join-Path $PSScriptRoot '..\shared\package.mjs') $PSScriptRoot inproc quic
exit $LASTEXITCODE
