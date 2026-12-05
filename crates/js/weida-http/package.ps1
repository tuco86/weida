# Packs the package and proves the tarball works with no Rust toolchain
# present (crates\js\shared\package.mjs): packed at the workspace version, it
# installs offline into a fresh empty project, and smoke.mjs runs there
# without a socket and with a request to a closed port and a round trip of
# its own client and server under node, bun and deno (`smoke.mjs`, then
# `smoke.mjs full`), with PATH reduced to those three runtimes plus
# %SystemRoot%\System32 and %SystemRoot%. The Windows twin of package.sh.
#
# Needs prebuilds\<target>\ (build.ps1) first; packs every prebuild present.
# The tarball stays in $env:CARGO_TARGET_DIR\npm.
& node (Join-Path $PSScriptRoot '..\shared\package.mjs') $PSScriptRoot
exit $LASTEXITCODE
