# WP-30: the CI builds every native library

**Worker:** good. **Depends on:** WP-17 complete. **Parallel with:** WP-23..27. Owns
`.zeughaus-ci/build.sh` while it runs; WP-31 takes it over after, and WP-28 starts after it.

## Goal

Every pipeline builds, checks and hands on `libweida`, `libweida_full` and the six
`libweida_<p>` per platform, so the language jobs of every wave consume them instead of
building their own.

## Owns

- `.zeughaus-ci/build.sh`: `c_abi()`, `libweida_input()`, `smoke_libweida()` and any new helper
  for native libraries (the Python parts of `c_abi()` stay as they are; WP-31 moves them)
- `.zeughaus-ci/c-abi-linux-amd64.sh`, `c-abi-linux-arm64.sh`
- `.zeughaus-ci/windows.ps1` (the PowerShell build function of step 4; WP-28 edits its exclude
  lines after this package is merged)

## Inputs

`skill://zeughaus-ci` (job headers, `run_jobs`, hand-off through `$CI_OUTPUT` and
`$CI_INPUTS/<job>`), `.zeughaus-ci/build.sh` (`c_abi` at about :94-141), the c-abi job files,
the consumers listed in README §6.

## Change

1. `c_abi()` builds, after `header.sh --verify` for **every** library (weida, six protocols,
   full; plus the WP-02 stubs once they exist): the dynamic libraries of all eight crates, the
   static `libweida_full.a` (the only static archive anyone needs, README §2 rule 4), and the
   static `libweida.a` for as long as WP-70/80 have not switched.
2. Hand-off layout, documented in a comment at `c_abi()`: `lib/` (every dynamic library),
   `lib-static/` (`libweida_full.a`, `libweida.a`), `include/` (every header and stub).
3. A C smoke per library against the handed-on files (generalise `smoke_libweida` to take a
   library name), run in the c-abi job itself.
4. darwin and Windows have no c-abi job (their language jobs build libweida themselves). Add a
   shell function the darwin and Windows language jobs call to build the same set into
   `$CARGO_TARGET_DIR/release` (one cargo invocation building all eight crates), and the
   PowerShell twin in `.zeughaus-ci/windows.ps1`, so WP-31 and the language waves do not each
   write their own.
5. Expected duration: the first build of the eight crates is mostly shared (one target
   directory); measure the c-abi job's time before and after with `ci_timing` and report both.

## Acceptance

- `run_jobs` of `c-abi-linux-amd64` and `c-abi-linux-arm64` succeeds from the working tree, with
  the hand-off listing every file of step 2 (`ci_log` shows the listing step).
- Every existing consumer of the c-abi output (python, js, jvm, beam, go jobs on linux) still
  passes in the same `run_jobs` call.
- The report gives the c-abi job time before and after.
