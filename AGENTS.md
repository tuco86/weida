# Agent notes for weida

## Tests

A test that touches the filesystem, an OS socket, a process, the environment
or a running clock is an integration (io) test. `SimNet`, the in-process
transports (`weida+inproc`, `inproc://`) and a paused Tokio clock
(`#[tokio::test(start_paused = true)]`) are unit-tier; a unit test runs well
under a second.

Layout (`.config/nextest.toml` selects by module path): in a source file, io
tests live in a `mod io { use super::*; .. }` nested in the test module; in a
`tests/main.rs` binary, an io file is `tests/io/<file>.rs`, declared inside
one `mod io { .. }` block of `tests/main.rs`.

No hard time limit in a test on a real clock: a limit that fires on a loaded
runner turns a healthy test red. Waits go through `weida-testkit`
(`within`, `until`, `poll_until`, `recv`), which take an expected time,
print "still waiting for ..." at each multiple of it and keep waiting; on a
paused clock the same `within` fails at the expected time, because there it
can only mean a hang. A test does not assert a wall-clock bound
(`elapsed() < x`): it runs on a paused clock where the code times itself on
the Tokio clock, and otherwise asserts the order of events. A negative window
("nothing arrives within 200 ms") is fine. nextest kills nothing
(`.config/nextest.toml`), and the CI job budget is the only hang guard.

Before a push: `cargo nextest run -p <crate>` for each crate the change
touches (the unit tier), plus the feature rows of docs/LOOP.md §6 for those
crates. The pipelines run the rest: a push to `main` and a `v*` tag run the
unit tier and the doctests on four platforms, the nightly both tiers.
Never run `--profile integration` or `--profile ci` locally.

Never queue a nightly: no `ci_run` with `event: "nightly"`, no `ci_rerun` of
a nightly pipeline. Only the user starts one by hand; otherwise the scheduled
round runs it once a day. A nightly blocks every other repository's nightly
while it runs. A change that needs the integration tier gets it from `run_jobs`
of that platform's check job, its test command switched to the integration
tier and filtered to the tests in question (skill://zeughaus-ci, section 4);
the next scheduled nightly covers the rest.

One exception: the CI's nightly-repair rerun ticket (source
`nightly.<n>.rerun`, title `Nightly #<n> of weida: run it again`) queues
exactly one nightly with `ci_run` `{event: "nightly"}`, because the repair
round is the CI's own retry. Nothing else in a repair round queues one: its
fix tickets (source `nightly.<n>`) reproduce and verify through `run_jobs`,
and the rerun ticket never uses `ci_rerun`. A nightly queued this way skips
the `fuzz` round (`.zeughaus-ci/fuzz.sh`: only the scheduled nightly fuzzes),
so its green says nothing about a `fuzz` failure. A `fuzz` fix is verified by
the crash input as a deterministic case in the crate's `tests/fuzz_smoke.rs`
([docs/SECURITY.md](docs/SECURITY.md), section 3), by `run_jobs` of `fuzz`
(a few seconds per target: they build and start), and by the next scheduled
nightly, which fuzzes from the stored corpus again.

## Version cycle

The tree carries `0.1.0-alpha.N` only in the release commit and its tag. Every
other commit carries the next number with `-dev`
([docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md), "Library version"). After
`v0.1.0-alpha.6` the tree is at `0.1.0-alpha.7-dev`, and so on.

A release is two version commits, and it is not finished after the first one.
Before them:

0. The release commit sits on a `main` whose latest scheduled nightly
   succeeded (`ci_pipelines`), because the tag runs no integration tier;
   commits after that nightly's commit get the integration tier of the
   crates they touch through `run_jobs` as the Tests section describes, or
   the release waits for the next nightly. On the `main` the release commit
   will sit on, `run_jobs` of `audit` and
   of every `publish*` job's dry run, each with the jobs it needs (run_jobs
   drops a need it is not given), must be green. The tag pipeline takes 30
   minutes and more, and a failure there leaves a tag that can never be
   published: `v0.1.0-alpha.20` failed its `audit` on advisories issued the
   day before, which skipped every publish job.
1. `chore(release): 0.1.0-alpha.N` drops `-dev`; tag it
   `git tag -a v0.1.0-alpha.N -m "Release 0.1.0-alpha.N"` and push both
   `git push origin main v0.1.0-alpha.N`. The tag's `release` pipeline
   builds and runs the unit tier on four platforms (the integration tier ran
   in the nightly, step 0), and its publish jobs publish the workspace to
   crates.io, npm, PyPI, hex.pm, Maven Central, Go and Swift; wait for it
   with `ci_wait` (the tag's commit). `publish-hex` waits up to three hours
   for the owner to approve the releases hex.pm stages; it prints their
   approval pages.
2. `chore: begin 0.1.0-alpha.<N+1>-dev development cycle` follows directly,
   in the same session as the release, before any other commit. A docs
   commit that records the release (README "published" line) may sit
   between the two; nothing else may.

The tag pipeline publishes. A publish job that fails for a cause outside the
tag's code (a registry's limit or hiccup, a secret, an approval that came too
late) is rerun with `ci_rerun`; every publish job skips what its registry
already has. One that cannot succeed from the tag's code is completed by
hand, registry by registry, following [docs/RELEASING.md](docs/RELEASING.md).

Both commits touch the same places:

- `Cargo.toml`: `[workspace.package] version` and every `weida*` entry in
  `[workspace.dependencies]`.
- Lockfiles: `cargo update -w --offline` in the root and with
  `--manifest-path` in each fuzz workspace (`crates/*/*/fuzz`,
  `crates/protocol/fuzz`).
- `Package.swift`: `release`, the Swift package's XCFramework, which SwiftPM
  reads at the tag. In the release commit, after the two above,
  `crates/swift/weida/release.sh prepare 0.1.0-alpha.N` builds every slice
  and the zip the `publish-swift` job uploads, and writes its URL and
  checksum; then, before the commit, `run_jobs` of `publish-swift` on that
  tree (its dry run) must find the same checksum in the CI's own build: the
  zip is byte-reproducible, and a mismatch means no tag until it is found.
  In the second commit, `crates/swift/weida/release.sh dev` sets `release`
  back to `nil`.

The protocol crates (`weida-zmtp`, `weida-zmq`, `weida-sp`, `weida-nng`,
`weida-mqtt-codec`, `weida-mqtt`, `weida-amqp-codec`, `weida-amqp`,
`weida-nats-codec`, `weida-nats`) take part in a release like every other
crate: they inherit the version and have entries in `[workspace.dependencies]`,
and nothing else names their version.

`crates/py/weida-py/smoke.py` derives the PEP 440 version from the crate
version and needs no edit.

Check after the second commit: `git grep -n '0\.1\.0-alpha\.N"' -- '*.toml'
'*Cargo.lock'` finds nothing, `git grep -n '^let release' Package.swift` shows
`nil`, and `git log --oneline` shows the `-dev` bump on top of the release
commit.

## Security

Advisories, fuzz crashes and agent security reviews follow
[docs/SECURITY.md](docs/SECURITY.md); an `ignore` in `deny.toml` always
names why weida is not affected.
