# WP-31: the CI builds, tests and publishes every Python package

**Worker:** good. **Depends on:** WP-20..27 (the packages that exist), WP-30. Owns
`.zeughaus-ci/build.sh` after WP-30.

## Goal

The Python wave's gate: every Python distribution is built as a wheel on four platforms, tested
against the installed wheel on CPython, CPython free-threaded and PyPy, and published on a
release tag. Today only `weida` is; the five PyO3 packages are built by no job (README §6).

## Owns

- `.zeughaus-ci/build.sh`: the Python parts of `c_abi()`, `python_check()`, `uv_env()`
- `.zeughaus-ci/python-linux-amd64.sh`, `python-linux-arm64.sh`, `python-darwin-arm64.sh`,
  `python-windows-amd64.ps1`, `publish-pypi.sh`, `python.Containerfile`

## Distributions

`weida`, `weida-native-full`, `weida-mqtt`, `weida-nats`, `weida-amqp`, `weida-nng`,
`weida-zmq`, and `weida-http` if WP-27 ran. Each is a `py3-none-<platform>` wheel with exactly
one native library.

## Change

1. Build every wheel per platform where today's jobs build `weida`'s (linux in `c_abi`, retagged
   manylinux by `auditwheel repair --patcher none` in the python-linux jobs; darwin and Windows
   in their own jobs through WP-30's build function).
2. `python_check` installs and tests each distribution against its installed wheel, and runs the
   combination: `weida[full]` installed from the built wheels (a local find-links directory),
   then `weida`'s tests and each protocol's unit tests in that environment, asserting the shared
   library path (moved here from WP-20; WP-22 has the local version).
3. Verify that every package's `_load.py` and `_wait.py` are identical to the sources in
   `crates/py/shared/` (a checksum step), and use the shared `pep440.py` in `publish-pypi.sh`
   instead of its `sed`, so `pep440` has one implementation in the repository.
4. `publish-pypi.sh` generalised from the one hard-coded name `weida` to the list of
   distributions: collect one wheel per distribution and platform, `twine check --strict`,
   query PyPI per distribution for files present, upload the missing ones; the guards (tag
   equals version, no `-dev`, dry run on a manual run) unchanged.
5. Protocol tests that need an external peer keep skipping when it is absent (WP-32 changes
   that).

## Acceptance

- `run_jobs` of `c-abi-linux-amd64`, `python-linux-amd64`, `python-linux-arm64`,
  `python-darwin-arm64`, `python-windows-amd64` and `publish-pypi` (dry run) succeeds from the
  working tree, with every distribution's tests on every interpreter in the logs.
- A grep finds one implementation of `pep440` in the repository.
- Then the push pipeline is green on all platforms: **the Python wave is done.**
