# Releasing by hand

The tag pipeline publishes a release (AGENTS.md, "Version cycle"). A publish
job that fails for a cause outside the tag's code (a registry that refuses for
a while, a secret, an approval that came too late) is rerun with `ci_rerun` of
the tag pipeline; every publish job skips what its registry has. A publish job
that cannot succeed from the tag's code, because the bug is in the tag's own
scripts, is completed by hand, registry by registry, as below. Pipelines #998
and #1001 of `v0.1.0-alpha.21` published crates.io, npm, Go and Swift; hex.pm,
PyPI and Maven Central were completed this way on 2026-12-08.

## 1. Ground rules

- What ships is built from the tag's code: locally a detached worktree
  (`git worktree add ../weida-rel v0.1.0-alpha.N --detach`), on another host
  a fresh clone (`git clone --depth 1 --branch v0.1.0-alpha.N
  ssh://git@git.doodleshnookie.net/tuco86/weida.git`, its HEAD checked against
  the tag's commit), never the CI's warm workspace. A publishing tool `main`
  has fixed since the tag comes from `main` (alpha.21: `weida_hex`, the
  upload part of `publish-maven.sh`).
- The job scripts' build steps only, no test tier; one import or install
  smoke per artifact.
- An intact output of the tag's own pipeline beats a rebuild (section 2):
  check its hash, its size and the version inside it.
- Python builds one platform per checkout: the hatch hook copies the native
  library into `src/<package>/` and hatchling packs all of it, so a tree that
  built two platforms packs both libraries (`git clean -fdX crates` between).
- A secret is read from OpenBao when it is used, straight into the one
  process that needs it: never printed, never on a command line, on disk
  only as a mode-0600 file removed afterwards (Maven's passphrase and header):
  `HEX_API_KEY="$(get-secret secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell/HEX_API_KEY)" <command>`.
- Afterwards: verify in the registry, then remove the scratch directories on
  every host, the worktree and every GNUPGHOME.

## 2. Where a tag pipeline's outputs are

- A runner's own job outputs are gone once the pipeline ends (its
  `runs/<id>/artifacts/` are emptied, tuco-pc keeps 20 run directories), and
  sadala keeps only the pipeline records
  (`/var/lib/zeughaus-ci/state/ci/pipelines/weida/<n>.json`).
- An output a job received from another runner stays in the receiving
  runner's blob cache: on tuco-pc
  `/var/lib/zeughaus/state/ci/blob-sets/weida.<n>.<job>.set`, its files in
  `/var/lib/zeughaus/state/ci/blobs/`; on atik below
  `~/.local/state/zeughaus/ci/`. Only what a job that ran received is there:
  after #1001 tuco-pc held `beam-linux-arm64` and `jvm-linux-arm64` (from
  publish-hex and publish-maven), no wheels (publish-pypi never ran). A
  `.set` is a postcard manifest: a varint count, then per entry a varint tag
  (0 directory, 1 file), a varint-length path and, for a file, a varint size,
  the 32-byte BLAKE3 hash that names its blob (in hex) and an executable
  byte. zeughaus has no command that writes a set out.
- A warm workspace keeps its last run's files until the next run there:
  python-windows-amd64's wheels in wohnzimmer's
  `C:\zeughaus\state\ci\work\weida\host\.ci-cache\py-wheels` (alpha.21's
  Windows wheels came from there, written during #1001's job),
  python-darwin-arm64's in atik's
  `~/.local/state/zeughaus/ci/work/weida/host/.ci-cache/py-wheels`. atik's
  key is not authorized on wohnzimmer; tuco-pc's is:
  `ssh tuco-pc-linux 'scp "wohnzimmer:C:/zeughaus/state/ci/work/weida/host/.ci-cache/py-wheels/*.whl" /tmp/rel-win/'`.

## 3. The CI's images by hand

On tuco-pc (linux-amd64) the images are in the rootless podman store of the
user `zeughaus` (uid 951), as `localhost/zci-weida-<image>:<hash>` (trixie,
beam, jvm, android, python, ...). Take the one whose
`.zeughaus-ci/<image>.Containerfile` has not changed since the tag
(`git diff --stat v0.1.0-alpha.N main -- .zeughaus-ci/`). Run it from a
directory `zeughaus` can enter, on a checkout `zeughaus` owns
(`sudo -n chown -R zeughaus:zeughaus <dir>`), logging outside the checkout:

```sh
cd /tmp && sudo -n -u zeughaus env XDG_RUNTIME_DIR=/run/user/951 HOME=/var/lib/zeughaus podman images | grep zci-weida
cd /tmp && sudo -n -u zeughaus env XDG_RUNTIME_DIR=/run/user/951 HOME=/var/lib/zeughaus \
    podman run --rm --init -v /var/tmp/weida-rel/src:/work -w /work \
    -e CI_WORKSPACE=/work -e CI_PLATFORM=linux-amd64 -e CI_EVENT=tag \
    localhost/zci-weida-trixie:<hash> /bin/sh -c '. .zeughaus-ci/build.sh; cargo_env; native_build'
```

Two builds side by side (android-libweida next to the native libraries) set
their own `CARGO_HOME` and `CARGO_TARGET_DIR`. linux-arm64 builds on atik
under Apple `container`, with the same image names:
`container run --rm --init --cpus 10 --memory 20G -v "$PWD:/w" -w /w localhost/zci-weida-trixie:<hash> ...`.

## 4. hex.pm

1. Natives, per platform as `<dir>/beam/<app>/priv/<platform>/`: linux-amd64
   on tuco-pc, `native_build` in the trixie image, then in the beam image
   every `crates/beam/<app>/c_src/build.sh` with
   `WEIDA_LIB_DIR=$CARGO_TARGET_DIR/release` and `strip --strip-unneeded` of
   each resulting `.so`, as `beam_check` does; linux-arm64 the same on atik,
   or from tuco-pc's blob cache (`weida.<n>.beam-linux-arm64.set`).
2. Tarballs: `crates/beam/shared/publish.sh dry-run <out> <amd64-dir>
   <arm64-dir>` in the beam image on tuco-pc builds, checks and installs
   every tarball and prints the rounds. On atik its install step fails: the
   tarballs carry no darwin-arm64 natives.
3. Publish from atik with `weida_hex` (`cd crates/beam/shared/hex && rebar3
   compile`, then
   `H="erl -noshell $(for e in _build/default/lib/*/ebin; do printf -- '-pa %s ' "$e"; done) -run weida_hex main"`),
   round by round in the dry run's order: `$H exists <name> <version>`,
   `$H requires <tarball>` (nothing printed: hex.pm has every requirement),
   then `HEX_API_KEY="$(get-secret .../HEX_API_KEY)" $H publish <tarball>
   <staged-file>`. Status 3 is a staged release: the owner approves it at the
   page it prints (`https://hex.pm/dashboard/staged-releases/hexpm/<name>/<version>`);
   `$H exists` every 30 s says when it is released, then the next round.
4. Verify: `curl -s https://hex.pm/api/packages/<name> | jq -r '[.releases[].version]'`
   lists the version, for all nine packages.

## 5. PyPI

1. Wheels:
   - manylinux x86_64 on tuco-pc: in the trixie image `c_abi`'s wheel step
     (a venv with `cffi` and `hatchling`, `native_build`, `pip wheel
     --no-build-isolation --no-deps` of every directory of `python_dists`),
     then in the python image `uvx --from auditwheel==6.8.2 auditwheel repair
     --patcher none`, as python-linux-amd64 does.
   - manylinux aarch64: the same on atik under `container`.
   - macosx_11_0_arm64 on atik's host: `native_build`, the `minos` check and
     `uv build --wheel --python cpython-3.14.7` per distribution, as
     python-darwin-arm64 does.
   - win_amd64: wohnzimmer's py-wheels cache (section 2).
2. Check: `crates/py/shared/check_wheels.py <dir> <platform tag> <names>`
   per platform, `uvx --from twine==7.0.0 twine check --strict`, one import
   of each wheel in a fresh CPython 3.14 venv.
3. Upload one project per call, every distribution but weida first, weida
   last:
   `UV_PUBLISH_TOKEN="$(get-secret .../PYPI_TOKEN)" uv publish --trusted-publishing never --check-url https://pypi.org/simple/ <that project's wheels>`
   (`--check-url` skips the files PyPI has).
4. Verify per project and platform:
   `pip download --no-deps --only-binary=:all: --platform <tag> --python-version 3.14 --index-url https://pypi.org/simple <project>==<pep440>`,
   its sha256 the uploaded wheel's.

## 6. Maven Central

1. Inputs: jvm-linux-amd64's jars, built on tuco-pc (the native libraries in
   the trixie image, then in the jvm image every package's `build.sh` with
   `WEIDA_LIB_DIR` pointing at them, its jar (`jar_of` of
   `crates/jvm/shared/tools.sh`) into `jars/`); jvm-linux-arm64's jars from
   tuco-pc's blob cache (`weida.<n>.jvm-linux-arm64.set`) or built on atik;
   android-libweida's tree from `crates/jvm/shared/android.sh <out>` in the
   android image (own `CARGO_HOME` and `CARGO_TARGET_DIR`; 3.5 minutes).
2. On atik, with the tag's `crates/jvm/shared/maven.sh` (Temurin, `JAVA_HOME=$(/usr/libexec/java_home)`):
   `stage <repo> <android-dir> <amd64-jars> <arm64-jars>`; the key into a
   throwaway GNUPGHOME (`get-secret .../MAVEN_SIGNING_KEY | base64 -d | gpg
   --batch --pinentry-mode loopback --passphrase-file <file> --import`, the
   passphrase file mode 0600 from `MAVEN_SIGNING_PASSPHRASE`), its
   fingerprint checked against `383EB1A3E99524BE8FB2E7938694FE1258475372`;
   `sign <repo> <fingerprint> <passphrase-file>`, `check <repo>`,
   `bundle <repo> bundle.zip`. macOS's `base64` has no `-w0`: `base64 | tr -d '\n'`.
3. Upload as `publish-maven.sh` does: a header file (mode 0600)
   `Authorization: Bearer <base64 of MAVEN_CENTRAL_USERNAME:MAVEN_CENTRAL_PASSWORD>`;
   `curl -sS --fail-with-body -H @headers -F bundle=@bundle.zip "https://central.sonatype.com/api/v1/publisher/upload?name=weida-<version>&publishingType=USER_MANAGED"`
   answers the deployment id; `POST .../status?id=<id>` until `VALIDATED`
   (on `FAILED`: read `errors`, `DELETE .../deployment/<id>`, fix, upload
   again), `POST .../deployment/<id>`, then `.../status` until `PUBLISHED`,
   reading `warnings` and `errors` every time.
4. Verify: `GET .../published?namespace=io.github.tuco86&name=<artifactId>&version=<version>`
   (with the header) answers `"published":true` for all 18 components.

## 7. What the registries enforce

- **hex.pm, staged publishing.** A setting of each package (Settings >
  Staged publishing), on for a new package, also when a key publishes its
  first release, until an owner turns it off. While it is on, every release
  the key publishes is staged until an owner approves it with 2FA on hex.pm,
  and expires after seven days. A staged release is not in the registry
  (`/api/packages/<name>` answers 404 for a new package), and hex.pm refuses
  a package that requires it (422), the optional requirement on
  `weida_native_full` included. So a release takes three rounds: `weida_core`;
  `weida_native_full`; the other seven. The key (Publish only, no API read)
  cannot read a staged release's status.
- **hex.pm, a release once released** cannot be sent again (422 "must
  include the --replace flag"); `publish.sh` asks first.
- **PyPI, new projects.** One user creates at most 4 new projects per 24
  hours; the next upload of a new name gets 429 "Too many new projects
  created", which did not clear within the following hour. Existing projects
  are not limited. alpha.21 created weida-native-full, weida-mqtt, weida-amqp
  and weida-http; weida-nats, weida-nng and weida-zmq had to wait a day.
- **Maven Central, release size.** The namespace's organization has a
  monthly release size limit. alpha.21's bundle was 238 MB, mostly unstripped
  Android natives (`libweida_full.so` 21 to 30 MB per ABI); its `PUBLISHED`
  answer warned "Your organization Tuco86 has exceeded its monthly Release
  Size publishing limit. Publishing is blocked until your usage resets on
  January 1, 2027.", and carried `errors` `{"common":["Deployment components
  info not found"]}` while every component was published.
- **Maven Central, sync.** `published` is true as soon as the deployment is
  `PUBLISHED`; repo1.maven.org serves the files up to 30 minutes later.
