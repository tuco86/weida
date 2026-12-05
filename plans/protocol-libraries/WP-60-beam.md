# WP-60: Erlang/Elixir

**Worker:** good for phase A and the first protocol, then one worker per protocol.
**Depends on:** WP-02, the JS wave done.

## What exists (survey, `crates/beam/weida`)

- One OTP application `weida` built with rebar3; `c_src/build.sh` runs as a `pre_hook` on every
  compile, needs `WEIDA_LIB_DIR`, compiles `c_src/weida_nif.c` (1265 lines) linked `-lweida`
  with rpath into `priv/weida_nif.so`, and copies `libweida` into `priv/`. Header from the repo
  path `crates/weida-c/include`.
- One resource type for all handles (`weida_nif.c:179-187`), kinds from the `KINDS(X)` and
  `FD_KINDS(X)` X-macros (`:43-77`); readiness through `enif_select` on a duplicated descriptor
  (`:393-440`); errors as `{error, #{code => atom, ...}}` from a `CODES[]` table (`:119-153`).
- Coverage: the Req/Rep slice (`docs/libraries/weida-beam.md` §6). Linux only (POSIX
  descriptors; the pre-hook matches linux and darwin, and no darwin job exists).
- Tests: `test/weida_tests.erl` (unit), `test/weida_quic_tests.erl` (integration), `smoke.exs`.
- CI: `beam-linux-*` take libweida from c-abi (both green in push #566 and nightly #561, although
  `docs/libraries/weida-beam.md:18-19` still calls arm64 broken: correct that line). Nothing is
  published; `vsn` is `0.0.0-dev`.

## Target

OTP applications `weida` (lean), `weida_<p>` per protocol (its own NIF `weida_<p>_nif` and
`libweida_<p>` in `priv/`) and `weida_native_full` (`priv/libweida_full` only). Elixir calls them
as `:weida_mqtt`; Elixir wrapper modules are out of scope unless the owner asks.

## Phase A: infrastructure (one worker)

1. **Run-time loading**: each NIF includes `<p>_dyn.h` (WP-02); the Erlang loader picks the
   library (`code:priv_dir(weida_native_full)` if the application is present at the same
   version, else the application's own `priv/`) and passes the path as the `load_info` term of
   `erlang:load_nif/2`; the NIF's `load` callback calls `<p>_dyn_load`.
2. **Shared infrastructure**: the Erlang wait/select loop and error mapping become an
   application `weida_core` (pure Erlang, a rebar dependency of every package); the C helpers
   (resource type, select, error table builder) live in `crates/beam/shared/` and are compiled
   into each NIF by its `c_src/build.sh`.
3. **Prebuilt NIFs**, so an installed package needs no Rust and no C compiler: the NIF and its
   library are built by the CI per platform; `c_src/build.sh` uses a prebuilt `priv/` when
   present and builds only in development. The prebuilt layout is what the Hex packages carry
   (phase C).
4. Correct the stale arm64 statement in `docs/libraries/weida-beam.md`.

## Phase B: one application per protocol

For each `p`: `crates/beam/weida_<p>/` with `c_src/weida_<p>_nif.c`, `src/weida_<p>.erl` (one
function per C function, a trailing timeout on waiting functions, as `weida.erl` maps weida),
`test/` (unit and integration), `smoke.exs`, `docs/libraries/<p>-beam.md`. Callback queues
(mqtt AUTH, nats nonce signing, nng pipe events) are messages to a registered process.

## Phase C: CI and publishing

The beam jobs build and test every application on linux-amd64 and linux-arm64 (macOS and Windows
stay out, README §5 answer 7). Publishing is part of the wave (answer 6): a `publish-hex` job
(channel `release`) publishes `weida`, every `weida_<p>` and `weida_native_full` to Hex with the
prebuilt NIFs and libraries per platform, version from the workspace version (today's `vsn` is
`0.0.0-dev`). Name the Hex account and API key the owner must provide at the start of this
phase; a manual run does a dry run.

## Acceptance

- Per application: `rebar3 eunit` passes on linux-amd64 and linux-arm64; the Elixir smoke runs.
- The `publish-hex` dry run lists every application with its prebuilt NIFs.
- A node with `weida`, `weida_<p>` and `weida_native_full` loaded uses `libweida_full` once
  (checked through `/proc/self/maps` in a test).
