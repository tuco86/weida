# WP-14: libweida_nng

Read [WP-10](WP-10-protocol-c-common.md) and the reference crate of WP-11 first.

## The library

`crates/nng/weida-nng`: the SP protocols (NNG). Features `blocking`, `nng-interop`; TLS always
linked. Parity document `docs/libraries/nng.md` (complete).

Surface (about 70 types, 250-300 `pub fn`, many generated per socket type):

- `Context` (`context.rs:147`) and `ContextConfig` (:50: socket ceiling, close budget, inproc
  registry).
- Eleven sockets: Req, Rep, Push, Pull, Pub, Sub, Pair0, Pair1, Surveyor, Respondent, Bus; send
  and receive take `&self` (shareable, unlike zmq).
- Contexts: `ReqCtx` (`reqrep.rs:225`), `RepCtx`/`RespondentCtx` (`ReplierCtx`), `SurveyorCtx`
  (`survey.rs:225`).
- `RawSocket` (`raw.rs:47`) and `device()`.
- Endpoints: `dial`, `dial_nonblocking`, `listen`, `dial_with`, `listen_with`
  (`socket.rs:112-136`); `Dialer`, `Listener`, `Endpoint`, `EndpointOptions {recv_max_size}`.
- Per socket: `notify` (:466), `pipe_count`, `pipe_infos`, `protocol`, `options`, `close`.
- `Message` (`message.rs:139`), `Pipe`, `PipeId`, `PipeInfo`, `Queue`.
- `SocketOptions` (19 fields, `options.rs:125-250`), the 50-row `OPTIONS` table (34 honoured,
  16 refused).
- TLS: `TlsConfig {auth_mode, ca_pem, cert_pem, key_pem, server_name}` (`tls.rs:89-110`),
  `AuthMode {None, Optional, Required}`, `TlsPeer` (:303).
- Counters: `Broadcast::dropped`, `SubSocket::discarded`, `RepSocket::dropped`, `Discarded`.
- Errors: 23 NNG-named variants (`error.rs:57-141`).

## Decisions this package makes

- **`PipeCallback`** (`engine.rs:235`, `Arc<dyn Fn(PipeEvent, &PipeInfo) -> Admission>`; the
  `AddPre` verdict gates the connection): a pipe-event queue per socket, where `AddPre` events
  carry an answer (`accept`/`reject`) and the others are notifications. The pipe waits for the
  answer with a bound the parity document names; an unanswered `AddPre` past it is rejected.
- **TLS key material:** the C layer passes the key through the core TLS builder's zeroizing
  storage into `TlsConfig`; note in the report that `TlsConfig::key_pem` is a plain `Vec<u8>` in
  the Rust library (not wiped on drop) as a finding for the library, not fixed here.
- **Error names:** NNG's names become `WEIDA_NNG_E*` codes from 1. Four of them are named like
  ABI codes (`EAGAIN`, `ECLOSED`, `EINVAL`, `EINTR`; `error.rs:65`, `:99`, `:131`): apply
  WP-10 rule 7 to each (same meaning maps to the ABI code, a different meaning gets a distinct
  name) and write the mapping into `docs/c/nng.md`.

## Tests

Unit tier: the mapping at the Rust level and the exports at timeout 0. `inproc://`, `tcp` and
`ipc` round trips per socket pair through the exports in `mod io`; the C smoke runs Req/Rep and
Pub/Sub over loopback TCP.
