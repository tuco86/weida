# WP-12: libweida_nats

Read [WP-10](WP-10-protocol-c-common.md) and the reference crate of WP-11 first.

## The library

`crates/nats/weida-nats`: a NATS client. Features `default = ["tls"]`; no blocking facade.
Parity document `docs/libraries/nats.md` (five of six clauses; clause 6, interop, unmet).

Surface (about 17 types, 75 `pub fn`):

- `Connection::connect(&Exec, host, port, options)` (`connection.rs:418`) and `connect_tls`
  (:452): both become ops on a `weida_nats_context`.
- `Connection`: `info` (`RemoteInfo`, 15 fields), `refusals`, `max_payload`,
  `headers_supported`, `is_lame_duck`, `lame_duck_notice`, `state`
  (`State {Connected, Closed, Failed(String)}`), `closed`, `publish` (:760), `publish_with`
  (:776), `subscribe` (:789), `subscribe_with_queue_group` (:800), `request` (:825),
  `request_many` (:866), `flush` (:925), `close` (:952). `options()` and `exec()` are refused
  (Rust-side plumbing).
- `Subscription` (`subscription.rs:132-205`): `sid`, `subject`, `queue_group`, `dropped`,
  `refusal`, `next` and `try_next` (`&mut`: a try under the lock), `unsubscribe`,
  `unsubscribe_after`.
- `Refusals::next` (`&mut`), `Refusal`, `RefusalKind`.
- `Message`, `OwnedHeaders` (header access by name and iteration as indexed accessors).
- `ConnectionOptions` (27 fields, `options.rs:460-570`) and its constants.
- `Credentials {None, Token, UserPassword, Jwt{jwt, signer}, Nkey(Signer)}` (:376).
- Subject helpers in `subject.rs`.
- Errors: 25 variants (`error.rs:54-240`, exhaustive by design).

## Decisions this package makes

- **The nonce signer** (`SignNonce`, `options.rs:321-350`, `Arc<dyn Fn(&[u8]) -> Result<NonceSignature, String>>`):
  the connect op yields a nonce request the application signs and answers through the core
  queue. The library never holds key material, and neither does the C layer.
- `request_many` returns several replies: map it as an op yielding a reply queue handle, not a
  callback.

## Tests

The scripted server the Rust tests use (`tests/` handshake, subscriptions, request_reply,
driver, refusals) is the peer for unit and smoke tests; `nats-server` interop stays the
`#[ignore]`d Rust suite (WP-32 may turn it on).
