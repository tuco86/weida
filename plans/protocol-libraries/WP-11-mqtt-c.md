# WP-11: libweida_mqtt

Read [WP-10](WP-10-protocol-c-common.md) first. **Runs first and alone**: its crate is the
reference for WP-12..16, so take the decisions WP-10 leaves open deliberately and write them
into `docs/c/implementing.md` (send the lines to the WP-01 worker or the director).

## The library

`crates/mqtt/weida-mqtt`: an MQTT 5.0 client. Features `default = ["tls"]`, `blocking`.
Parity document `docs/libraries/mqtt.md` (status: complete against the six clauses).

Surface to map (about 45 types, 128 `pub fn`, from the survey):

- `Context` (`client.rs:39`) with `owned`; `ConnectOptions` (17 fields, `options.rs:88`,
  `validate()` at :261), `WillMessage` (9 fields), `Limits` (11), `ServerLimits` (14, read only),
  `Message` (10 fields).
- `connect`, `connect_session`, `connect_with` (authenticator), `connect_full`
  (`client.rs:249-319`), each yielding `(Client, Events)`.
- `Client`: `publish` (resolves to a `Completion`), `subscribe`, `subscribe_with`,
  `unsubscribe`, `ping`, `disconnect`, `disconnect_with`, `reauthenticate`, and the accessors
  `server_limits`, `session_present`, `client_id`, `response_information`, `response_topic`,
  `is_encrypted`, `keep_alive`, `session`, `resumption`, `subscriptions` (`client.rs:416-803`).
- `Events::next(&mut self)` yields `Event {Disconnected(Error), Delivered(Delivery), Completed,
  Abandoned}`: a try under the lock.
- `Session`: map what a user needs to persist and resume a session; refuse the internal-facing
  methods with reasons (the survey counts 30 public methods, many internal).
- Topic helpers `matches`, `check_topic_filter`, `check_topic_name`.
- The ten re-exported codec types (`ConnectReasonCode`, `DisconnectReasonCode`, `Packet`,
  `PacketType`, `PayloadFormat`, `QoS`, `RetainHandling`, `SubackReasonCode`,
  `SubscriptionOptions`, `UnsubackReasonCode`) as constants and accessors; `Packet` itself is
  refused (wire representation, not a user value).
- Errors: 19 variants (`error.rs:95-365`) plus `reason_code()`; the reason code is a record
  field.

## Decisions this package makes

- **`Authenticator`** (`connection.rs:100`; `challenge` and `finish`, synchronous on the
  connection loop, at most `MAX_AUTH_ROUNDS = 8`) becomes the core request queue: the connect
  op yields AUTH challenges the application answers. Document it as the first callback-as-queue
  of the protocol libraries.
- **TLS** (`TlsOptions {config, server_name}`, `transport.rs:46-77`) through the core client
  builder.

## Tests

The library's scripted-server tests (`tests/tls_auth.rs` and the in-process peers) are the
model; the C smoke connects to a scripted broker in the same process if the Rust crate has one,
otherwise to a minimal broker the smoke starts on loopback (no rumqttd).
