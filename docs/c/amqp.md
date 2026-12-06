# libweida_amqp: an AMQP 1.0 client

`libweida_amqp` (`crates/amqp/weida-amqp-c`, header `crates/amqp/weida-amqp-c/include/weida_amqp.h`)
is the C ABI of [`weida-amqp`](../libraries/amqp.md), the AMQP 1.0 client. It is standalone: no
weida in it, and the same functions are in `libweida_full` next to weida's own. The rules R1 to
R13 of [README.md](README.md) hold with `weida_amqp_` in place of `weida_` and `WEIDA_AMQP_` in
place of `WEIDA_`; this page is the library's own tables and the decisions its mapping took. What
of the Rust crate is mapped, refused or absent is
[libraries/amqp-c.md](../libraries/amqp-c.md). How the crate is built, and what the other
protocol libraries copy from it, is [implementing.md](implementing.md).

The shape of a program: make a **context** (a reactor), build **connection options**, start a
**connect op**, wait for it, and get a **connection**; begin a **session** on it, attach a
**link** on that, and send or receive **messages**. Every operation is an op; the events of a link
and of a session are tries; every handle is usable from any thread (R5).

```c
weida_amqp_context *ctx;             weida_amqp_context_owned(1, &ctx);
weida_amqp_connection_options *o;    weida_amqp_connection_options_new("sensor-1", &o);
weida_amqp_connection_connect_op *c; weida_amqp_connection_connect(ctx, "broker", 5672, o, &c);
weida_amqp_connection *conn;         weida_amqp_connection_connect_op_wait(c, -1, &conn);
```

## Handles

| Handle | Rust | Kind | Made by |
| --- | --- | --- | --- |
| `weida_amqp_context` | `Exec` | the reactor | `weida_amqp_context_owned` |
| `weida_amqp_tls_client` | the rustls `ClientConfig` | builder | `weida_amqp_tls_client_new` |
| `weida_amqp_connection_options` | `ConnectionOptions` (and the TLS terms) | builder, readable | `weida_amqp_connection_options_new`, `weida_amqp_connection_get_options` |
| `weida_amqp_session_options` | `SessionOptions` | builder, readable | `weida_amqp_session_options_new` |
| `weida_amqp_link_options` | `LinkOptions` | builder, readable | `weida_amqp_link_options_sender`, `_receiver` |
| `weida_amqp_source`, `weida_amqp_target` | `Source`, `Target` | builder, readable | `_new`, `_at`, `weida_amqp_source_new_dynamic`, `weida_amqp_target_anonymous`, `_decode`; `weida_amqp_link_remote_source`, `_remote_target`, `weida_amqp_negotiated_remote_source`, `_remote_target` |
| `weida_amqp_message` | `Message` | builder, readable | `weida_amqp_message_new`, `_new_data`, `_new_value`, `_decode`, `_copy`, `weida_amqp_delivery_message` |
| `weida_amqp_outcome` | `Outcome` | builder, readable | `weida_amqp_outcome_new`, `weida_amqp_link_settled` (op), a link event |
| `weida_amqp_connection` | `Connection` | shared state, thread-safe | `weida_amqp_connection_connect_op_wait` |
| `weida_amqp_session` | `Session` | try handle (R3a) and operations | `weida_amqp_connection_begin_op_wait` |
| `weida_amqp_link` | `Link` | try handle (R3a) and operations | `weida_amqp_session_attach_op_wait` |
| `weida_amqp_link_event`, `weida_amqp_session_event` | `LinkEvent`, `SessionEvent` | read only | `weida_amqp_link_next_event`, `weida_amqp_session_next_event` |
| `weida_amqp_delivery`, `weida_amqp_sent` | `Delivery`, `Sent` | read only | `weida_amqp_link_next_delivery`, a link event; `weida_amqp_link_send_op_wait` |
| `weida_amqp_state`, `weida_amqp_session_state`, `weida_amqp_link_state` | `State`, `SessionState`, `LinkState` | read only | `weida_amqp_connection_state`, `_closed_op_wait`; `weida_amqp_session_get_state`; `weida_amqp_link_get_state` |
| `weida_amqp_remote_open`, `weida_amqp_negotiated` | `RemoteOpen`, `Negotiated` | read only | `weida_amqp_connection_remote`; `weida_amqp_link_negotiated` |
| `weida_amqp_credit`, `weida_amqp_windows` | `Credit`, `Windows` | read only snapshot | `weida_amqp_link_credit`, a flow event; `weida_amqp_session_windows` |
| `weida_amqp_pending`, `weida_amqp_unsettled` | `Pending`, `Vec<Pending>` | read only | `weida_amqp_link_unsettled` |
| `weida_amqp_condition` | `Condition` | read only | `weida_amqp_condition_new`, an outcome, a state, an event |
| `weida_amqp_bytes` | `Vec<u8>` | read only | `weida_amqp_message_encode`, `weida_amqp_source_encode` |
| the `_op` types: `weida_amqp_connection_connect_op`, `_begin_op`, `_close_op`, `_closed_op`; `weida_amqp_session_attach_op`, `_flow_op`, `_end_op`; `weida_amqp_link_grant_credit_op`, `_drain_op`, `_stop_op`, `_replenish_session_window_op`, `_accept_op`, `_reject_op`, `_release_op`, `_modify_op`, `_settle_op`, `_settled_op`, `_send_op`, `_send_payload_op`, `_detach_op` | the `async fn`s | ops (R3b) | the matching start function |

A builder is a value under a mutex with one setter and one getter per Rust field; the call that
takes it copies it, so it may be changed or dropped afterwards and used again. Getters follow R7:
a string getter returns NUL-terminated text with its exact length in `len_out` (NULL allowed) and
NULL when the value is absent; a byte getter is the same with a `const uint8_t *`. A pointer a
getter returns is valid **until the handle is dropped**, whatever is set in between (the handle
keeps one copy of every distinct value it handed out). Releasing is always `_drop`, which does
nothing for NULL.

## The context

| Function | Returns |
| --- | --- |
| `int weida_amqp_context_owned(uint64_t worker_threads, weida_amqp_context **out)` | 0; `-WEIDA_AMQP_ERUNTIME` for 0 workers or when the OS refuses the threads |
| `void weida_amqp_context_drop(weida_amqp_context *ctx)` | |

The Rust library has no context type: `Connection::connect` takes the `Exec` of a reactor, which
the context is. Its threads block every asynchronous signal (R12), and the reactor shuts down in
the background once the context **and everything made from it** (connections, sessions, links,
ops) are dropped (R13): dropping the context first is fine. There is no ambient-runtime
constructor.

## Errors

The codes are the 17 variants of `Error` in declaration order, from 1; the five ABI codes are
`WEIDA_AMQP_EAGAIN` 100, `_EINTR` 101, `_EINVAL` 102, `_ECLOSED` 103 and `_EPANIC` 104 (R9). A
failing call returns the negative code and records its failure on the calling thread.

| Variant | Constant | Value | Records |
| --- | --- | --- | --- |
| `Io` | `WEIDA_AMQP_EIO` | 1 | OS code: the raw OS error, where there is one |
| `Runtime` | `WEIDA_AMQP_ERUNTIME` | 2 | |
| `Decode` | `WEIDA_AMQP_EDECODE` | 3 | |
| `Encode` | `WEIDA_AMQP_EENCODE` | 4 | |
| `BadProtocolHeader` | `WEIDA_AMQP_EBAD_PROTOCOL_HEADER` | 5 | |
| `SecurityLayerRequired` | `WEIDA_AMQP_ESECURITY_LAYER_REQUIRED` | 6 | |
| `VersionMismatch` | `WEIDA_AMQP_EVERSION_MISMATCH` | 7 | |
| `Sasl` | `WEIDA_AMQP_ESASL` | 8 | reason: the SASL code (`WEIDA_AMQP_SASL_CODE_*`) |
| `NoSharedSaslMechanism` | `WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM` | 9 | |
| `Tls` | `WEIDA_AMQP_ETLS` | 10 | |
| `Closed` | `WEIDA_AMQP_ECONNECTION_CLOSED` | 11 | condition: the peer's AMQP condition, where it gave one |
| `Local` | `WEIDA_AMQP_ELOCAL` | 12 | condition: the condition this client closed with |
| `IdleTimeout` | `WEIDA_AMQP_EIDLE_TIMEOUT` | 13 | |
| `WriteTimeout` | `WEIDA_AMQP_EWRITE_TIMEOUT` | 14 | |
| `HandshakeTimeout` | `WEIDA_AMQP_EHANDSHAKE_TIMEOUT` | 15 | condition: the step, as the specification names it |
| `ConnectionGone` | `WEIDA_AMQP_ECONNECTION_GONE` | 16 | |
| `Configuration` | `WEIDA_AMQP_ECONFIGURATION` | 17 | |

The thread-local record is read with `const char *weida_amqp_last_error_message(void)` (the
`Display` text), `int weida_amqp_last_error_reason(void)` (the SASL code of a `WEIDA_AMQP_ESASL`,
0 otherwise), `const char *weida_amqp_last_error_condition(void)` (NULL when none) and
`int weida_amqp_last_error_os_code(void)`; `const char *weida_amqp_strerror(int code)` takes either
sign. The library has no loss cause, fingerprint or size limit to record, so those getters of
`libweida` are not exported.

**The 28 AMQP error conditions are strings, not codes.** The record's condition (and
`weida_amqp_condition_name` of a condition handle) is the symbol the peer chose:
`amqp:internal-error`, `amqp:not-found`, `amqp:unauthorized-access`, `amqp:decode-error`,
`amqp:resource-limit-exceeded`, `amqp:not-allowed`, `amqp:invalid-field`, `amqp:not-implemented`,
`amqp:resource-locked`, `amqp:precondition-failed`, `amqp:resource-deleted`, `amqp:illegal-state`,
`amqp:frame-size-too-small`, `amqp:connection:forced`, `amqp:connection:framing-error`,
`amqp:connection:redirect`, `amqp:session:window-violation`, `amqp:session:errant-link`,
`amqp:session:handle-in-use`, `amqp:session:unattached-handle`, `amqp:link:detach-forced`,
`amqp:link:transfer-limit-exceeded`, `amqp:link:message-size-exceeded`, `amqp:link:redirect`,
`amqp:link:stolen`, `amqp:transaction:unknown-id`, `amqp:transaction:rollback`,
`amqp:transaction:timeout`. A peer may send any other symbol, so a caller compares with the ones it
knows and treats the rest as unknown. They are not C constants (see the decisions).

**Names that read like an ABI code mean something else, and the library does not blur them.**
`Error::Closed` (the peer closed the connection) is `WEIDA_AMQP_ECONNECTION_CLOSED`, never
`WEIDA_AMQP_ECLOSED`, which is a handle that was dropped. `Error::HandshakeTimeout`,
`IdleTimeout` and `WriteTimeout` are their own codes, never `WEIDA_AMQP_EAGAIN`, which is a
caller's own wait giving up (R4). `Error::Configuration` is a value the Rust library refuses at
configuration time; `WEIDA_AMQP_EINVAL` is a NULL, an invalid UTF-8 string or an argument outside
what the C type holds, which the ABI refuses before the library sees it. TLS material the core's
builders refuse (a certificate that is not PEM, a name that is not a DNS name) is
`WEIDA_AMQP_ECONFIGURATION`; `WEIDA_AMQP_ETLS` is the handshake.

## Constants

Enumerations are `int`s taking a `WEIDA_AMQP_<TYPE>_<VARIANT>` constant (R7); the value is the
wire value where the protocol has one, otherwise the declaration order from 0.

| Type | Constants |
| --- | --- |
| `TlsMode` | `WEIDA_AMQP_TLS_MODE_NONE` 0, `_LAYERED` 1, `_DIRECT` 2 |
| `Role` | `WEIDA_AMQP_ROLE_SENDER` 0, `_RECEIVER` 1 |
| `SenderSettleMode` | `WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED` 0, `_SETTLED` 1, `_MIXED` 2 |
| `ReceiverSettleMode` | `WEIDA_AMQP_RCV_SETTLE_MODE_FIRST` 0, `_SECOND` 1 |
| `TerminusDurability` | `WEIDA_AMQP_DURABILITY_NONE` 0, `_CONFIGURATION` 1, `_UNSETTLED_STATE` 2 |
| `TerminusExpiryPolicy` | `WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH` 0, `_SESSION_END` 1, `_CONNECTION_CLOSE` 2, `_NEVER` 3 |
| `DistributionMode` | `WEIDA_AMQP_DISTRIBUTION_MODE_MOVE` 0, `_COPY` 1 (none is -1) |
| `SaslCode` | `WEIDA_AMQP_SASL_CODE_OK` 0, `_AUTH` 1, `_SYS` 2, `_SYS_PERM` 3, `_SYS_TEMP` 4 |
| `Outcome` | `WEIDA_AMQP_OUTCOME_ACCEPTED` 0x24, `_REJECTED` 0x25, `_RELEASED` 0x26, `_MODIFIED` 0x27 |
| `Settlement` | `WEIDA_AMQP_SETTLEMENT_NOTHING` 0, `_SETTLED` 1, `_PROVISIONAL` 2, `_PROGRESS` 3 (no function returns one) |
| `State` | `WEIDA_AMQP_CONNECTION_STATE_OPEN` 0, `_CLOSING` 1, `_CLOSED` 2, `_FAILED` 3 |
| `SessionState` | `WEIDA_AMQP_SESSION_STATE_BEGINNING` 0, `_BEGUN` 1, `_ENDING` 2, `_DISCARDING` 3, `_ENDED` 4 |
| `LinkState` | `WEIDA_AMQP_LINK_STATE_ATTACHING` 0, `_ATTACHED` 1, `_DETACHING` 2, `_DETACHED` 3 |
| `LinkEvent` | `WEIDA_AMQP_LINK_EVENT_DELIVERY` 0, `_OUTCOME` 1, `_FLOW` 2, `_DETACHED` 3 |
| `SessionEvent` | `WEIDA_AMQP_SESSION_EVENT_ENDED` 0 |
| `Value` | `WEIDA_AMQP_VALUE_NULL` 0, `_BOOLEAN` 1, `_UBYTE` 2, `_USHORT` 3, `_UINT` 4, `_ULONG` 5, `_BYTE` 6, `_SHORT` 7, `_INT` 8, `_LONG` 9, `_FLOAT` 10, `_DOUBLE` 11, `_DECIMAL32` 12, `_DECIMAL64` 13, `_DECIMAL128` 14, `_CHAR` 15, `_TIMESTAMP` 16, `_UUID` 17, `_BINARY` 18, `_STRING` 19, `_SYMBOL` 20, `_LIST` 21, `_MAP` 22, `_ARRAY` 23, `_DESCRIBED` 24 |
| `MessageId` | `WEIDA_AMQP_MESSAGE_ID_ULONG` 0, `_UUID` 1, `_BINARY` 2, `_STRING` 3 |
| `Body` | `WEIDA_AMQP_BODY_EMPTY` 0, `_DATA` 1, `_SEQUENCE` 2, `_VALUE` 3 |

The bounds are constants equal to the Rust ones (a unit test compares each):
`WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE`, `_DEFAULT_IDLE_TIME_OUT_MS`, `_DEFAULT_CHANNEL_MAX`,
`_DEFAULT_HANDSHAKE_TIMEOUT_MS`, `_DEFAULT_CLOSE_BUDGET_MS`, `_DEFAULT_WRITE_TIMEOUT_MS`,
`_DEFAULT_MAX_RESOLVED_ADDRESSES`, `_MAX_TIMEOUT_MS`, `_PORT`, `_SECURE_PORT`,
`_DEFAULT_HANDLE_MAX`, `_DEFAULT_WINDOW`, `_DEFAULT_MAX_MESSAGE_SIZE`, `_MAX_QUEUED_REPORTS`,
`_DEFAULT_MAX_UNSETTLED`, `_OUTGOING_QUEUE`, `_MIN_KEEPALIVE_MS`, `_SASL_MAX_ROUNDS`, and the
descriptors `WEIDA_AMQP_SOURCE_DESCRIPTOR` 0x28 and `WEIDA_AMQP_TARGET_DESCRIPTOR` 0x29.

## TLS

`weida_amqp_tls_client` is the core's client builder (`weida_amqp_tls_client_new`,
`_add_anchors_pem`, `_add_anchors_path`, `_set_identity_pem`, `_set_server_name`, `_set_verify`
with `WEIDA_AMQP_TLS_VERIFY_PEER` 0 or `_NONE` 1, `_drop`). `Connection::connect_tls` takes the
caller's `ClientConfig`; here the terms ride on the connection options: `_set_tls_mode` says how
TLS is reached and `_set_tls` which terms (copied) say what is trusted. Verifying with no anchor
is refused when the connect builds the terms. A server name in the terms becomes the connection's
`tls_server_name` unless the options set one. `TlsMode::Layered` and `Direct` are the two routes
of Part 5 §5.2.

## Options

Three builders, each with one setter and one getter per field of its Rust struct (a duration is
`_<field>_ms`, an optional one takes a negative value for none, an optional string NULL, a list
field `_add_<item>` / `_clear_<items>` / `_<item>_count` / `_<item>_at`):

- `weida_amqp_connection_options_new(container_id, &o)` (`ConnectionOptions::new`): `container_id`,
  `hostname`, `max_frame_size`, `channel_max`, `idle_time_out_ms`, `offered_capability`,
  `desired_capability`, `tls_mode`, `tls_server_name`, `handshake_timeout_ms`, `close_budget_ms`,
  `write_timeout_ms`, `max_resolved_addresses`; SASL is one of `_set_sasl_none`, `_anonymous`,
  `_plain(user, password)`, `_external(authzid)` with `_sasl_mechanism`, `_sasl_username`,
  `_sasl_authzid` as getters (the password is never handed back); `_set_tls`, `_has_tls`;
  `_validate` (`ConnectionOptions::validate`), `_advertised_idle_time_out_ms` (1 and the value, or 0),
  `_max_sessions`.
- `weida_amqp_session_options_new` (`SessionOptions::default`): `incoming_window`,
  `outgoing_window`, `handle_max`, `offered_capability`, `desired_capability`.
- `weida_amqp_link_options_sender(name, target, &o)` and `_receiver(name, source, &o)`
  (`LinkOptions::sender`, `receiver`): `name`, `role`, `source`, `target` (copies; NULL removes),
  `snd_settle_mode`, `rcv_settle_mode`, `max_message_size` (negative is none), `initial_delivery_count`,
  capabilities; `_validate`. A NULL `target` of the sender constructor is the anonymous terminus
  (`Target::default`), a NULL `source` of the receiver constructor a default source, and the
  other end gets the Rust constructors' own default terminus.
- `weida_amqp_source` and `weida_amqp_target`: `address`, `durable`, `expiry_policy`, `timeout`,
  `dynamic`, `dynamic_node_properties`, and for a source `distribution_mode`, `filter`,
  `default_outcome`, `outcome`s, `capability`s; `_encode` and `_decode` are `to_value` and
  `from_value`. The fields that are an `OwnedValue` cross as **encoded bytes**: the library
  validates that they are one well-formed value, carries them and interprets none of them.

## Connecting

| Function | Returns |
| --- | --- |
| `int weida_amqp_connection_connect(ctx, host, port, options, weida_amqp_connection_connect_op **out)` | 0 and an op |
| `..._connect_op_fd`, `..._connect_op_wait(op, timeout_ms, weida_amqp_connection **out)`, `..._connect_op_drop` | the connection, or the library's failure |
| `weida_amqp_connection_begin(conn, session_options, &op)` and its op | a session (NULL options are the defaults) |
| `weida_amqp_connection_close(conn, condition, description, &op)` and its op | 0; NULL `condition` is `close`, otherwise `close_with` |
| `weida_amqp_connection_closed(conn, &op)` and its op | the state the connection left to |
| `weida_amqp_connection_state`, `_remote`, `_get_options` | a new state, remote-open, options copy |

`connect` and `connect_tls` are one export: terms set on the options make it `connect_tls`. The
Rust library's refusals come through: terms without a TLS mode, a mode without terms, an invalid
option, are `-WEIDA_AMQP_ECONFIGURATION` from the op's wait. `weida_amqp_remote_open_*` reads
`RemoteOpen` (`container_id`, `hostname`, `max_frame_size`, `channel_max`, `idle_time_out_ms`,
capabilities, `offers`, `outgoing_frame_size`); `weida_amqp_state_*` reads `State` (`kind`,
`is_usable`, `condition`, `failure`, `refusal`, which records the error a call on the state
would get and returns its code). A closed state's `condition` is the one the peer's `close`
carried, or the one this end closed with when it refused the peer for a protocol violation; a
condition the caller gave `weida_amqp_connection_close` is not kept (the caller knows it), so a
plain `close` answering it leaves the state without one.

## Sessions and links

Both handles are tries (R3a) for their events and carry every other call as an op or an accessor.

| Session | |
| --- | --- |
| `weida_amqp_session_attach(session, link_options, &op)` | an op yielding a link once the answering `attach` arrived |
| `weida_amqp_session_flow(session, echo, &op)`, `weida_amqp_session_end(session, condition, description, &op)` | unit ops (`flow`; `end`, `end_with`) |
| `_outgoing_channel`, `_incoming_channel(&out)`, `_get_state(&out)`, `_windows(&out)`, `_may_send` | accessors |
| `_events_fd`, `_next_event(session, timeout_ms, &event)` | the event take: 0 and an event, or 0 and NULL once ended |

| Link | |
| --- | --- |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` | receiver ops |
| `_accept(id)`, `_reject(id, condition, description)`, `_release(id)`, `_modify(id, failed, undeliverable)`, `_settle(first, last, outcome)` | settling ops |
| `_settled(id)` | an op yielding the outcome of a delivery this end sent |
| `_send(message)`, `_send_payload(bytes, len)` | sender ops yielding a `weida_amqp_sent` |
| `_detach(closed, condition, description)` | a unit op (`detach`, `detach_with`) |
| `_name`, `_role`, `_output_handle`, `_input_handle(&out)`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled` | accessors |
| `_events_fd`, `_next_event(link, timeout_ms, &event)`, `_next_delivery(link, timeout_ms, &delivery)` | the event take; `next_delivery` skips and drops the events that are not a delivery, as the Rust call does |

**Serving a link from one thread.** Put `weida_amqp_link_events_fd` in the same
`weida_amqp_poll` set as the descriptors of the ops you wait on. A receiver that reads before it
grants is fine: the take that found nothing yields to `grant_credit`.

## Messages

A message is the sections of Part 3 §3.2 held as owned values; the same handle is built and read.

- **Header**: `set_durable`, `_priority`, `_ttl_ms`, `_first_acquirer`, `_delivery_count`; the
  getters; `has_header`, `clear_header`.
- **Properties**: strings (`to`, `subject`, `reply_to`, `content_type`, `content_encoding`,
  `group_id`, `reply_to_group_id`; NULL clears), `user_id` bytes, `absolute_expiry_time`,
  `creation_time` (milliseconds, `set_`/`clear_`/getter with 1 or 0), `group_sequence`, and
  `message_id` and `correlation_id` in their four types (`set_<id>_ulong`, `_uuid`, `_binary`,
  `_string`, `clear_`, `_kind`, and a getter per type).
- **Application properties**: `set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`,
  `_string`, `_symbol`, `_binary`, `_encoded`; `remove_property`; `property_count`, `_key`, `_kind`
  and a typed getter by index. A key that is set again keeps its place and takes the new value.
- **Annotations and footer**: `set_delivery_annotations`, `_message_annotations`, `_footer` take an
  **encoded map** (NULL removes); the getters return the canonical encoding.
- **Body**: `set_body_data`, `add_body_data` (several `data` sections keep their boundaries),
  `set_body_value` (one encoded value), `add_body_sequence` (an encoded list per section),
  `clear_body`; `body_kind`, `body_count`, `body_data(i)`, `body_encoded(i)`, `body_value_kind`,
  `body_value_string`.
- **Whole message**: `weida_amqp_message_new_data`, `_new_value`, `_decode(bytes, &m, &bare_offset,
  &bare_len, &used)` (`Message::decode`, with the offset of the bare message a signature covers),
  `_encode` (a `weida_amqp_bytes`), `_copy`.

An encoded value is the canonical AMQP encoding the caller produced (Part 1 §1.6); the library
decodes it once to check it is one well-formed value. A **delivery** carries the payload
(`weida_amqp_delivery_payload`) and `weida_amqp_delivery_message` decodes it into a message; a
payload that does not decode is `-WEIDA_AMQP_EDECODE` and the delivery stays settleable.

## Outcomes and conditions

`weida_amqp_outcome_new(kind, &o)` makes an outcome of one of the four kinds. `rejected` takes
`_set_error(condition, description)`; `modified` takes `_set_delivery_failed`,
`_set_undeliverable_here` (1, 0, or negative for none) and `_set_message_annotations` (an encoded
map); the getters mirror them and `_name`, `_increments_delivery_count`, `_may_be_redelivered` are
`Outcome`'s. A field of another kind is `-WEIDA_AMQP_EINVAL`. A condition is passed to a function
as its name and an optional description, two strings; one that is read is a `weida_amqp_condition`
with `_name`, `_description`, `_has_description`.

## Events

A link event has a `_kind` (`WEIDA_AMQP_LINK_EVENT_*`) and the accessor of its kind:
`_delivery(&d)`, `_outcome(&id, &outcome, &settled)`, `_credit(&c)`, `_condition(&c)`. Each returns
1 for its own kind and 0 for another. The final outcome of a delivery this end sent is taken by
reading the event (or by `_settled`), which frees its place in the unsettled map. A session has
one event, `WEIDA_AMQP_SESSION_EVENT_ENDED`, with `_condition`: the one the peer's `end` carried,
or for a session that ended with its connection the connection's; a condition the caller gave
`weida_amqp_session_end` is not kept. After the last event the take returns 0 and NULL.

## Readiness

Every op has `_fd`, readable once it finished (R11); a link's and a session's `_events_fd` is
readable from a wake until a try returns `-WEIDA_AMQP_EAGAIN`. Asking for it starts the take when
none is in flight, so an event that arrived earlier is not missed, and asking never raises it by
itself. `weida_amqp_poll` waits on any of them.

## Decisions this mapping took

- **AMQP values at the C boundary are bytes.** A message is built with scalar setters for the
  header, the properties and the application properties, a body as `data` sections or as one
  value the caller encoded, and every `OwnedValue` of the Rust API (terminus properties, filter,
  default outcome, annotations, footer, a modified outcome's annotations) as **encoded bytes**,
  validated as one well-formed value and carried without interpretation. Richer is refused with a
  reason: an annotation or footer that is not a map, an application property that is a map, list,
  array or described type, a body that mixes kinds, an `amqp-sequence` section that is not a list
  (all `-WEIDA_AMQP_ECONFIGURATION`). A binding that wants richer values owns an AMQP value
  encoder; this library does not grow one.
- **A builder is also a reader.** `weida_amqp_message`, the termini, the outcome and the options
  are read with the same handle that builds them, so a received message, a remote terminus and a
  copy of a connection's options need no second type. Strings and byte runs a getter returns live
  as long as the handle, however it changes meanwhile.
- **A link and a session hold their value in a shared home** (`src/held.rs`). `Link::next_event`,
  `Link::settled` and `Session::next_event` take `&mut self`, and the core's `Lent` would keep the
  whole link inside a take that has nothing to return, locking `grant_credit` away from the
  receiver that is waiting for the message it asks for. Here: (1) the event take is a future that
  borrows the value and gives it back when it ends **or is dropped**; (2) every operation and
  accessor first drops the take, takes the value, and the take starts again on the next try (the
  event futures are cancel-safe, so nothing is lost, and the descriptor is raised so a reader in
  `poll` starts it again); (3) operations take the value for their whole duration, in the order they
  were started: an operation's turn is taken by the call that starts it, before its work reaches
  the reactor, so a `send` waiting for credit holds the link from the return of
  `weida_amqp_link_send` until it finishes or its op is released (the op's `_drop` aborts it, and
  gives up a turn that had not come yet); (4) an accessor never waits: from the start of an
  operation to its end it answers `-WEIDA_AMQP_EAGAIN`. The connection is `Clone` over shared
  state and needs none of this. A candidate for the core, as every `&mut self` receive of the
  other libraries has the same shape.
- **`connect` and `connect_tls` are one export**, the TLS terms riding on the connection options,
  so the Rust library's refusals (a mode without terms, terms without a mode) are the op's own.
- **The condition strings are not C constants**: the cffi declarations the Python package reads
  take integer `#define`s only, and a peer may send any symbol. The list is above.
- **Three accessors are `_get_`**: `weida_amqp_link_get_state`, `weida_amqp_session_get_state` and
  `weida_amqp_connection_get_options`, because R1's name for `Link::state` is the name of the
  handle type `weida_amqp_link_state`, and C has one namespace for both.
- **A NULL terminus is the Rust default.** The link constructors give the end they were not given
  a terminus for the Rust constructors' own default (`Source::default`, `Target::default`), so a
  peer is never sent a null terminus (which an acceptor refuses). A NULL given terminus is the
  anonymous target or the default source.
- **The state-machine items of the Rust API are refused with the item named**: `Wire`, `Stream`,
  `Connection::establish`, the mutators of `Credit` and `Windows`, `Unsettled`, `RemoteFlow`; see
  the parity document.
- **No listener.** The library has none, and neither has the ABI.
