# libweida_mqtt: an MQTT 5.0 client

`libweida_mqtt` (`crates/mqtt/weida-mqtt-c`, header `crates/mqtt/weida-mqtt-c/include/weida_mqtt.h`)
is the C ABI of [`weida-mqtt`](../libraries/mqtt.md), the MQTT 5.0 client. It is standalone: no
weida in it, and the same functions are in `libweida_full` next to weida's own. The rules R1 to
R13 of [README.md](README.md) hold with `weida_mqtt_` in place of `weida_` and `WEIDA_MQTT_` in
place of `WEIDA_`; this page is the library's own tables and the decisions its mapping took. What
of the Rust crate is mapped, refused or absent is
[libraries/mqtt-c.md](../libraries/mqtt-c.md). How the crate is built, and what the other protocol
libraries copy from it, is [implementing.md](implementing.md).

The shape of a program: make a **context** (a reactor), build **connect options**, start a
**connect op**, wait for it, and get a **client** and its **events**. Every operation of the client
is an op; the events are a try handle; every handle is usable from any thread (R5).

```c
weida_mqtt_context *ctx;            weida_mqtt_context_owned(1, &ctx);
weida_mqtt_connect_options *opts;   weida_mqtt_connect_options_new("sensor-1", &opts);
weida_mqtt_client_connect_op *op;   weida_mqtt_client_connect(ctx, "broker:1883", opts, &op);
weida_mqtt_client *client;
weida_mqtt_events *events;          weida_mqtt_client_connect_op_wait(op, -1, &client, &events);
```

## Handles

| Handle | Rust | Kind | Made by |
| --- | --- | --- | --- |
| `weida_mqtt_context` | `Context` | the reactor | `weida_mqtt_context_owned` |
| `weida_mqtt_tls_client` | `TlsOptions` | builder | `weida_mqtt_tls_client_new` |
| `weida_mqtt_limits` | `Limits` | builder | `weida_mqtt_limits_new` |
| `weida_mqtt_will` | `WillMessage` | builder | `weida_mqtt_will_new` |
| `weida_mqtt_connect_options` | `ConnectOptions` | builder | `weida_mqtt_connect_options_new` |
| `weida_mqtt_message` | `Message` | builder | `weida_mqtt_message_new`, `_delete_retained` |
| `weida_mqtt_subscription` | `Subscription` | builder | `weida_mqtt_subscription_new` |
| `weida_mqtt_session` | `Session` | shared state | `weida_mqtt_session_new`, `weida_mqtt_client_session` |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request` | `Authenticator` | request queue | `weida_mqtt_auth_queue_new`, `_recv` |
| `weida_mqtt_client` | `Client` | thread-safe object | `weida_mqtt_client_connect_op_wait` |
| `weida_mqtt_events` | `Events` | try handle (R3a) | `weida_mqtt_client_connect_op_wait` |
| `weida_mqtt_event` | `Event` | read only | `weida_mqtt_events_next` |
| `weida_mqtt_delivery` | `Delivery` | read only | `weida_mqtt_event_take_delivery` |
| `weida_mqtt_server_limits` | `ServerLimits` | read only | `weida_mqtt_client_server_limits` |
| `weida_mqtt_subscriptions` | `Subscriptions` | read-only snapshot | `weida_mqtt_session_subscriptions`, `weida_mqtt_client_subscriptions` |
| `weida_mqtt_reason_codes` | `Vec<SubackReasonCode>`, `Vec<UnsubackReasonCode>` | read only | a subscribe or unsubscribe op's wait |
| `weida_mqtt_text` | `String` | read only | `weida_mqtt_client_response_topic` |
| `weida_mqtt_shared` | `Shared` | read only | `weida_mqtt_split_shared` |
| `weida_mqtt_client_connect_op`, `_publish_op`, `_subscribe_op`, `_unsubscribe_op`, `_ping_op`, `_disconnect_op`, `_reauthenticate_op` | the `async fn`s of `Client` | ops (R3b) | the matching start function |

A builder is a value under a mutex with one setter per Rust field; the call that takes it copies
it, so it may be changed or dropped afterwards and used again. A read-only handle's getters follow
R7: a string getter returns NUL-terminated text with its exact length in `len_out` (NULL allowed)
and NULL when the value is absent, valid until the handle is dropped. Releasing is always
`_drop`, which does nothing for NULL.

## The context

| Function | Returns |
| --- | --- |
| `int weida_mqtt_context_owned(uint64_t worker_threads, weida_mqtt_context **out)` | 0; `-WEIDA_MQTT_ERUNTIME` for 0 workers or when the OS refuses the threads |
| `void weida_mqtt_context_drop(weida_mqtt_context *ctx)` | |

`Context::owned` only: `Context::new` and `Context::with_handle` take a Tokio runtime a C caller
does not have. The context is the core's `Reactor` with the library's own `Context` made on it,
so its threads block every asynchronous signal (R12), and the reactor shuts down in the background
once the context handle **and every client, events, op and queue made from it** are dropped
(R13): dropping the context first is fine. The reactor is a multi-thread runtime whatever the
worker count, which the authentication queue needs.

## Errors

The codes are the 19 variants of `Error` in declaration order, from 1; the five ABI codes are
`WEIDA_MQTT_EAGAIN` 100, `_EINTR` 101, `_EINVAL` 102, `_ECLOSED` 103 and `_EPANIC` 104 (R9). A
failing call returns the negative code and records its failure on the calling thread.

| Variant | Constant | Value | Records |
| --- | --- | --- | --- |
| `ConnectionRefused` | `WEIDA_MQTT_ECONNECTION_REFUSED` | 1 | reason: the CONNACK code (`WEIDA_MQTT_CONNECT_*`) |
| `ServerDisconnected` | `WEIDA_MQTT_ESERVER_DISCONNECTED` | 2 | reason: the DISCONNECT code (`WEIDA_MQTT_DISCONNECT_*`) |
| `ConnectionClosed` | `WEIDA_MQTT_ECONNECTION_CLOSED` | 3 | |
| `Unavailable` | `WEIDA_MQTT_EUNAVAILABLE` | 4 | reason: the code the server would have sent (0x9A, 0x9B, 0x9E, 0xA1, 0xA2, 0x94); condition: the feature's name |
| `UnexpectedPacket` | `WEIDA_MQTT_EUNEXPECTED_PACKET` | 5 | |
| `AuthenticationMethodMismatch` | `WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH` | 6 | |
| `AuthenticationFailed` | `WEIDA_MQTT_EAUTHENTICATION_FAILED` | 7 | |
| `SessionPresentWithoutState` | `WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE` | 8 | |
| `QuotaExhausted` | `WEIDA_MQTT_EQUOTA_EXHAUSTED` | 9 | |
| `ReceiveMaximumExceeded` | `WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED` | 10 | reason: 0x93 |
| `InvalidTopic` | `WEIDA_MQTT_EINVALID_TOPIC` | 11 | condition: the broken rule |
| `AcknowledgementLengthMismatch` | `WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH` | 12 | |
| `Protocol` | `WEIDA_MQTT_EPROTOCOL` | 13 | reason: the decode error's code, where it has one |
| `Encode` | `WEIDA_MQTT_EENCODE` | 14 | |
| `Configuration` | `WEIDA_MQTT_ECONFIGURATION` | 15 | |
| `Timeout` | `WEIDA_MQTT_ETIMEOUT` | 16 | condition: the wait (`CONNACK`, `PINGRESP`, `write`, ...) |
| `NotConnected` | `WEIDA_MQTT_ENOT_CONNECTED` | 17 | |
| `Io` | `WEIDA_MQTT_EIO` | 18 | OS code: the raw OS error, where there is one |
| `Runtime` | `WEIDA_MQTT_ERUNTIME` | 19 | |

The thread-local record is read with `const char *weida_mqtt_last_error_message(void)` (the
`Display` text), `int weida_mqtt_last_error_reason(void)` (the MQTT reason code of the failure,
`Error::reason_code`, 0 when it has none),
`const char *weida_mqtt_last_error_condition(void)` (NULL when none) and
`int weida_mqtt_last_error_os_code(void)`; `const char *weida_mqtt_strerror(int code)` takes
either sign. The library has no loss cause, fingerprint or size limit to record, so those three
getters of `libweida` are not exported.

**Names that read like an ABI code mean something else, and the library does not blur them.**
`Error::ConnectionClosed` (the peer closed the transport) is `WEIDA_MQTT_ECONNECTION_CLOSED`,
never `WEIDA_MQTT_ECLOSED`, which is a handle that was dropped. `Error::Timeout` (the CONNACK did
not come within `connect_timeout`) is `WEIDA_MQTT_ETIMEOUT`, never `WEIDA_MQTT_EAGAIN`, which is
the caller's own wait giving up (R4). `Error::Configuration` is a value the Rust library refuses
at configuration time; `WEIDA_MQTT_EINVAL` is a NULL, an invalid UTF-8 string or an argument
outside what the C type holds, which the ABI refuses before the library sees it. `Error::InvalidTopic`
is its own code, not `EINVAL`: a Topic Filter that breaks the grammar is MQTT's refusal with a
rule to name. TLS material the core's builders refuse (a certificate that is not PEM, a name that
is not a DNS name) is `WEIDA_MQTT_ECONFIGURATION`: the library has no TLS variant.

## Constants

Enumerations are `int`s taking a `WEIDA_MQTT_<TYPE>_<VARIANT>` constant (R7); the value is the
specification's wire value where there is one, otherwise the declaration order from 0.

| Type | Constants |
| --- | --- |
| `QoS` | `WEIDA_MQTT_QOS_AT_MOST_ONCE` 0, `_AT_LEAST_ONCE` 1, `_EXACTLY_ONCE` 2 |
| `RetainHandling` | `WEIDA_MQTT_RETAIN_HANDLING_SEND_AT_SUBSCRIBE` 0, `_SEND_IF_NEW` 1, `_DO_NOT_SEND` 2 |
| `PayloadFormat` | `WEIDA_MQTT_PAYLOAD_FORMAT_UNSPECIFIED` 0, `_UTF8` 1 |
| `Completion` | `WEIDA_MQTT_COMPLETION_SENT` 0, `_ACKNOWLEDGED` 1, `_REFUSED` 2, `_COMPLETE` 3 |
| `Resumption` | `WEIDA_MQTT_RESUMPTION_RESUMED` 0, `_FRESH` 1, `_DISCARDED` 2 |
| `Feature` | `WEIDA_MQTT_FEATURE_RETAIN` 0, `_QOS_0` 1, `_QOS_1` 2, `_QOS_2` 3, `_WILDCARD_SUBSCRIPTION` 4, `_SUBSCRIPTION_IDENTIFIER` 5, `_SHARED_SUBSCRIPTION` 6, `_TOPIC_ALIAS` 7 (`Feature::Qos` carries a `QoS`; it is three constants here) |
| `RetainedOrigin` | `WEIDA_MQTT_ORIGIN_RETAINED` 0, `_LIVE` 1, `_UNKNOWABLE` 2 |
| `Event` kind | `WEIDA_MQTT_EVENT_DISCONNECTED` 0, `_DELIVERED` 1, `_COMPLETED` 2, `_ABANDONED` 3, `_UNKNOWN` -1 (`Event` is non-exhaustive) |
| TLS verification | `WEIDA_MQTT_TLS_VERIFY_PEER` 0, `_NONE` 1 |
| authentication request | `WEIDA_MQTT_AUTH_CHALLENGE` 0, `_FINISH` 1 |

**Reason codes** are the specification's bytes, one constant per code of each packet's own subset
(the codec rejects a byte outside it): `WEIDA_MQTT_CONNECT_*` (CONNACK, 22 codes),
`WEIDA_MQTT_PUBACK_*` (PUBACK and PUBREC, 9), `WEIDA_MQTT_PUBREL_*` (PUBREL and PUBCOMP, 2),
`WEIDA_MQTT_SUBACK_*` (12), `WEIDA_MQTT_UNSUBACK_*` (7) and `WEIDA_MQTT_DISCONNECT_*` (29). A code
read back is the byte itself as an `int`; 0x80 and above is a failure (2.4), and
`int weida_mqtt_completion_is_error(int reason)` is that comparison, with -1 (no code, QoS 0)
reading as not an error. `0x10` (PUBACK, no matching subscribers) and `0x11` (UNSUBACK, no
subscription existed) are successes. A test of the crate compares every constant with the byte of
the codec's variant and the family with the codec's list, so a code the codec adds fails it.
`AUTH` reason codes are not values of the API (the exchange is the queue's), and `Packet` and
`PacketType` appear only in error text.

**Numbers** of the Rust crate, as `#define`s, asserted equal to it at compile time:
`WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM`, `WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM`,
`WEIDA_MQTT_MAX_PACKET_SIZE` (`Limits::MAX_PACKET_SIZE`), `WEIDA_MQTT_MAX_TOPIC_BYTES`,
`WEIDA_MQTT_MAX_KEEP_ALIVE_MS`, `WEIDA_MQTT_MAX_INTERVAL_MS`, `WEIDA_MQTT_MAX_TIMEOUT_MS`.

## TLS

`weida_mqtt_tls_client` is the core's client TLS builder
([implementing.md](implementing.md#tls-values)): trust anchors, an optional client identity, the
name the certificate must carry, verification on or off.

| Function | Returns |
| --- | --- |
| `int weida_mqtt_tls_client_new(weida_mqtt_tls_client **out)` | 0 |
| `int weida_mqtt_tls_client_add_anchors_pem(const weida_mqtt_tls_client *b, const uint8_t *pem, size_t len)` | how many certificates were added; `-WEIDA_MQTT_ECONFIGURATION` for text that is not PEM certificates |
| `int weida_mqtt_tls_client_add_anchors_path(const weida_mqtt_tls_client *b, const char *path)` | as above, reading the file now |
| `int weida_mqtt_tls_client_set_identity_pem(const weida_mqtt_tls_client *b, const uint8_t *chain, size_t chain_len, const uint8_t *key, size_t key_len)` | 0; the key is held in memory wiped on drop |
| `int weida_mqtt_tls_client_set_server_name(const weida_mqtt_tls_client *b, const char *name)` | 0 (`TlsOptions::with_server_name`); `-WEIDA_MQTT_ECONFIGURATION` for text that is neither a DNS name nor an IP literal |
| `int weida_mqtt_tls_client_set_verify(const weida_mqtt_tls_client *b, int verify)` | 0; `-WEIDA_MQTT_EINVAL` for a value not `WEIDA_MQTT_TLS_VERIFY_*` |
| `void weida_mqtt_tls_client_drop(weida_mqtt_tls_client *b)` | |

`weida_mqtt_connect_options_set_tls(options, tls)` builds the terms **at that call** and copies
the result (NULL is plain TCP). Verifying with no trust anchor is refused there
(`-WEIDA_MQTT_ECONFIGURATION`) because it could only fail every handshake. TLS is `mqtts`: the
handshake completes before the CONNECT is written. There are no server-side values: MQTT is a
client.

## Options

Every setter returns 0, or `-WEIDA_MQTT_EINVAL` for a NULL handle, a NULL required string, a
string that is not UTF-8 or an enumeration outside its constants (the value is left unchanged).
Durations in are milliseconds (`_ms`); an optional duration or number is `int64_t` and a negative
value is none (R7); a flag is an `int` (0 false); an optional string is NULL for none; optional
bytes are NULL with length 0 for none and a non-NULL pointer with length 0 for an empty value.
`weida_mqtt_limits_set_*` take the field's own width (`uint16_t` for `receive_maximum` and
`topic_alias_maximum`, `uint32_t` for `maximum_packet_size`, `uint64_t` counts otherwise).

**`weida_mqtt_limits`** (`Limits`): `_new`, `_set_receive_maximum`, `_set_maximum_packet_size`,
`_set_topic_alias_maximum`, `_set_max_subscription_identifiers`, `_set_max_user_properties`,
`_set_incoming_queue`, `_set_incoming_queue_bytes`, `_set_max_inflight`, `_set_max_inflight_bytes`,
`_set_max_alias_bytes`, `_set_max_addresses`, `_validate` (`Limits::validate`,
`-WEIDA_MQTT_ECONFIGURATION`), `_drop`. Where a function takes `const weida_mqtt_limits *`, NULL is
`Limits::default()`.

**`weida_mqtt_will`** (`WillMessage`): `_new`, `_set_topic`, `_set_payload`, `_set_qos`,
`_set_retain`, `_set_delay_ms`, `_set_message_expiry_ms`, `_set_content_type`,
`_set_response_topic`, `_set_correlation_data`, `_drop`.

**`weida_mqtt_connect_options`** (`ConnectOptions`): `_new(client_id, out)` (`ConnectOptions::new`),
`_set_clean_start`, `_set_keep_alive_ms`, `_set_session_expiry_ms`,
`_set_request_response_information`, `_set_request_problem_information`, `_set_user_name`,
`_set_password`, `_set_authentication_method`, `_set_authentication_data`, `_set_will` (a copy;
NULL is no Will), `_set_tls` (above), `_add_user_property` (`user_properties` is a list: one call
per pair, in order), `_set_limits` (a copy; NULL is the default), `_set_connect_timeout_ms`,
`_set_ping_timeout_ms`, `_set_write_timeout_ms`, `_validate` (`ConnectOptions::validate`:
`-WEIDA_MQTT_ECONFIGURATION`, or `-WEIDA_MQTT_EINVALID_TOPIC` for a Will topic with a wildcard),
`_keep_alive_seconds(h, uint16_t *out)`, `_effective_ping_timeout_us(h, int64_t keep_alive_ms, uint64_t *out)`
(1 and a value, or 0 for none) and `_effective_write_timeout_us(h, int64_t keep_alive_ms)`, `_drop`.
A connect validates a copy itself, so calling `_validate` is for a caller that wants the verdict
earlier.

## Connecting

| Function | Rust | Notes |
| --- | --- | --- |
| `int weida_mqtt_client_connect(ctx, address, options, weida_mqtt_client_connect_op **out)` | `Client::connect` | a session of the connection's own |
| `int weida_mqtt_client_connect_session(ctx, address, options, session, out)` | `Client::connect_session` | `session` must not be NULL |
| `int weida_mqtt_client_connect_with(ctx, address, options, auth, out)` | `Client::connect_with` | `auth` must not be NULL; `options` must name an `authentication_method` |
| `int weida_mqtt_client_connect_full(ctx, address, options, session, auth, out)` | `Client::connect_full` | either may be NULL: no session is the connection's own, no queue is no authenticator |

`address` is `host:port` or `[v6]:port`. The start functions never block and copy their inputs;
the connect (resolving, dialling, the TLS handshake, the CONNECT, the AUTH exchange and the
CONNACK, bounded together by `connect_timeout`) runs on the reactor as the op.

| Function | Returns |
| --- | --- |
| `int weida_mqtt_client_connect_op_fd(op, int64_t *out)` | 0; readable once the connect finished |
| `int weida_mqtt_client_connect_op_wait(op, int64_t timeout_ms, weida_mqtt_client **out_client, weida_mqtt_events **out_events)` | 0 and both handles; or the connect's failure: `-WEIDA_MQTT_ECONNECTION_REFUSED` (reason: the CONNACK code), `-WEIDA_MQTT_ETIMEOUT`, `-WEIDA_MQTT_EIO`, `-WEIDA_MQTT_ECONFIGURATION`, `-WEIDA_MQTT_EAUTHENTICATION_FAILED`, `-WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE`, ...; `-WEIDA_MQTT_EAGAIN`, `-WEIDA_MQTT_EINTR`; a second wait is `-WEIDA_MQTT_ECLOSED` |
| `void weida_mqtt_client_connect_op_drop(op)` | aborts an unfinished connect |

A refused connect is the op's failure, so the broker's reason code is read with
`weida_mqtt_last_error_reason` right after the failing `_wait`.

## The client

Getters of a connected `weida_mqtt_client`:

| Function | Rust | Returns |
| --- | --- | --- |
| `int weida_mqtt_client_server_limits(c, weida_mqtt_server_limits **out)` | `server_limits` | a read-only handle shared with the client |
| `int weida_mqtt_client_session_present(c)` | `session_present` | 1 or 0 |
| `const char *weida_mqtt_client_client_id(c, size_t *len_out)` | `client_id` | the Client Identifier in force, the server's assigned one for a zero-length one |
| `const char *weida_mqtt_client_response_information(c, size_t *len_out)` | `response_information` | NULL when none |
| `int weida_mqtt_client_response_topic(c, const char *suffix, weida_mqtt_text **out)` | `response_topic` | 1 and the text; 0 and NULL when the server offered no namespace; `-WEIDA_MQTT_EINVALID_TOPIC` |
| `int weida_mqtt_client_is_encrypted(c)` | `is_encrypted` | 1 or 0 |
| `int weida_mqtt_client_keep_alive_us(c, uint64_t *out)` | `keep_alive` | 1 and microseconds, 0 when disabled |
| `int weida_mqtt_client_resumption(c)` | `resumption` | a `WEIDA_MQTT_RESUMPTION_*` constant |
| `int weida_mqtt_client_session(c, weida_mqtt_session **out)` | `session` | a handle sharing the connection's session state |
| `int weida_mqtt_client_subscriptions(c, weida_mqtt_subscriptions **out)` | `subscriptions` | a snapshot |
| `void weida_mqtt_client_drop(c)` | | |

`weida_mqtt_server_limits_*` getters read the `ServerLimits` fields (`_receive_maximum`,
`_maximum_qos`, `_retain_available`, `_maximum_packet_size(h, uint32_t *out)` 1 or 0,
`_topic_alias_maximum`, `_wildcard_subscription_available`, `_subscription_identifiers_available`,
`_shared_subscription_available`, `_server_keep_alive_us(h, uint64_t *out)`,
`_session_expiry_interval_us`, `_assigned_client_identifier`, `_response_information`,
`_server_reference`, `_reason_string`, `_send_packet_ceiling`), and two checks:
`_require(h, feature)` (`ServerLimits::require`: `-WEIDA_MQTT_EUNAVAILABLE` with the code the
server would have sent) and `_check_topic_alias(h, alias)`.

**Operations** are ops: each start function never blocks, copies its inputs, never returns
`EAGAIN` or `EINTR` and spawns the work on the reactor; the op has `_fd`, `_wait(op, timeout_ms, ...)`
and `_drop`, takes its result once (R3b).

| Start function | Rust | The wait yields |
| --- | --- | --- |
| `weida_mqtt_client_publish(c, message, out)` | `publish` | `int *out_kind, int *out_reason`: the `WEIDA_MQTT_COMPLETION_*` kind and the hop's reason code (-1 at QoS 0) |
| `weida_mqtt_client_subscribe(c, subs, n, out)`, `_subscribe_with(c, subs, n, int64_t identifier, out)` | `subscribe`, `subscribe_with` | `weida_mqtt_reason_codes **out` |
| `weida_mqtt_client_unsubscribe(c, filters, n, out)` | `unsubscribe` | `weida_mqtt_reason_codes **out` |
| `weida_mqtt_client_ping(c, out)` | `ping` | nothing |
| `weida_mqtt_client_disconnect(c, reason, out)`, `_disconnect_with(c, reason, int64_t session_expiry_ms, out)` | `disconnect`, `disconnect_with` | nothing |
| `weida_mqtt_client_reauthenticate(c, out)` | `reauthenticate` | nothing |

`subs` is an array of `n` `const weida_mqtt_subscription *`, `filters` an array of `n` NUL-terminated
strings; each may be NULL only with `n == 0`, which the library then refuses
(`-WEIDA_MQTT_ECONFIGURATION`, an empty SUBSCRIBE is a Protocol Error). A publish past the send
quota waits **in the op**, never in the start function; **dropping the op before the message is on
the wire withdraws it**, so a retry cannot duplicate it. Once the PUBLISH is on the wire the
exchange is session state and runs to its end whatever the caller does. A SUBACK or UNSUBACK with
a failure code for one filter is not the op's failure: read every code. The codes of a publish
that failed instead are `-WEIDA_MQTT_EUNAVAILABLE` (a QoS or RETAIN the server declared
unavailable, refused before the wire), `-WEIDA_MQTT_EINVALID_TOPIC`, `-WEIDA_MQTT_EQUOTA_EXHAUSTED`
and `-WEIDA_MQTT_ENOT_CONNECTED`.

`weida_mqtt_reason_codes_len(c)` and `_at(c, i)` read one code per filter, in the order the
filters were sent (-1 past the end), `_drop` releases them.

## Messages

`weida_mqtt_message` is `Message` as a builder: `_new(topic, data, len, out)` (QoS 0, the payload
copied), `_delete_retained(topic, out)`, `_set_qos`, `_set_retain`, `_set_payload_format` (a
`WEIDA_MQTT_PAYLOAD_FORMAT_*` constant, negative for none), `_set_message_expiry_ms`,
`_set_content_type`, `_set_response_topic`, `_set_correlation_data`, `_add_user_property`,
`_check(m, server_limits)` (`Message::check`) and `_drop`. A publish copies the message, which may
be changed and published again.

`weida_mqtt_delivery` is `Delivery` (R8 style: the payload and its properties read through getters):
`_topic`, `_payload` (bytes and length, never NULL for a live delivery), `_qos` (the QoS it was
**delivered** at), `_retain`, `_dup`, `_packet_id(d, uint16_t *out)` (1 at QoS 1 and 2),
`_origin(d, retain_as_published)` (`Delivery::origin`), `_payload_format(d, int *out)`,
`_message_expiry_us(d, uint64_t *out)`, `_content_type`, `_response_topic`, `_correlation_data`,
`_user_property_count`, `_user_property_key(d, i, len)`, `_user_property_value(d, i, len)`,
`_subscription_identifier_count`, `_subscription_identifier(d, i)` (0 past the end),
`_truncated` (more pairs or identifiers arrived than `Limits` keeps: the lists hold the first),
`_drop`. Holding a delivery pins nothing of the connection.

## Subscriptions and sessions

`weida_mqtt_subscription` is `Subscription`: `_new(filter, maximum_qos, out)`, `_set_no_local`,
`_set_retain_as_published`, `_set_retain_handling`, `_is_shared`, `_check(s, server_limits)`
(`Subscription::check`) and `_drop`. The topic helpers are plain functions:
`weida_mqtt_matches(filter, topic)` (1 or 0), `weida_mqtt_check_topic_filter(filter)`,
`weida_mqtt_check_topic_name(topic, allow_empty)` and `weida_mqtt_split_shared(filter, out)`
(1 and a `weida_mqtt_shared` with `_name` and `_filter`, 0 and NULL when the filter is not shared).

`weida_mqtt_subscriptions` is a snapshot of the mirror: `_len`, `_find(s, filter, size_t *out_index)`
(1 or 0), and per index `_filter`, `_maximum_qos`, `_no_local`, `_retain_as_published`,
`_retain_handling`, `_identifier(s, i, uint32_t *out)` (1 or 0, `-WEIDA_MQTT_EINVAL` past the end)
and `_granted` (the SUBACK byte). A getter past the end returns -1 or NULL. `Subscriptions::matching`
is a loop over the entries with `weida_mqtt_matches`.

`weida_mqtt_session` is `Session`, the **state of a session held by the application** so that it
outlives the connection. It shares its state with the connection that uses it (as `Session` is a
shared handle in Rust), so reading it while connected reads the live state.

| Function | Rust |
| --- | --- |
| `weida_mqtt_session_new(client_id, const weida_mqtt_limits *limits, out)` | `Session::new` (NULL limits: the default) |
| `weida_mqtt_session_client_id(s, len_out)` | `client_id` |
| `weida_mqtt_session_is_empty(s)`, `_in_flight(s)`, `_awaiting_pubrel(s)` | `is_empty`, `in_flight`, `awaiting_pubrel` |
| `uint16_t weida_mqtt_session_send_quota(s)`, `_receive_maximum(s)` | `send_quota` (what is left of the smaller of the server's `Receive Maximum` and the in-flight ceiling), `receive_maximum` (this client's own declaration); 0 for NULL |
| `weida_mqtt_session_clear(s)` | `clear` |
| `weida_mqtt_session_subscriptions(s, out)` | `subscriptions` |

To reconnect, keep the session handle and call `weida_mqtt_client_connect_session` with it and
the same options (`clean_start` 0 and a `session_expiry`). On `Session Present` 1 the session's
unacknowledged exchanges go back on the wire, with DUP 1 and their original identifiers, as the
first act of the connection; **there is no other retransmission**. An exchange that outlived the
connection it started on has no op left, so its completion arrives as a
`WEIDA_MQTT_EVENT_COMPLETED` event, and a message the server can no longer accept as
`WEIDA_MQTT_EVENT_ABANDONED`.

## Events

`weida_mqtt_events` is `Events` and a try handle (R3a): `weida_mqtt_events_next(e, timeout_ms, out)`
takes the next event (0 and an event; 0 and NULL once the connection task has finished and every
event was taken; `-WEIDA_MQTT_EAGAIN`, `-WEIDA_MQTT_EINTR`, `-WEIDA_MQTT_ECLOSED` once the handle
was dropped). `Events::next` takes `&mut self`; the handle serialises concurrent callers on its
lock (R5) and a try that gives up leaves the take in flight, so nothing it received is lost.
`weida_mqtt_events_fd(e, out)` is the readiness descriptor (R11); it is raised once when first
asked for, so an event that arrived before the first try is not missed, and that first try may
find nothing, which R11 allows.

Taking an event is what makes room for the next: the connection stops reading its socket while
`incoming_queue` events or `incoming_queue_bytes` bytes wait. A QoS 1 and 2 delivery is
acknowledged once its event is **queued**: dropping the event loses the message.

| Function | Returns |
| --- | --- |
| `int weida_mqtt_event_kind(e)` | a `WEIDA_MQTT_EVENT_*` constant |
| `int weida_mqtt_event_take_delivery(e, weida_mqtt_delivery **out)` | a `DELIVERED` event's delivery, once (a second call is `-WEIDA_MQTT_ECLOSED`; another kind `-WEIDA_MQTT_EINVAL`) |
| `int weida_mqtt_event_packet_id(e, uint16_t *out)` | 1 for `COMPLETED` and `ABANDONED`, else 0 |
| `int weida_mqtt_event_completion(e, int *out_kind, int *out_reason)` | 1 for `COMPLETED`, else 0; what a publish op yields |
| `int weida_mqtt_event_error_code(e)` | the positive `WEIDA_MQTT_E*` code of a `DISCONNECTED` or `ABANDONED` event, 0 otherwise |
| `int weida_mqtt_event_error_reason(e)`, `_error_os_code(e)`, `_error_message(e, len_out)` | the MQTT reason code (-1 when none), the OS code, the text |
| `void weida_mqtt_event_drop(e)` | |

A server DISCONNECT arrives as a `DISCONNECTED` event with `WEIDA_MQTT_ESERVER_DISCONNECTED` and
its code, never as a bare close: 5.0's improvement over 3.1.1 is kept visible. `DISCONNECTED` is
always the last event, also after `weida_mqtt_client_disconnect`.

## The authentication queue

`Authenticator` is a **synchronous callback** on the connection's loop (`challenge` for a
`Continue authentication`, `finish` to verify the server's final data), at most 8 rounds per
exchange. A C ABI takes no callback (decision 10 of
[0045](../decisions/0045-the-c-abi-is-the-boundary.md)); the AUTH rounds become the core's request
queue ([implementing.md](implementing.md#synchronous-callbacks-the-request-queue)), the first
callback of the protocol libraries mapped that way.

| Function | Returns |
| --- | --- |
| `int weida_mqtt_auth_queue_new(uint64_t bound_ms, weida_mqtt_auth_queue **out)` | 0; requests expire after `bound_ms` |
| `int weida_mqtt_auth_queue_set_bound_ms(q, uint64_t ms)` | 0; for later requests |
| `int weida_mqtt_auth_queue_fd(q, int64_t *out)` | 0; readable when a `_recv` will not block |
| `int weida_mqtt_auth_queue_recv(q, int64_t timeout_ms, weida_mqtt_auth_request **out)` | 0 and a request; `-WEIDA_MQTT_EAGAIN`; `-WEIDA_MQTT_ECLOSED` once dropped |
| `void weida_mqtt_auth_queue_drop(q)` | refuses what waits and everything that comes |
| `int weida_mqtt_auth_request_kind(r)` | `WEIDA_MQTT_AUTH_CHALLENGE` or `_FINISH` |
| `const uint8_t *weida_mqtt_auth_request_data(r, size_t *len_out)` | the server's `Authentication Data`; NULL when it sent none |
| `int weida_mqtt_auth_request_answer(r, const uint8_t *data, size_t len)` | 0; once. A challenge's bytes become the client's `Authentication Data`; for a `FINISH` any answer accepts the server. `-WEIDA_MQTT_ECLOSED` when already answered or refused, or when the bound expired |
| `int weida_mqtt_auth_request_refuse(r)` | 0; the connect (or the re-authentication) fails with `-WEIDA_MQTT_EAUTHENTICATION_FAILED` |
| `void weida_mqtt_auth_request_drop(r)` | refuses when not answered |

- **Serve the queue while the connect op runs.** Put `weida_mqtt_auth_queue_fd` in the same
  `weida_mqtt_poll` set as the op's descriptor, or serve the queue on another thread. A caller
  that only waits on the op deadlocks until the bound refuses it. Every language binding says so.
- **The bound** is per queue; a request that waits past it is refused, and the connect then fails
  with `-WEIDA_MQTT_EAUTHENTICATION_FAILED`. Each request in service holds one reactor thread until
  it is answered or its bound expires (Tokio hands the worker's other tasks to another thread, so
  the reactor's I/O keeps running). The default is the caller's: 30 000 ms is the smoke test's and
  a reasonable interactive value; the Rust crate bounds the whole connect by `connect_timeout`
  (10 s by default), which is what ends the exchange first.
- **A queue serves a connection for as long as the connection lives**, because
  `weida_mqtt_client_reauthenticate` asks it again; hand one queue to one connection, and drop it
  after the connection.
- **Refusing a `FINISH` is how a client refuses a server that did not prove itself.** A mechanism
  with no server proof answers the `FINISH` request at once; a request for a mechanism that has
  one is where the application checks it.

## Readiness and threads

Every op, the events handle and the authentication queue have a descriptor (R11) usable in
`int weida_mqtt_poll(weida_mqtt_poll_item *items, size_t n, int64_t timeout_ms)` with
`WEIDA_MQTT_POLLIN`; the contract and the item's layout are [poll.md](poll.md)'s, with the prefix.
Any handle may be used from any thread (R5); `_drop` wakes every wait on it with
`-WEIDA_MQTT_ECLOSED`. `weida_mqtt_version(void)` is the workspace version every library of one
build carries, and `weida_mqtt_strerror(int)` describes a code of either sign.

## Decisions this mapping took

- **One handle per Rust type that a caller holds**, per-method op types
  (`weida_mqtt_client_publish_op`, ...) as R1 names them, and read-only snapshots for what Rust
  lends (`Subscriptions`, `ServerLimits`).
- **`Events::next(&mut self)` is a try under the handle's lock** (`Tried<Lent<Events, _>>`), the
  pattern every `&mut self` receive of the other libraries copies.
- **`Authenticator` is a queue with a bound** (above). The two methods are one request type with
  a kind, so one application loop serves both.
- **Configuration is validated where the owning call runs** (`_validate` is the same check, run
  early): a connect op reports `-WEIDA_MQTT_ECONFIGURATION`, not the start function. TLS terms are
  the one exception, built when they are set, because the builder's value is copied there.
- **`Error::Configuration` for core TLS refusals** (no TLS variant exists) and for a Subscription
  Identifier outside 1 to 268 435 455 (a value above `UINT32_MAX` is `-WEIDA_MQTT_EINVAL`, R7).
- **The context creates the library's `Context` inside the core `Reactor`** with the reactor
  entered, so the shared machinery of R12 and R13 is implemented once; no ambient-runtime
  constructor exists (no caller's Tokio runtime).
- **No durable session storage.** `Session` is in memory, as in Rust: a session outlives a
  connection, not a process. Persisting one to disk is not a function of the Rust crate either.
