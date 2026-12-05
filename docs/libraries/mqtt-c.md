# weida-mqtt's C ABI (`libweida_mqtt`, against the Rust API of `crates/mqtt/weida-mqtt`) — feature parity

## 1. What a row means

The reference is the **Rust API of `weida-mqtt`**: every item `crates/mqtt/weida-mqtt/src/lib.rs`
exports (the crate's behaviour against the specification is [mqtt.md](mqtt.md)). The C ABI is
`crates/mqtt/weida-mqtt-c`, with the rules R1 to R13 of [docs/c/README.md](../c/README.md) and the
library's own tables in [docs/c/mqtt.md](../c/mqtt.md). Each row has one of three verdicts:

- **present**: the C function that maps it, by R1's names, and the test that proves it;
- **refused**: deliberately not mapped, with the rule or reason that refuses it;
- **absent**: not mapped, with why and what the caller does instead.

There is no "partial": a type with some methods mapped has one row per method. Features:
`weida-mqtt` is built with `tls` and without `blocking` (R3 and R4 replace the facade).

The tests named below are the unit tests of `crates/mqtt/weida-mqtt-c/src/` (`module::tests::name`,
the unit tier), the integration tests of `crates/mqtt/weida-mqtt-c/tests/io/abi.rs`
(`abi::name`, the integration tier, against the loopback broker of `tests/io/broker.rs`) and the C
program `crates/mqtt/weida-mqtt-c/tests/c/smoke.c` (`smoke.c`, run by `smoke.sh`).

## 2. Context and connecting

| `weida-mqtt` | C ABI | Verdict |
| --- | --- | --- |
| `Context::owned` | `weida_mqtt_context_owned` | present; `context::tests::a_context_needs_a_worker_and_an_out_parameter`, `abi::the_reactor_outlives_the_context_handle_while_a_client_is_in_use`, `smoke.c` |
| `Context::new`, `Context::with_handle` | — | refused: a C caller has no Tokio runtime to borrow or hand over; the ABI owns its reactor (R13) |
| `Context::exec`, `Debug for Context` | — | refused: the binding's own seam; no formatting at the ABI |
| `Client::connect` | `weida_mqtt_client_connect` (op) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `abi::a_refused_connect_reports_the_servers_reason_code`, `abi::a_connect_to_a_port_nobody_listens_on_fails_with_the_transport`, `smoke.c` |
| `Client::connect_session` | `weida_mqtt_client_connect_session` (op) | present; `abi::a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event` |
| `Client::connect_with` | `weida_mqtt_client_connect_with` (op; the `Authenticator` is an authentication queue) | present; `abi::the_authentication_queue_answers_the_servers_challenge_and_verifies_its_proof`, `abi::a_refused_proof_fails_the_connect_with_authentication_failed`, `abi::an_authenticator_without_a_method_is_refused_before_the_wire`, `smoke.c` |
| `Client::connect_full` | `weida_mqtt_client_connect_full` (op; a NULL session is the connection's own, a NULL queue no authenticator) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` |
| `(Client, Events)` result | the connect op's wait writes both handles | present; every `abi::` test |

## 3. The client

| `weida-mqtt` | C ABI | Verdict |
| --- | --- | --- |
| `Client::publish` | `weida_mqtt_client_publish` (op; its wait writes the completion's kind and reason code) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` (QoS 1), `abi::descriptors_follow_their_handles_in_one_poll_set` (QoS 0), `smoke.c` |
| `Client::subscribe` | `weida_mqtt_client_subscribe` (op; its wait yields a `weida_mqtt_reason_codes`) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `abi::a_refused_subscription_is_a_code_and_a_bad_filter_is_an_error`, `smoke.c` |
| `Client::subscribe_with` | `weida_mqtt_client_subscribe_with` (identifier as `int64_t`, negative is none) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` |
| `Client::unsubscribe` | `weida_mqtt_client_unsubscribe` (op) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` (0x00 then 0x11) |
| `Client::ping` | `weida_mqtt_client_ping` (op) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` |
| `Client::disconnect` | `weida_mqtt_client_disconnect` (op) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `smoke.c` |
| `Client::disconnect_with` | `weida_mqtt_client_disconnect_with` (op; the expiry as `int64_t` milliseconds) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` (the zero-then-non-zero Protocol Error is refused locally) |
| `Client::reauthenticate` | `weida_mqtt_client_reauthenticate` (op) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` (refused locally without a method). The AUTH 0x19 exchange itself is measured by the library's own tests; the loopback broker does not speak it |
| `Client::server_limits` | `weida_mqtt_client_server_limits` (a read-only handle) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` |
| `Client::session_present`, `client_id`, `is_encrypted` | `weida_mqtt_client_session_present`, `_client_id`, `_is_encrypted` | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `abi::a_connection_over_tls_is_encrypted_and_serves_a_subscription` |
| `Client::response_information`, `response_topic` | `weida_mqtt_client_response_information`, `_response_topic` (1 and a `weida_mqtt_text`, or 0 and NULL) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` (no namespace offered: 0) |
| `Client::keep_alive` | `weida_mqtt_client_keep_alive_us` (1 and microseconds, 0 when disabled) | present; `abi::the_remaining_operations_and_getters_agree_with_the_connection` |
| `Client::session`, `resumption` | `weida_mqtt_client_session`, `_resumption` | present; `abi::a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event`, `abi::the_remaining_operations_and_getters_agree_with_the_connection` |
| `Client::subscriptions` | `weida_mqtt_client_subscriptions` (a snapshot) | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` |
| `Drop for Client` | `weida_mqtt_client_drop` | present; R1 |
| `Events::next` | `weida_mqtt_events_next` (a try under the handle's lock, R3a and R5), `_events_fd`, `_events_drop` | present; `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `abi::descriptors_follow_their_handles_in_one_poll_set`, `abi::dropping_the_events_ends_a_blocked_next_with_eclosed` |
| `Event::Disconnected` | `weida_mqtt_event_kind` `WEIDA_MQTT_EVENT_DISCONNECTED`, `_error_code`, `_error_reason`, `_error_os_code`, `_error_message` | present; `events::tests::a_disconnect_carries_the_servers_code_as_a_named_error`, `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` |
| `Event::Delivered` | `WEIDA_MQTT_EVENT_DELIVERED`, `weida_mqtt_event_take_delivery` | present; `events::tests::a_delivery_is_taken_once`, `abi::a_message_published_at_qos_1_comes_back_through_its_subscription`, `smoke.c` |
| `Event::Completed` | `WEIDA_MQTT_EVENT_COMPLETED`, `_event_packet_id`, `_event_completion` | present; `events::tests::a_completed_exchange_reads_back_its_id_and_what_the_hop_certified`, `abi::a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event` |
| `Event::Abandoned` | `WEIDA_MQTT_EVENT_ABANDONED`, `_event_packet_id`, the error getters | present; `events::tests::an_abandoned_message_names_why_it_was_given_up` (a library-side event the loopback broker cannot provoke: it needs a server whose `Maximum Packet Size` shrank between connections) |
| `Event` (non-exhaustive) | `WEIDA_MQTT_EVENT_UNKNOWN` for a kind a later version adds | present; R7 |
| `blocking::{BlockingContext, BlockingClient, Deliveries}` | — | refused: the synchronous facade is what R3 and R4 replace: every op has a timeout and every wait a descriptor, and a binding blocks where it likes |

## 4. Options, limits and TLS

| `weida-mqtt` | C ABI | Verdict |
| --- | --- | --- |
| `ConnectOptions` (17 fields) | `weida_mqtt_connect_options` and one setter per field (`client_id` at `_new`; `user_properties` by `_add_user_property`) | present; `options::tests::every_setter_lands_on_its_field`, `options::tests::optional_text_and_bytes_clear_on_null_and_null_with_a_length_is_invalid` |
| `ConnectOptions::new`, `Default` | `weida_mqtt_connect_options_new` | present; `options::tests::every_setter_lands_on_its_field` |
| `ConnectOptions::validate` | `weida_mqtt_connect_options_validate`; every connect validates | present; `options::tests::validation_is_the_rust_librarys_and_names_the_rule` |
| `ConnectOptions::keep_alive_seconds`, `effective_ping_timeout`, `effective_write_timeout` | `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | present; `options::tests::validation_is_the_rust_librarys_and_names_the_rule`, `options::tests::the_derived_timeouts_follow_the_keep_alive_in_force` |
| `Debug for ConnectOptions` (credentials as lengths) | — | refused: no formatting at the ABI; the handle is opaque and the credentials are never readable back |
| `ConnectOptions::tls`, `TlsOptions::new`, `with_server_name` | `weida_mqtt_tls_client` and `weida_mqtt_connect_options_set_tls` (the core's builder, copied at the set) | present; `tls::tests::terms_that_accept_any_certificate_build_and_carry_their_name`, `abi::a_connection_over_tls_is_encrypted_and_serves_a_subscription` |
| `TlsOptions` fields (`config`, `server_name`) | — | refused: a rustls `ClientConfig` is a Rust value; the C caller builds it from PEM through the builder |
| `WillMessage` (9 fields) | `weida_mqtt_will` and one setter per field | present; `options::tests::every_setter_lands_on_its_field` |
| `Limits` (11 fields), `Default`, `validate` | `weida_mqtt_limits` and one setter per field, `_validate` | present; `limits::tests::every_setter_lands_on_its_field`, `limits::tests::limits_that_cannot_work_are_a_configuration_error` |
| `Limits::MAX_PACKET_SIZE`, `DEFAULT_RECEIVE_MAXIMUM`, `DEFAULT_TOPIC_ALIAS_MAXIMUM`, `MAX_KEEP_ALIVE`, `MAX_INTERVAL`, `MAX_TIMEOUT`, `MAX_TOPIC_BYTES` | `WEIDA_MQTT_MAX_PACKET_SIZE`, `_DEFAULT_RECEIVE_MAXIMUM`, `_DEFAULT_TOPIC_ALIAS_MAXIMUM`, `_MAX_KEEP_ALIVE_MS`, `_MAX_INTERVAL_MS`, `_MAX_TIMEOUT_MS`, `_MAX_TOPIC_BYTES` (asserted equal at compile time) | present |
| `ServerLimits` (14 fields) | `weida_mqtt_server_limits_*` getters | present; `limits::tests::a_server_that_declared_nothing_means_the_specifications_defaults`, `limits::tests::what_the_server_declared_reads_back_and_refuses_locally` |
| `ServerLimits::require`, `check_topic_alias`, `send_packet_ceiling` | `weida_mqtt_server_limits_require`, `_check_topic_alias`, `_send_packet_ceiling` | present; `limits::tests::what_the_server_declared_reads_back_and_refuses_locally` |
| `ServerLimits::from_connack`, `Default` | — | refused: built from a codec `Connack`, which the ABI does not expose; the client hands the result back |
| `Feature` | `WEIDA_MQTT_FEATURE_*` (`Qos` as three constants) | present; `values::tests::enumerations_take_their_wire_values_only` |
| `Feature::reason_code`, `name`, `Display` | the reason code is `weida_mqtt_last_error_reason`, the name `_last_error_condition` | present; `error::tests::a_failure_records_its_reason_condition_and_os_code` |

## 5. Messages, subscriptions and sessions

| `weida-mqtt` | C ABI | Verdict |
| --- | --- | --- |
| `Message` (10 fields) | `weida_mqtt_message` and one setter per field, `_new` | present; `message::tests::every_setter_lands_on_its_field` |
| `Message::new`, `at`, `retained` | `weida_mqtt_message_new`, `_set_qos`, `_set_retain` | present; `message::tests::every_setter_lands_on_its_field` |
| `Message::delete_retained` | `weida_mqtt_message_delete_retained` | present; `message::tests::a_delete_is_a_retained_message_with_no_payload` |
| `Message::check` | `weida_mqtt_message_check` | present; `message::tests::a_check_names_what_the_server_refuses` |
| `Message::into_stored`, `StoredPublish` (`to_publish`, `borrowed_user_properties`) | — | refused: the session's own stored form of a QoS > 0 message, for the connection that resends it; not a user value |
| `Completion` (`Sent`, `Acknowledged`, `Refused`, `Complete`) | `WEIDA_MQTT_COMPLETION_*`, the publish op's `out_kind` and `out_reason` | present; `values::tests::a_completion_is_its_kind_and_the_hops_code`, `abi::a_message_published_at_qos_1_comes_back_through_its_subscription` |
| `Completion::is_error`, `reason_code` | `weida_mqtt_completion_is_error`, the `out_reason` (-1 for none) | present; `client::tests::the_getters_of_no_client_say_nothing` |
| `Delivery` (7 fields), `origin` | `weida_mqtt_delivery_*` getters, `_origin` | present; `message::tests::a_delivery_reads_back_through_its_getters`, `message::tests::a_delivery_without_properties_has_none_and_an_empty_payload_is_not_null` |
| `DeliveryProperties` (8 fields) | the `weida_mqtt_delivery_*` property getters | present; `message::tests::a_delivery_reads_back_through_its_getters` |
| `Delivery::read`, `DeliveryProperties::read` | — | refused: built from a codec `Publish`, which the ABI does not expose |
| `RetainedOrigin` | `WEIDA_MQTT_ORIGIN_*` | present; `message::tests::a_delivery_reads_back_through_its_getters` |
| `Subscription` (`new`, `no_local`, `retain_as_published`, `retain_handling`, `is_shared`) | `weida_mqtt_subscription_new`, `_set_no_local`, `_set_retain_as_published`, `_set_retain_handling`, `_is_shared` | present; `subscription::tests::the_setters_land_on_the_options` |
| `Subscription::check` | `weida_mqtt_subscription_check` | present; `subscription::tests::a_check_refuses_with_the_code_the_server_would_have_sent` |
| `SubscriptionRecord` | `weida_mqtt_subscriptions_*` getters by index | present; `subscription::tests::a_snapshot_reads_back_each_entry_in_recorded_order` |
| `Subscriptions::len`, `is_empty`, `iter`, `get` | `weida_mqtt_subscriptions_len`, the getters by index, `_find` | present; `subscription::tests::a_snapshot_reads_back_each_entry_in_recorded_order` |
| `Subscriptions::matching` | — | refused: a loop over the entries with `weida_mqtt_matches` |
| `Subscriptions::new`, `record`, `remove`, `clear` | — | refused: the session records what the SUBACK granted; a snapshot is read only, and `weida_mqtt_session_clear` discards the whole session |
| `Shared`, `split_shared` | `weida_mqtt_shared`, `weida_mqtt_split_shared` | present; `topic::tests::a_shared_filter_splits_and_a_plain_one_does_not` |
| `check_topic_filter`, `check_topic_name`, `matches` | `weida_mqtt_check_topic_filter`, `_check_topic_name`, `_matches` | present; `topic::tests::the_matcher_is_the_specifications_with_its_dollar_rule`, `topic::tests::a_broken_grammar_names_its_rule` |
| `SHARE_PREFIX` | — | absent: a string constant, which cbindgen cannot emit; the text is `$share/` and `weida_mqtt_subscription_is_shared` asks the question |
| `Session::new`, `client_id`, `is_empty`, `in_flight`, `awaiting_pubrel`, `send_quota`, `receive_maximum`, `clear`, `subscriptions` | `weida_mqtt_session_new`, `_client_id`, `_is_empty`, `_in_flight`, `_awaiting_pubrel`, `_send_quota`, `_receive_maximum`, `_clear`, `_subscriptions` | present; `session::tests::a_new_session_is_empty_and_keyed_by_its_client_id`, `abi::a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event` |
| `Session::declare_expiry`, `revise_expiry_on_disconnect`, `accept_connack`, `resend`, `message_of`, `apply_limits`, `set_send_quota`, `allocate_control`, `release_control`, `record_subscription`, `forget_subscription`, `allocate`, `stage_of`, `release`, `release_awaiting`, `pubrec_received`, `inbound_qos2_received`, `inbound_qos2_released`, `holds_inbound_qos2` | — | refused: the connection's bookkeeping on the application's shared state (identifier allocation, the send quota's setter, the QoS 2 handshake, the CONNACK rules of 3.2.2.1.1); `connect_session` and the DISCONNECT rule of `disconnect_with` call them where the protocol says |
| `InFlight`, `Stage`, `Resend`, `Resumption` | `Resumption` as `WEIDA_MQTT_RESUMPTION_*` and `weida_mqtt_client_resumption`; the others refused | present for `Resumption`; `abi::a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event`. `InFlight`, `Stage` and `Resend` refused: internal-facing state of the retransmission, of which a caller reads the counts (`_in_flight`) |

## 6. Authentication, errors and the codec's vocabulary

| `weida-mqtt` | C ABI | Verdict |
| --- | --- | --- |
| `Authenticator::challenge`, `finish` | `weida_mqtt_auth_queue` and `weida_mqtt_auth_request`: a request of `WEIDA_MQTT_AUTH_CHALLENGE` or `_FINISH`, answered by `_answer`, refused by `_refuse` or `_drop`, with a bound (decision 10 of 0045; [docs/c/mqtt.md](../c/mqtt.md#the-authentication-queue)) | present; `auth::tests::a_challenge_is_answered_by_the_applications_bytes`, `auth::tests::a_finish_is_accepted_by_any_answer_and_failed_by_a_refusal`, `auth::tests::a_request_nobody_answers_is_refused_when_its_bound_expires`, `abi::the_authentication_queue_answers_the_servers_challenge_and_verifies_its_proof` |
| `Error` (19 variants) | `WEIDA_MQTT_E*` 1 to 19, the thread-local record | present; `error::tests::every_variant_has_its_own_code_below_the_abi_codes` |
| `Error::reason_code` | `weida_mqtt_last_error_reason`, `weida_mqtt_event_error_reason` | present; `error::tests::a_failure_records_its_reason_condition_and_os_code`, `abi::a_refused_connect_reports_the_servers_reason_code` |
| `Error`'s payloads (`Io`'s `io::Error`, `Protocol`'s `DecodeError`, `Encode`'s `EncodeError`) | the OS code, and the text of `Display` | present for the OS code (`error::tests::a_failure_records_its_reason_condition_and_os_code`, `abi::a_connect_to_a_port_nobody_listens_on_fails_with_the_transport`); the codec's error values are not exposed, their text and reason code are |
| `Result` | — | refused: Rust type machinery; every fallible function returns a status |
| `ConnectReasonCode`, `DisconnectReasonCode`, `SubackReasonCode`, `UnsubackReasonCode` | `WEIDA_MQTT_CONNECT_*`, `_DISCONNECT_*`, `_SUBACK_*`, `_UNSUBACK_*` | present; `values::tests::connect_reason_constants_are_the_codes_bytes`, `values::tests::disconnect_reason_constants_are_the_codes_bytes`, `values::tests::subscription_reason_constants_are_the_codes_bytes` |
| `PubackReasonCode`, `PubrecReasonCode`, `PubrelReasonCode`, `PubcompReasonCode` (inside `Completion`) | `WEIDA_MQTT_PUBACK_*`, `_PUBREL_*` | present; `values::tests::publish_and_ack_reason_constants_are_the_codes_bytes` |
| `QoS`, `RetainHandling`, `PayloadFormat` | `WEIDA_MQTT_QOS_*`, `_RETAIN_HANDLING_*`, `_PAYLOAD_FORMAT_*` | present; `values::tests::enumerations_take_their_wire_values_only` |
| `SubscriptionOptions` | the three options of `Subscription`, as setters and getters | present; `subscription::tests::the_setters_land_on_the_options` |
| `PacketType` | — | refused: wire vocabulary; it appears only in the text of `UnexpectedPacket` and `AcknowledgementLengthMismatch` |
| `Packet` | — | refused: the wire representation, not a user value |
| `Stream`, `Stream::peer_addr`, `is_encrypted` | `weida_mqtt_client_is_encrypted` | present for `is_encrypted`; `Stream` itself and `peer_addr` refused: the transport is the library's own |
| `Aliased`, `InboundAliases`, `OutboundAliases` and their methods | — | refused: the connection's Topic Alias tables, bounded by `Limits` and `ServerLimits`, not a user API |
| `Bytes` | — | refused: a Rust buffer type; payloads are bytes and a length |
| `weida_mqtt_version`, `weida_mqtt_strerror`, `weida_mqtt_poll`, `weida_mqtt_last_error_*` | the machinery every C library exports under its prefix (R9, R11) | present; `machinery::tests::the_abi_codes_are_the_cores`, `machinery::tests::the_item_is_the_cores_item`, `machinery::tests::the_version_is_the_workspace_version`, `abi::descriptors_follow_their_handles_in_one_poll_set` |

## 7. What the C ABI cannot express

Nothing a user needs is out of reach. What is refused is Rust-side machinery (`Result`, `Bytes`,
the codec's `Packet` and `PacketType`, the connection's alias tables and the session's
retransmission bookkeeping), the ambient-runtime constructors, the synchronous facade and the
constructors that take codec packets.
