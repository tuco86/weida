# weida-amqp's C ABI (`libweida_amqp`, against the Rust API of `crates/amqp/weida-amqp`) — feature parity

## 1. What a row means

The reference is the **Rust API of `weida-amqp`**: every item `crates/amqp/weida-amqp/src/lib.rs`
exports (the crate's behaviour against the specification is [amqp.md](amqp.md)). The codec types
that appear in its signatures are `weida-amqp-codec`'s and are mapped where a signature needs
them. The C ABI is `crates/amqp/weida-amqp-c`, with the rules R1 to R13 of
[docs/c/README.md](../c/README.md) and the library's own tables in [docs/c/amqp.md](../c/amqp.md).
Each row has one of three verdicts:

- **present**: the C function that maps it, by R1's names, and the test that proves it;
- **refused**: deliberately not mapped, with the rule or reason that refuses it;
- **absent**: not mapped, with why and what the caller does instead.

There is no "partial": a type with some methods mapped has one row per method. Features:
`weida-amqp` is built with `tls` (it has no `blocking` facade).

The tests named below are the unit tests of `crates/amqp/weida-amqp-c/src/` (`module::tests::name`,
the unit tier), the integration tests of `crates/amqp/weida-amqp-c/tests/io/abi.rs` (`abi::name`,
the integration tier, against the fe2o3 loopback peer of `tests/io/peer.rs`) and the C program
`crates/amqp/weida-amqp-c/tests/c/smoke.c` (`smoke.c`, run by `smoke.sh`). A getter and its setter
of an options or terminus builder are one row, proved by the round-trip test named.

## 2. Connecting

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `Connection::connect` | `weida_amqp_connection_connect` (op), options without TLS terms | present; `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it`, `abi::a_refused_connection_is_a_transport_failure_with_the_os_code`, `smoke.c` |
| `Connection::connect_tls` | the same function, with TLS terms and a TLS mode on the options | present; `abi::a_connection_over_tls_serves_a_message` (and the untrusted certificate), `abi::what_cannot_be_configured_is_refused_where_it_is_configured` (a mode without terms) |
| `Connection::establish` | — | refused: it takes a `Wire` over a stream the caller built, which a C caller has no type for (the `Wire` row); `connect` runs the same sequence |
| `Connection::begin` | `weida_amqp_connection_begin` (op; NULL options are `SessionOptions::default`) | present; `abi::the_connection_and_the_session_report_what_the_peer_said`, `smoke.c` |
| `Connection::remote` | `weida_amqp_connection_remote` (a read-only `weida_amqp_remote_open`) | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `Connection::options` | `weida_amqp_connection_get_options` (a copy, without TLS terms) | present; `abi::the_connection_and_the_session_report_what_the_peer_said` (`get_` because `weida_amqp_connection_options` is the handle type) |
| `Connection::exec` | — | refused: the Rust reactor handle; the context is the C caller's reactor |
| `Connection::state` | `weida_amqp_connection_state` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `Connection::closed` | `weida_amqp_connection_closed` (op yielding the state) | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `Connection::close`, `close_with` | `weida_amqp_connection_close` (op; NULL `condition` is `close`) | present; `abi::the_connection_and_the_session_report_what_the_peer_said`, `smoke.c` |
| `Clone`, `Drop for Connection` | `weida_amqp_connection_drop` (the handle is a shared reference) | present; R1, R13 |
| `RemoteOpen` fields, `offers`, `outgoing_frame_size` | `weida_amqp_remote_open_*` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` (`container_id`, `outgoing_frame_size`); the rest read the same value |
| `State` (four variants), `is_usable`, `refusal` | `weida_amqp_state_kind`, `_is_usable`, `_condition`, `_failure`, `_refusal` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `OUTGOING_QUEUE`, `MIN_KEEPALIVE` | `WEIDA_AMQP_OUTGOING_QUEUE`, `_MIN_KEEPALIVE_MS` | present; `values::tests::the_bounds_are_the_rust_constants` |

## 3. Options

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `ConnectionOptions::new`, its 14 fields | `weida_amqp_connection_options_new` and one setter and getter per field (`tls` is `_tls_mode`; `idle_time_out` and the three timeouts are `_ms`; `max_resolved_addresses` is a count) | present; `options::tests::connection_options_land_on_their_fields_and_read_back` |
| `ConnectionOptions::advertised_idle_time_out`, `max_sessions`, `validate` | `weida_amqp_connection_options_advertised_idle_time_out_ms`, `_max_sessions`, `_validate` | present; `options::tests::connection_options_land_on_their_fields_and_read_back`, `abi::what_cannot_be_configured_is_refused_where_it_is_configured` |
| `Sasl` (`None`, `Anonymous`, `Plain`, `External`), `mechanism`, the redacting `Debug` | `_set_sasl_none`, `_anonymous`, `_plain`, `_external`, `_sasl_mechanism`, `_sasl_username`, `_sasl_authzid` | present; `options::tests::connection_options_land_on_their_fields_and_read_back`; the password has no getter, which is `Debug`'s rule |
| `TlsMode` | `WEIDA_AMQP_TLS_MODE_*` | present; `values::tests::terminus_constants_are_their_wire_values_or_declaration_order` |
| `DEFAULT_MAX_FRAME_SIZE`, `DEFAULT_IDLE_TIME_OUT`, `DEFAULT_CHANNEL_MAX`, `DEFAULT_HANDSHAKE_TIMEOUT`, `DEFAULT_CLOSE_BUDGET`, `DEFAULT_WRITE_TIMEOUT`, `DEFAULT_MAX_RESOLVED_ADDRESSES`, `MAX_TIMEOUT`, `PORT`, `SECURE_PORT` | `WEIDA_AMQP_DEFAULT_*`, `_MAX_TIMEOUT_MS`, `_PORT`, `_SECURE_PORT` | present; `values::tests::the_bounds_are_the_rust_constants` |
| `SessionOptions::default`, its 5 fields | `weida_amqp_session_options_new` and a setter and getter per field | present; `options::tests::session_options_default_to_the_rust_defaults` |
| `DEFAULT_HANDLE_MAX`, `window::DEFAULT_WINDOW` | `WEIDA_AMQP_DEFAULT_HANDLE_MAX`, `_DEFAULT_WINDOW` | present; `values::tests::the_bounds_are_the_rust_constants` |
| `LinkOptions::sender`, `receiver` | `weida_amqp_link_options_sender`, `_receiver` (NULL is the Rust default terminus) | present; `options::tests::link_options_give_the_other_end_the_rust_default_terminus`, `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it`, `smoke.c` |
| `LinkOptions` fields (10), `validate` | a setter and getter per field (`source` and `target` copy a handle, NULL removes), `_validate` | present; `options::tests::link_options_give_the_other_end_the_rust_default_terminus`, `abi::what_cannot_be_configured_is_refused_where_it_is_configured` |
| `DEFAULT_MAX_MESSAGE_SIZE` | `WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE` | present; `values::tests::the_bounds_are_the_rust_constants` |
| `TerminusDurability` (`code`, `from_code`), `TerminusExpiryPolicy` (`symbol`, `from_symbol`), `DistributionMode` (`symbol`, `from_symbol`) | `WEIDA_AMQP_DURABILITY_*`, `_EXPIRY_POLICY_*`, `_DISTRIBUTION_MODE_*`; the conversions are the setters' and getters' | present; `values::tests::terminus_constants_are_their_wire_values_or_declaration_order` |
| `Source` (11 fields), `at`, `dynamic`, `to_value`, `from_value`, `DESCRIPTOR`, `SYMBOLIC` | `weida_amqp_source_*`: `_new`, `_at`, `_new_dynamic`, a setter and getter per field, `_encode`, `_decode`, `WEIDA_AMQP_SOURCE_DESCRIPTOR` (the symbolic name is the descriptor's twin on the wire) | present; `terminus::tests::a_source_lands_on_its_fields_and_survives_its_encoding`, `abi::a_link_reports_what_the_peer_created_and_detaches` (remote) |
| `Target` (7 fields), `at`, `anonymous`, `to_value`, `from_value`, `DESCRIPTOR`, `SYMBOLIC` | `weida_amqp_target_*`, `_anonymous`, `WEIDA_AMQP_TARGET_DESCRIPTOR` | present; `terminus::tests::a_target_is_anonymous_without_an_address_and_dynamic_on_request`, `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `OwnedValue` (`new`, `try_from_bytes`, `value`, `as_bytes`) | — as a type; its fields cross as encoded bytes (`_set_filter(bytes, len)`, `_filter(&len)`, the same for dynamic node properties, default outcome, annotations) | refused as a handle: the canonical encoding is the value, and `try_from_bytes` is the validation every encoded setter runs (`-WEIDA_AMQP_EDECODE`); `terminus::tests::a_source_lands_on_its_fields_and_survives_its_encoding` |

## 4. Sessions

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `Session::attach` | `weida_amqp_session_attach` (op yielding a link) | present; `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it`, `smoke.c` |
| `Session::outgoing_channel`, `incoming_channel` | `weida_amqp_session_outgoing_channel`, `_incoming_channel` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `Session::state`, `SessionState` (five variants, `is_usable`, `is_discarding`) | `weida_amqp_session_get_state` and `weida_amqp_session_state_*` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `Session::windows`, `Windows` fields, `seen_remote_begin`, `wire_next_incoming_id`, `may_send` | `weida_amqp_session_windows`, `weida_amqp_windows_*` | present; `abi::the_connection_and_the_session_report_what_the_peer_said`, `window::tests::a_fresh_endpoint_may_send_nothing_and_has_no_next_incoming_id_to_say` |
| `Session::may_send` | `weida_amqp_session_may_send` | present; `abi::the_connection_and_the_session_report_what_the_peer_said` (reads the same state) |
| `Session::next_event`, `SessionEvent::Ended` | `weida_amqp_session_next_event` (try), `_events_fd`, `weida_amqp_session_event_*` | present; `abi::the_connection_and_the_session_report_what_the_peer_said`, `held::tests::a_take_that_gave_up_resumes_and_loses_nothing` |
| `Session::flow` | `weida_amqp_session_flow` (op) | present; `abi::a_stop_leaves_no_credit_and_the_session_flow_and_window_replenish_succeed` |
| `Session::end`, `end_with` | `weida_amqp_session_end` (op; NULL `condition` is `end`) | present; `abi::the_connection_and_the_session_report_what_the_peer_said` |
| `UNMAPPED_CHANNEL_CONDITION` | `weida_amqp_unmapped_channel_condition` (static string) | present; `session::tests::the_unmapped_channel_condition_is_the_rust_constant` |
| `window::{RemoteFlow, serial_gt, serial_distance}`, `Windows::new`, `apply_begin`, `apply_flow`, `record_sent`, `reserve`, `record_received`, `replenish_incoming` | — | refused: not a user API; they are the session's flow state machine, driven by the connection's driver |

## 5. Links

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `Link::name`, `role`, `output_handle`, `input_handle` | `weida_amqp_link_name`, `_role`, `_output_handle`, `_input_handle` | present; `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Link::state`, `LinkState` (four variants, `is_usable`) | `weida_amqp_link_get_state`, `weida_amqp_link_state_*` | present; `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Link::negotiated`, `Negotiated` | `weida_amqp_link_negotiated`, `weida_amqp_negotiated_*` | present; `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Link::remote_source`, `remote_target` | `weida_amqp_link_remote_source`, `_remote_target` | present; the same value as `Negotiated`'s, `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Link::next_event`, `LinkEvent` (four variants) | `weida_amqp_link_next_event` (try), `_events_fd`, `weida_amqp_link_event_*` | present; `abi::a_take_in_flight_does_not_keep_the_link_from_its_grant`, `abi::the_events_descriptor_wakes_a_poll_for_a_delivery`, `abi::a_drain_ends_with_the_credit_at_zero`, `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Link::next_delivery` | `weida_amqp_link_next_delivery` (try) | present; `abi::a_receiver_reads_what_a_peer_sends_and_settles_it`, `smoke.c` |
| `Link::credit`, `Credit` readers (`role`, `delivery_count`, `link_credit`, `available`, `drain`, `delivery_limit`, `may_send`) | `weida_amqp_link_credit`, `weida_amqp_credit_*` | present; `credit::tests::a_credit_snapshot_reads_back_the_rust_values`, `abi::a_drain_ends_with_the_credit_at_zero` |
| `Link::may_send` | `weida_amqp_link_may_send` | present; `abi::encoded_sections_are_sent_as_they_are_and_a_sender_may_send_once_credit_arrives` |
| `Link::grant_credit`, `drain`, `stop`, `replenish_session_window` | `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` (ops) | present; `abi::a_receiver_reads_what_a_peer_sends_and_settles_it` (`grant_credit`), `abi::a_drain_ends_with_the_credit_at_zero` (`drain`), `abi::a_stop_leaves_no_credit_and_the_session_flow_and_window_replenish_succeed` (`stop`, `replenish_session_window`) |
| `Link::unsettled`, `Pending` | `weida_amqp_link_unsettled`, `weida_amqp_unsettled_*`, `weida_amqp_pending_*` | present; `settlement::tests::an_unsettled_list_hands_out_its_deliveries_by_index`, `abi::a_receiver_reads_what_a_peer_sends_and_settles_it` |
| `Link::accept` | `weida_amqp_link_accept` (op) | present; `abi::a_receiver_reads_what_a_peer_sends_and_settles_it`, `smoke.c` |
| `Link::reject`, `release`, `modify`, `settle` | `weida_amqp_link_reject`, `_release`, `_modify`, `_settle` (ops) | present; `abi::a_receiver_answers_every_kind_of_outcome_and_the_peer_sees_each` |
| `Link::settled` | `weida_amqp_link_settled` (op yielding an outcome) | present; `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it`, `abi::every_outcome_a_peer_gives_comes_back_as_its_kind_with_its_fields`, `smoke.c` |
| `Link::send` | `weida_amqp_link_send` (op yielding a `weida_amqp_sent`) | present; `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it`, `smoke.c` |
| `Link::send_payload` | `weida_amqp_link_send_payload` (op) | present; `abi::encoded_sections_are_sent_as_they_are_and_a_sender_may_send_once_credit_arrives` |
| `Link::detach`, `detach_with` | `weida_amqp_link_detach` (op; `closed` and an optional condition) | present; `abi::a_link_reports_what_the_peer_created_and_detaches` |
| `Debug`, `Drop for Link` | `weida_amqp_link_drop` | present (drop); R1; no formatting at the ABI |
| `LinkEvent::Outcome`, `Outcome` (four variants, `of`, `to_state`, `name`, `increments_delivery_count`, `may_be_redelivered`) | `weida_amqp_outcome_*` and `weida_amqp_link_event_outcome`; `of` and `to_state` convert the codec's `DeliveryState`, which the ABI does not expose | present, except `of`/`to_state`, refused (codec type); `settlement::tests::an_outcome_has_the_fields_of_its_kind_only`, `abi::every_outcome_a_peer_gives_comes_back_as_its_kind_with_its_fields` |
| `Settlement` | `WEIDA_AMQP_SETTLEMENT_*` constants only | refused: it is what the driver's unsettled map answers when it applies a peer's `disposition`; no public function returns one |
| `settlement::Unsettled` (`new`, `for_sender`, `len`, `is_empty`, `has_room`, `capacity`, `insert`, `get`, `pending`, `ids_in`, `record_ours`, `settle_here`, `finish_here`, `take_final`, `record_theirs`), `MAX_TAG` | — | refused: not a user API; the link's unsettled map, reached through `weida_amqp_link_unsettled` |
| `DEFAULT_MAX_UNSETTLED`, `MAX_QUEUED_REPORTS`, `DEFAULT_MAX_MESSAGE_SIZE` | `WEIDA_AMQP_DEFAULT_MAX_UNSETTLED`, `_MAX_QUEUED_REPORTS` | present; `values::tests::the_bounds_are_the_rust_constants` |
| `Credit::sender`, `receiver`, `wire_delivery_count`, `seen_sender_attach`, `apply_grant`, `record_sent`, `set_available`, `consume_for_drain`, `grant`, `set_drain`, `record_received`, `apply_sender_state` | — | refused: not a user API; the link's credit state machine |

## 6. Messages

| `weida-amqp` (and the codec's) | C ABI | Verdict |
| --- | --- | --- |
| `Delivery` fields (`delivery_id`, `delivery_tag`, `message_format`, `settled`, `handle`), `payload`, `len`, `is_empty` | `weida_amqp_delivery_id`, `_tag`, `_message_format`, `_settled`, `_handle`, `_payload` (its length is the count) | present; `abi::a_receiver_reads_what_a_peer_sends_and_settles_it`, `abi::a_take_in_flight_does_not_keep_the_link_from_its_grant` |
| `Delivery::message`, `decoded` | `weida_amqp_delivery_message` (with the bare message's offset, length and the octets used) | present; `abi::a_receiver_reads_what_a_peer_sends_and_settles_it`, `smoke.c` |
| `Sent` | `weida_amqp_sent_*` | present; `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it` |
| `Message` (`header`, `delivery_annotations`, `message_annotations`, `properties`, `application_properties`, `body`, `footer`), `Message::data`, `value`, `encode`, `decode` | `weida_amqp_message_*` (`_new_data`, `_new_value`, `_encode`, `_decode`; the setters and getters per section) | present; `message::tests::every_section_survives_encode_and_decode`, `message::tests::a_value_body_and_a_sequence_body_cross_as_encoded_bytes`, `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it` |
| `Header` (5 fields) | `weida_amqp_message_set_durable`, `_priority`, `_ttl_ms`, `_first_acquirer`, `_delivery_count` and getters | present; `message::tests::every_section_survives_encode_and_decode` |
| `Properties` (13 fields), `MessageId` (four types) | `weida_amqp_message_set_<field>`, `_clear_`, getters; `_<id>_ulong`, `_uuid`, `_binary`, `_string`, `_kind` | present; `message::tests::every_section_survives_encode_and_decode` (strings, `user_id`, a UUID and a ulong id, a negative timestamp, `group_sequence`); the remaining strings and the two other id types share its code, `abi::a_message_goes_out_with_its_sections_and_the_peer_accepts_it` (a string id) |
| application properties (a map of simple values) | `weida_amqp_message_set_property_*`, `_property_*` by index | present; `message::tests::every_section_survives_encode_and_decode`; a map, list, array or described value is refused: `message::tests::what_the_builder_cannot_hold_is_refused_with_its_reason` (the Rust decoder tolerates them, the builder does not write them) |
| annotations and `footer` (maps of any value) | `_set_delivery_annotations`, `_message_annotations`, `_footer` take an encoded map | present; `message::tests::every_section_survives_encode_and_decode`; a non-map is refused: `message::tests::what_the_builder_cannot_hold_is_refused_with_its_reason` |
| `Body` (`Empty`, `Data`, `Sequence`, `Value`) | `_set_body_data`, `_add_body_data`, `_set_body_value`, `_add_body_sequence`, `_clear_body`, `_body_*` | present; `message::tests::a_value_body_and_a_sequence_body_cross_as_encoded_bytes`, `message::tests::every_section_survives_encode_and_decode` (two data sections) |
| `Decoded::bare`, `used` | the three optional outputs of `_decode` and `weida_amqp_delivery_message` | present; `message::tests::every_section_survives_encode_and_decode` |
| `Value`, `Described`, `Descriptor`, `Array`, `ElementKind`, `Limits`, `Fields`, the encoder and decoder | — | absent: the codec's value tree is not mirrored; a caller encodes and decodes the values it needs itself, and the library carries the bytes. `WEIDA_AMQP_VALUE_*` names the kind of a value it reads |
| `DeliveryState` (including `received`), `Performative`, `Frame*`, `ProtocolHeader`, `SaslFrame`, `Role::opposite` and the other codec items not named above | — | refused: wire-level codec items, not a user API of `weida-amqp` |

## 7. Errors

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `Error` (17 variants) | `WEIDA_AMQP_E*` 1 to 17, one per variant in declaration order | present; `error::tests::every_variant_has_its_own_code_below_the_abi_codes` |
| the variants' fields (OS error, SASL code, condition, step) | `weida_amqp_last_error_os_code`, `_reason`, `_condition` | present; `error::tests::a_failure_records_its_reason_condition_and_os_code`, `abi::a_refused_connection_is_a_transport_failure_with_the_os_code` |
| `Condition` (`new`, `described`, `condition`, `description`, `Display`) | `weida_amqp_condition_new`, `_name`, `_description`, `_has_description`; a function takes a name and a description | present; `condition::tests::a_condition_reads_back_its_name_and_description`, `condition::tests::two_strings_make_the_condition_a_function_takes` |
| `Condition::from_codec`, `as_codec` | — | refused: they convert the codec's borrowed `AmqpError` |
| `Error::wire_condition` | — | refused: the condition this client puts on the wire for an error it detected; the driver's internals |
| `Result`, the `From` impls | — | refused: Rust conveniences |
| the 28 condition constants of the codec | the list in [docs/c/amqp.md](../c/amqp.md), as strings | absent as C constants: the conditions are symbols a peer may extend; a string `#define` does not survive the cffi declarations |

## 8. Transport and the rest

| `weida-amqp` | C ABI | Verdict |
| --- | --- | --- |
| `transport::{Stream, Wire, FrameReader, FrameWriter, connect, upgrade_tls}` and their methods, `READ_CHUNK`, `OUTBOX_HIGH_WATER` | — | refused: not a user API; the connection's transport. `Stream::peer_addr` and `is_encrypted` have no counterpart: the connection hides its stream |
| `sasl::MAX_ROUNDS` | `WEIDA_AMQP_SASL_MAX_ROUNDS` | present; `values::tests::the_bounds_are_the_rust_constants` |
| `SaslCode` | `WEIDA_AMQP_SASL_CODE_*`, the reason of `WEIDA_AMQP_ESASL` | present; `values::tests::codec_constants_are_the_wire_values`, `error::tests::a_failure_records_its_reason_condition_and_os_code` |
| `ProtocolId`, `Version` of the errors | — | refused: they appear in `Display` text only |
| the TLS configuration (`tokio_rustls::rustls::ClientConfig`) | `weida_amqp_tls_client_*` through the core's builder | present; `tls::tests::*`, `abi::a_connection_over_tls_serves_a_message` |
| the library has no listener | — | absent from the Rust crate too |
| Part 4 transactions, link resumption, filter interpretation, SASL beyond three mechanisms, WebSocket | — | absent from the Rust crate ([amqp.md](amqp.md) §7, §6) |

Not expressible at the ABI, and why: the types that borrow from a buffer (`Message<'a>`,
`Value<'a>`, `Properties<'a>`) become owned handles and encoded bytes; closures and generics there
are none; the one `&mut self` receive pattern (`Link::next_event`, `Link::settled`,
`Session::next_event`) is mapped through the shared home of `src/held.rs` (see "Decisions" in
[docs/c/amqp.md](../c/amqp.md)). Nothing of the library's user API is without a C counterpart
except as listed above.
