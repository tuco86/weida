# weida-nats's C ABI (`libweida_nats`, against the Rust API of `crates/nats/weida-nats`) — feature parity

## 1. What a row means

The reference is the **Rust API of `weida-nats`**: every item `crates/nats/weida-nats/src/lib.rs`
exports (the crate's behaviour against the protocol is [nats.md](nats.md)). The C ABI is
`crates/nats/weida-nats-c`, with the rules R1 to R13 of [docs/c/README.md](../c/README.md) and the
library's own tables in [docs/c/nats.md](../c/nats.md). Each row has one of three verdicts:

- **present**: the C function that maps it, by R1's names, and the test that proves it;
- **refused**: deliberately not mapped, with the rule or reason that refuses it;
- **absent**: not mapped, with why and what the caller does instead.

There is no "partial": a type with some methods mapped has one row per method. Features:
`weida-nats` is built with `tls`; the crate has no blocking facade, and no JetStream, reconnect or
WebSocket to map (nats.md §8).

The tests named below are the unit tests of `crates/nats/weida-nats-c/src/` (`module::tests::name`,
the unit tier), the integration tests of `crates/nats/weida-nats-c/tests/io/abi.rs` (`abi::name`,
the integration tier, against the loopback server of `tests/io/server.rs`) and the C program
`crates/nats/weida-nats-c/tests/c/smoke.c` (`smoke.c`, run by `smoke.sh`).

## 2. Context and connecting

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `Exec` as the argument of `Connection::connect` | `weida_nats_context` made by `weida_nats_context_owned` | present; `context::tests::a_context_needs_a_worker_and_an_out_parameter`, `abi::the_reactor_outlives_the_context_handle_while_a_connection_is_in_use`, `smoke.c` |
| `Exec::current` | — | refused: a C caller has no Tokio runtime to borrow; the ABI owns its reactor (R13) |
| `Connection::connect` | `weida_nats_connection_connect` (op) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::a_token_is_checked_by_the_server_and_missing_credentials_by_the_client`, `abi::a_connect_to_a_port_nobody_listens_on_fails_with_the_transport`, `connection::tests::options_the_library_refuses_fail_the_op`, `smoke.c` |
| `Connection::connect_tls` | `weida_nats_connection_connect_tls` (op; the `rustls::ClientConfig` is a `weida_nats_tls_client` built by the op) | present; `abi::a_connection_over_tls_serves_a_subscription_and_an_untrusted_server_is_refused` |
| the `Signer` inside `Credentials::Jwt` and `Credentials::Nkey` | `weida_nats_nonce_queue` and `weida_nats_nonce_request`, the `nonce` argument of the connect functions (decision 10 of 0045; [docs/c/nats.md](../c/nats.md#the-nonce-queue)) | present; `nonce::tests::a_nonce_is_answered_by_the_applications_signature`, `nonce::tests::a_refused_request_is_the_signers_error`, `nonce::tests::a_request_nobody_answers_is_refused_when_its_bound_expires`, `abi::the_nonce_queue_signs_for_an_nkey_while_the_connect_runs`, `smoke.c` |
| `TlsChoice` (the connect's TLS decision) | — | refused: internal to `connection.rs`, not a user API |

## 3. The connection

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `Connection::publish` | `weida_nats_connection_publish` (op) | present; `abi::a_subscription_that_reached_its_count_ends_and_what_it_held_is_still_read`, `smoke.c` |
| `Connection::publish_with` | `weida_nats_connection_publish_with` (op; the reply subject is NULL for none, the headers a `weida_nats_headers`, NULL for none) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::what_the_server_cannot_take_is_refused_before_the_wire_with_its_bound` (`EHEADERS_UNSUPPORTED`, `EPAYLOAD_TOO_LARGE`), `smoke.c` |
| `Connection::subscribe` | `weida_nats_connection_subscribe` (op; its wait yields a `weida_nats_subscription`) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `smoke.c` |
| `Connection::subscribe_with_queue_group` | `weida_nats_connection_subscribe_with_queue_group` (the same op type) | present; `abi::a_queue_group_gets_one_copy_of_a_publication_and_a_plain_subscription_its_own` |
| `Connection::request` | `weida_nats_connection_request` (op; the window is `window_ms`, mandatory, and not the wait's timeout) | present; `abi::a_request_is_answered_and_its_failures_are_three_different_facts` (a reply, `ENO_RESPONDERS`, `EREQUEST_TIMEOUT`), `smoke.c` |
| `Connection::request_many` | `weida_nats_connection_request_many` (op; its wait yields a `weida_nats_replies`) | present; `abi::a_scatter_gather_request_collects_what_arrives_inside_its_window` (two replies, an empty window, `max_responses` 0) |
| `Connection::flush` | `weida_nats_connection_flush` (op) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `smoke.c` |
| `Connection::close` | `weida_nats_connection_close` (op; idempotent as in Rust) | present; `abi::closing_ends_the_connection_and_closing_again_is_fine`, `smoke.c` |
| `Connection::info` | `weida_nats_connection_info` (a `weida_nats_info` snapshot) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::a_lame_duck_notice_and_the_end_of_a_connection_are_ops` |
| `Connection::refusals` | `weida_nats_connection_refusals` (a `weida_nats_refusals` try handle) | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` |
| `Connection::max_payload` | `weida_nats_connection_max_payload` | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `Connection::headers_supported` | `weida_nats_connection_headers_supported` | present; `abi::what_the_server_cannot_take_is_refused_before_the_wire_with_its_bound`, `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `Connection::is_lame_duck` | `weida_nats_connection_is_lame_duck` | present; `abi::a_lame_duck_notice_and_the_end_of_a_connection_are_ops`, `connection::tests::the_getters_of_no_connection_say_nothing` |
| `Connection::lame_duck_notice` | `weida_nats_connection_lame_duck_notice` (op; its wait yields 1 or 0) | present; `abi::a_lame_duck_notice_and_the_end_of_a_connection_are_ops` |
| `Connection::state` | `weida_nats_connection_state` (a `weida_nats_state` snapshot) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::closing_ends_the_connection_and_closing_again_is_fine` |
| `Connection::closed` | `weida_nats_connection_closed` (op; its wait yields a `weida_nats_state`) | present; `abi::a_lame_duck_notice_and_the_end_of_a_connection_are_ops` |
| `Connection::options`, `Connection::exec` | — | refused: Rust-side plumbing; the options are the caller's own builder, the reactor its context |
| `Clone`, `Debug for Connection` | `weida_nats_connection` is shared by reference count (R5); no formatting at the ABI | refused: R5 and R1 |
| `Drop for Connection` | `weida_nats_connection_drop` | present; R1, every `abi::` test |
| `RemoteInfo` (15 fields) | `weida_nats_info_*` getters (`_server_id`, `_server_name`, `_version`, `_proto`, `_host`, `_port`, `_max_payload`, `_headers`, `_auth_required`, `_tls_required`, `_tls_available`, `_tls_verify`, `_nonce`, `_connect_url_count`, `_connect_url_at`, `_lame_duck`) | present; `info::tests::an_info_reads_back_every_field`, `info::tests::an_info_of_a_bare_server_has_the_rust_defaults_and_no_texts`, `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `RemoteInfo::default`, `Clone`, `PartialEq`, `Debug` | — | refused: Rust trait machinery; a snapshot is read only |
| `State` (`Connected`, `Closed`, `Failed(String)`) | `WEIDA_NATS_STATE_*`, `weida_nats_state_kind`, `_message` | present; `info::tests::a_state_carries_its_kind_and_a_failure_its_text`, `abi::a_lame_duck_notice_and_the_end_of_a_connection_are_ops` |
| `State::is_usable` | `weida_nats_state_kind` equals `WEIDA_NATS_STATE_CONNECTED` | present; `info::tests::a_state_carries_its_kind_and_a_failure_its_text` |
| `Command`, `Handshake`, `Driver`, `Inner` | — | refused: the driver's own state machine, not a user API |

## 4. Subscriptions and refusals

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `Subscription::next` | `weida_nats_subscription_next` (a try under the handle's lock, R3a and R5), `_fd` | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::descriptors_follow_their_handles_in_one_poll_set`, `abi::dropping_a_subscription_ends_a_blocked_next_with_eclosed`, `smoke.c` |
| `Subscription::try_next` | `weida_nats_subscription_next` at timeout 0 | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` (a pattern that does not match), `abi::a_queue_group_gets_one_copy_of_a_publication_and_a_plain_subscription_its_own` |
| `Subscription::unsubscribe` | `weida_nats_subscription_unsubscribe` (a try on the same lock; it cancels a `next` in flight) | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::an_unsubscribe_ends_a_blocked_next_instead_of_waiting_behind_it` |
| `Subscription::unsubscribe_after` | `weida_nats_subscription_unsubscribe_after` (a try) | present; `abi::a_subscription_that_reached_its_count_ends_and_what_it_held_is_still_read` |
| `Subscription::sid`, `subject`, `queue_group` | `weida_nats_subscription_sid`, `_subject`, `_queue_group` | present; `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers`, `abi::a_queue_group_gets_one_copy_of_a_publication_and_a_plain_subscription_its_own` |
| `Subscription::dropped` | `weida_nats_subscription_dropped` (live while no take is in flight, else as of the last take that began or finished: docs/c/nats.md "Decisions") | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` (0). The loopback server cannot overflow a queue; the count's source is the Rust crate's own `subscriptions` tests |
| `Subscription::refusal` | `weida_nats_subscription_refusal` (1 and a `weida_nats_refusal`, or 0 and NULL) | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` |
| `Drop for Subscription` | `weida_nats_subscription_drop` (unsubscribes) | present; `abi::dropping_a_subscription_ends_a_blocked_next_with_eclosed` |
| `Shared`, `Table`, `Entry`, `Delivered`, `DropReason`, `DropReport` | — | refused: the driver's subscription table, not a user API |
| `Refusals::next` | `weida_nats_refusals_next` (a try, R3a and R5), `_fd` | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` |
| `Refusals::try_next` | `weida_nats_refusals_next` at timeout 0 | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` (`EAGAIN` once empty) |
| `Refusals::lost` | `weida_nats_refusals_lost` | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` (0) |
| `Refusal` (`kind`, `subject`, `reason`) | `weida_nats_refusal_kind`, `_subject`, `_reason` | present; `abi::what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals` |
| `RefusalKind` (non-exhaustive) | `WEIDA_NATS_REFUSAL_*`, `WEIDA_NATS_REFUSAL_UNKNOWN` for a later variant | present; `refusal::tests::every_kind_has_its_wire_value` (`InvalidSubject` and `SubscriptionLimit` are the library's own tests: the loopback server provokes `PermissionViolation` only) |

## 5. Messages and headers

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `Message` (5 fields) | `weida_nats_message_subject`, `_sid`, `_reply_to`, `_payload`, `_headers`, read only | present; `message::tests::a_message_reads_back_through_its_getters`, `message::tests::a_message_without_a_reply_or_headers_says_so_and_an_empty_payload_is_not_null`, `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `Message::status`, `is_no_responders`, `NO_RESPONDERS` | `weida_nats_message_status` (-1 for none), `_is_no_responders`, `WEIDA_NATS_NO_RESPONDERS_STATUS` | present; `message::tests::a_no_responder_message_is_a_503_with_no_entries`, `abi::a_request_is_answered_and_its_failures_are_three_different_facts` |
| `Message::subject_str`, `reply_to_str` | — | refused: Rust `&str` conveniences; the getters hand out the exact octets and the caller decodes |
| `Message::queued_len` | — | refused: the connection's byte accounting, `pub(crate)` |
| `OwnedHeaders` (`status`, `description`) | `weida_nats_header_block_status`, `_description` on a received block; `weida_nats_headers_set_status`, `_set_description` on one to publish | present; `message::tests::a_header_block_keeps_order_duplicates_and_case`, `message::tests::a_builder_collects_entries_and_a_status_for_a_publish` |
| `OwnedHeaders::new`, `push` | `weida_nats_headers_new`, `_push` | present; `message::tests::a_builder_collects_entries_and_a_status_for_a_publish`, `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `OwnedHeaders::entries`, `len`, `is_empty` | `weida_nats_header_block_name_at`, `_value_at`, `_len` (`is_empty` is `len == 0`); `weida_nats_headers_len` on a builder | present; `message::tests::a_header_block_keeps_order_duplicates_and_case`, `abi::a_publication_reaches_its_wildcard_subscription_with_its_headers` |
| `OwnedHeaders::get`, `get_ignore_ascii_case` | `weida_nats_header_block_find` (the index of the first entry, with `ignore_case` 0 or not) | present; `message::tests::a_header_block_keeps_order_duplicates_and_case` |
| `OwnedHeaders::from_borrowed`, `as_borrowed` | — | refused: conversions to and from the codec's borrowed `Headers`, which the ABI does not expose |
| `Debug for OwnedHeaders`, the offset representation | — | refused: how the block is stored, not what it is |
| the `Vec<Message>` of `request_many` | `weida_nats_replies` with `_len`, `_at`, `_drop` | present; `message::tests::replies_hand_out_shared_messages_and_refuse_past_the_end`, `abi::a_scatter_gather_request_collects_what_arrives_inside_its_window` |
| `Bytes` (the payload and subject type) | the payload as bytes and a length, shared with the message | refused: a Rust buffer type; the getter points into it for as long as the message lives |

## 6. Options, credentials and TLS

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `ConnectionOptions` (27 fields) | `weida_nats_connection_options` and one setter per field (`credentials` by the forms below) | present; `options::tests::every_setter_lands_on_its_field`, `options::tests::optional_text_and_echo_clear_and_a_bad_string_changes_nothing` |
| `ConnectionOptions::new`, `Default` | `weida_nats_connection_options_new`; NULL options mean the defaults | present; `options::tests::a_new_builder_is_the_rust_librarys_default`, `abi::a_connect_to_a_port_nobody_listens_on_fails_with_the_transport` (NULL options) |
| `ConnectionOptions::validate` | `weida_nats_connection_options_validate`; every connect validates | present; `options::tests::validation_is_the_rust_librarys_and_names_the_rule`, `options::tests::a_zero_timeout_is_refused_by_validation`, `connection::tests::options_the_library_refuses_fail_the_op` |
| `ConnectionOptions::tls_server_name`, `require_tls` | `weida_nats_connection_options_set_tls_server_name`, `_set_require_tls`; the terms' own name wins at `connect_tls` | present; `options::tests::every_setter_lands_on_its_field`, `tls::tests::terms_that_accept_any_certificate_build_and_carry_their_name`, `abi::a_connection_over_tls_serves_a_subscription_and_an_untrusted_server_is_refused` |
| `Credentials::None`, `Token`, `UserPassword` | `weida_nats_connection_options_set_credentials_none`, `_token`, `_user_password` | present; `options::tests::a_credential_form_replaces_the_one_before_it`, `abi::a_token_is_checked_by_the_server_and_missing_credentials_by_the_client` (a token; user and password differ only in the `CONNECT` field) |
| `Credentials::Jwt { jwt, signer }` | `weida_nats_connection_options_set_credentials_jwt(jwt, signed_nonce)`; the signer is the connect's nonce queue | present; `options::tests::the_signing_forms_need_a_queue_and_the_others_refuse_one`, `options::tests::a_credential_form_replaces_the_one_before_it`. The loopback server does not check a JWT: the signed path is the NKey's, and the unsigned one has no signer to prove |
| `Credentials::Nkey(Signer)` | `weida_nats_connection_options_set_credentials_nkey`; the signer is the connect's nonce queue | present; `abi::the_nonce_queue_signs_for_an_nkey_while_the_connect_runs`, `smoke.c` |
| `Credentials::is_some`, `name` | `weida_nats_connection_options_credentials_kind` and the `WEIDA_NATS_CREDENTIALS_*` constants | present; `options::tests::a_credential_form_replaces_the_one_before_it` |
| `Signer::new`, `sign`, `SignNonce` | the nonce queue: the application's closure is the one that answers requests | present; see §2 |
| `NonceSignature` (`signature`, `public_key`) | `weida_nats_nonce_request_answer(r, signature, public_key)` | present; `abi::the_nonce_queue_signs_for_an_nkey_while_the_connect_runs` (an answer without a public key fails the NKey connect) |
| `Debug for Credentials`, `Signer`, `NonceSignature` (secrets redacted) | — | refused: no formatting at the ABI; no credential is readable back from a handle, and none appears in an error text |
| `options::PORT` | `WEIDA_NATS_PORT` (asserted equal at compile time) | present; `values::tests::the_default_numbers_are_the_ones_the_options_start_at` |
| `options::INBOX_PREFIX`, `LANG` | — | absent: string constants, which cbindgen cannot emit; the prefix is the default of `_set_inbox_prefix`, and `lang` is the library's own |
| `options::DEFAULT_*` (16 numbers) and `MAX_REFUSAL_QUEUE` | `WEIDA_NATS_DEFAULT_*` and `WEIDA_NATS_MAX_REFUSAL_QUEUE` (asserted equal at compile time) | present; `values::tests::the_default_numbers_are_the_ones_the_options_start_at` |
| the rustls `ClientConfig` (anchors, identity) | `weida_nats_tls_client` and its setters (the core's builder, copied by the connect) | present; `tls::tests::terms_without_an_anchor_refuse_when_they_are_built`, `tls::tests::material_that_is_not_pem_and_enums_out_of_range_are_refused`, `abi::a_connection_over_tls_serves_a_subscription_and_an_untrusted_server_is_refused` |

## 7. Subjects, errors and the machinery

| `weida-nats` | C ABI | Verdict |
| --- | --- | --- |
| `subject::matches` | `weida_nats_subject_matches` | present; `subject::tests::the_matcher_is_the_references_with_its_wildcards` |
| `subject::check_publish_subject`, `check_subscribe_subject`, `check_queue_group` | `weida_nats_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | present; `subject::tests::a_broken_grammar_names_its_rule` |
| `subject::SEPARATOR`, `MATCH_ONE`, `MATCH_MANY` | `WEIDA_NATS_SUBJECT_SEPARATOR`, `_MATCH_ONE`, `_MATCH_MANY` (asserted equal at compile time) | present |
| `Error` (25 variants) | `WEIDA_NATS_E*` 1 to 25, the thread-local record | present; `error::tests::every_variant_has_its_own_code_below_the_abi_codes` |
| `Error`'s payloads (`Io`'s `io::Error`, `Server`'s sentence, `HandshakeTimeout`'s step, `InvalidSubject`'s rule, the bounds of `PayloadTooLarge`, `ControlLineTooLong` and the two table errors) | the OS code, the condition, the max, and the text of `Display` | present; `error::tests::a_failure_records_its_condition_bound_and_os_code`, `abi::a_connect_to_a_port_nobody_listens_on_fails_with_the_transport`, `abi::a_token_is_checked_by_the_server_and_missing_credentials_by_the_client`, `abi::what_the_server_cannot_take_is_refused_before_the_wire_with_its_bound`. The codec's `DecodeError` and `EncodeError` values are not exposed, their text is |
| `Error::Runtime(weida_core::Error)` | `WEIDA_NATS_ERUNTIME`, the text of the inner error | present; `context::tests::a_context_needs_a_worker_and_an_out_parameter`; the inner value is not exposed |
| `Result`, the `From` conversions, `std::error::Error` | — | refused: Rust type machinery; every fallible function returns a status |
| `transport::Incoming`, `Stream`, `connect`, `upgrade_tls`, `Wire`, `OpReader`, `OpWriter` and their methods | — | refused: the byte stream, the one way TLS gets under it and the operation reader are the library's own transport, not a user API |
| `Stream::is_encrypted`, `Stream::peer_addr` | — | absent: the stream is the connection's own and `Connection` has no accessor for it in Rust either (unlike `weida-mqtt`'s `Client::is_encrypted`); a caller knows from the connect function it used whether the connection is encrypted |
| `weida_nats_version`, `weida_nats_strerror`, `weida_nats_poll`, `weida_nats_last_error_*` | the machinery every C library exports under its prefix (R9, R11) | present; `machinery::tests::the_abi_codes_are_the_cores`, `machinery::tests::the_item_is_the_cores_item`, `machinery::tests::the_version_is_the_workspace_version`, `abi::descriptors_follow_their_handles_in_one_poll_set` |
| `request` (the inbox, `Pending`, `outcome`), `queue` (`Budget`, `Queued`), `report` (`ReportLog`) | — | refused: the library's own bookkeeping, `pub(crate)` or private |

## 8. What the C ABI cannot express

Nothing a user needs is out of reach. What is refused is Rust-side machinery (`Result`, `Bytes`, the
codec's borrowed `Headers`, the transport types, the driver's tables), the ambient-runtime
constructor and the string conveniences. Two limits are worth naming: **a subject, reply subject or
queue group that is not UTF-8 cannot be sent** through the ABI (R7's string rule; a received one reads
back as the exact octets), and `Subscription::dropped` and `refusal` and `Refusals::lost` are exact
only while no take of the same handle is in flight (the Rust accessors read the receiver the take
holds; docs/c/nats.md, "Decisions this mapping took"). The first would need a bytes-and-length
variant of each subject argument, the second a `poll_next` on the Rust `Subscription`.
