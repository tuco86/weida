# weida-zmq's C ABI (`libweida_zmq`, against the Rust API of `crates/zmq/weida-zmq`) — feature parity

## 1. What a row means

The reference is the **Rust API of `weida-zmq`**: every item `crates/zmq/weida-zmq/src/lib.rs`
exports and every public item of its modules (the crate's behaviour against libzmq is
[zmq.md](zmq.md)). The C ABI is `crates/zmq/weida-zmq-c`, with the rules R1 to R13 of
[docs/c/README.md](../c/README.md) and the library's own tables in [docs/c/zmq.md](../c/zmq.md). Each
row has one of three verdicts:

- **present**: the C function that maps it, by R1's names, and the test that proves it;
- **refused**: deliberately not mapped, with the rule or reason that refuses it;
- **absent**: not mapped, with why and what the caller does instead.

There is no "partial": a type with some methods mapped has one row per method. Features:
`weida-zmq` is built with neither `blocking` (R3 and R4 replace the facade) nor `libzmq-interop`
(a test-only link to the system libzmq).

The tests named below are the unit tests of `crates/zmq/weida-zmq-c/src/` (`module::tests::name`,
the unit tier), the integration tests of `crates/zmq/weida-zmq-c/tests/io/abi.rs` (`abi::name`, the
integration tier, between the library's own sockets over loopback and against the `zeromq` crate)
and the C program `crates/zmq/weida-zmq-c/tests/c/smoke.c` (`smoke.c`, run by `smoke.sh`). Where a
row says **a socket type** the same function exists for every type that has the method, written out
once per type because cbindgen sees no macro output; its unit test is the module's
`<type>_*` test (`reqrep::tests::req_socket_*`, `dealerrouter::tests::dealer_socket_*`, ...), and
its integration test the one named. The ten halves are covered by `abi::a_split_pair_receives_on_one_thread_while_sending_on_another`
and the split tests of the module of the socket they come from.

## 2. Context (`context`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Context::owned` | `weida_zmq_context_owned` (the config's `worker_threads` sizes the reactor) | present; `context::tests::the_defaults_are_the_rust_librarys_and_every_setter_lands`, `context::tests::a_context_needs_a_socket_a_worker_and_an_out_parameter`, `smoke.c` |
| `Context::new`, `Context::with_handle` | — | refused: a C caller has no Tokio runtime to borrow or hand over; the ABI owns its reactor (R13) |
| `Context::config` | `weida_zmq_context_max_sockets`, `_worker_threads`, `_close_budget_ms` | present; `context::tests::the_defaults_are_the_rust_librarys_and_every_setter_lands` |
| `Context::exec`, `Context::inproc` | — | refused: the binding's own seam and the `inproc` namespace object, which the sockets use and the ABI does not hand out; `Arc<Inproc>` is no value of C |
| `Context::socket_count`, `Context::is_terminated` | `weida_zmq_context_socket_count`, `_is_terminated` | present; `abi::a_context_that_shuts_down_reports_the_sockets_still_open`, `abi::a_socket_ceiling_and_a_terminated_context_refuse_new_sockets` |
| `Context::open_socket`, `SocketSlot`, `SocketId` (`SocketId::get`, `Display`) | — | refused: the accounting every socket type does itself; a slot is released when the Rust socket is dropped |
| `Context::shutdown` | `weida_zmq_context_shutdown` (consumes, R6; an op) | present; `abi::an_empty_context_shuts_down_clean`, `abi::a_context_that_shuts_down_reports_the_sockets_still_open`, `context::tests::shutdown_without_a_context_or_an_out_parameter_is_refused` |
| `Context: Clone` | `weida_zmq_context_clone` | present (an addition for bindings whose context object outlives a shutdown): `context::tests::a_clone_is_the_same_context_and_survives_the_shutdown_of_another` |
| `Terminated`, `Terminated::outstanding` | the shutdown op's wait writes the number | present; `abi::a_context_that_shuts_down_reports_the_sockets_still_open` |
| `ContextConfig` (`max_sockets`, `worker_threads`, `close_budget`, `Default`) | `weida_zmq_context_config` with `_new`, `_set_max_sockets`, `_set_worker_threads`, `_set_close_budget_ms` | present; `context::tests::the_defaults_are_the_rust_librarys_and_every_setter_lands` |
| `DEFAULT_MAX_SOCKETS`, `DEFAULT_CLOSE_BUDGET` | `WEIDA_ZMQ_DEFAULT_MAX_SOCKETS`, `_DEFAULT_CLOSE_BUDGET_MS` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 3. Errors (`error`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Error` (19 variants) | `WEIDA_ZMQ_E*`: `EAGAIN` is the ABI's 100, `EINVAL` is `_EINVALID_VALUE`, `EINTR` is `_EINTERRUPTED`, the others by name from 1 | present; `error::tests::every_variant_has_its_own_code_and_a_description`, `error::tests::the_libraries_would_block_is_the_abis_and_the_look_alikes_are_not`, `abi::a_request_out_of_turn_is_efsm_with_its_errno_name` |
| `Error::errno` | `weida_zmq_last_error_errno` (the record's condition) | present; `error::tests::a_failure_records_the_errno_name_as_its_condition`, `abi::the_errno_name_tells_the_librarys_eagain_from_a_wait_that_gave_up` |
| `Error::cause`, `Display`, `Cause` | `weida_zmq_last_error_message` (the `Display` text) | present; `error::tests::a_failure_records_the_errno_name_as_its_condition` |
| `Result` | the `int` return (R2) | refused: a Rust alias |
| `From<weida_core::Error>`, `From<std::io::Error>` | — | refused: the boundary conversions the library makes itself; the core's machinery uses `From<io::Error>` for its own OS failures (`error::tests::an_os_failure_of_the_machinery_is_the_librarys_own_mapping`) |

## 4. Messages (`message`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Multipart::new` | `weida_zmq_message_new` and `_add_frame` (a message of no frames is `-WEIDA_ZMQ_EINVALID_VALUE` where it is sent) | present; `message::tests::a_message_of_no_frames_does_not_exist_and_null_is_refused` |
| `Multipart::single`, `Message::empty` | `weida_zmq_message_single` (NULL with a length of 0 is the empty frame) | present; `message::tests::a_single_frame_message_copies_its_bytes` |
| `Multipart::push` | `weida_zmq_message_add_frame` | present; `message::tests::frames_arrive_as_built_with_their_bytes_and_none_past_the_end` |
| `Multipart::frames`, `len`, `is_empty`, `into_frames`; `Message::as_slice`, `len`, `is_empty`, `as_bytes`, `into_bytes`, `into_inner` | `weida_zmq_message_len`, `_frame_data` (bytes and length) | present; `message::tests::frames_arrive_as_built_with_their_bytes_and_none_past_the_end`; `is_empty` of a message is always false and the ABI has no frame handle, so a frame's `len`, `is_empty` and bytes are `_frame_data`'s one answer; the `Bytes` accessors are the Rust representation |
| `Multipart::total_bytes` | `weida_zmq_message_total_bytes` | present; `message::tests::frames_arrive_as_built_with_their_bytes_and_none_past_the_end` |
| `Multipart::encoded_len`, `encode`, `encode_into`, `decode`, `Decoded`, `MessageLimits` (and `MessageLimits::new`, `Default`) | — | refused: the ZMTP framing of a whole message into one buffer and back, which the connection does and the C caller has as frames; `SocketOptions::message_limits` is mapped (`weida_zmq_socket_options_message_limits`) |
| `From` impls of `Message` and `Multipart`, `IntoIterator`, `Debug`, `AsRef` | — | refused: Rust conversions and formatting |
| `DEFAULT_MAX_MESSAGE_SIZE`, `DEFAULT_MAX_MESSAGE_FRAMES` | `WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE`, `_DEFAULT_MAX_MESSAGE_FRAMES` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 5. Endpoints (`endpoint`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Endpoint::parse` | `weida_zmq_endpoint_parse` | present; `endpoint::tests::each_transport_reads_back_what_it_is`, `endpoint::tests::a_refused_address_is_the_librarys_error_and_null_is_the_abis` |
| `Endpoint` (`Display`) | `weida_zmq_endpoint_text` | present; `abi::a_request_and_its_reply_cross_every_transport` |
| `Endpoint::transport`, `has_wildcard_port`, `ipc_path`, `inproc_name` | `weida_zmq_endpoint_transport`, `_has_wildcard_port`, `_ipc_path`, `_inproc_name` | present; `endpoint::tests::each_transport_reads_back_what_it_is` |
| `Endpoint::Tcp { host, port }`, `TcpHost` (`Any`, `Ip`, `Name`, `Display`) | `weida_zmq_endpoint_tcp_host`, `_tcp_host_kind` (`WEIDA_ZMQ_TCP_HOST_*`), `_tcp_port` | present; `endpoint::tests::each_transport_reads_back_what_it_is` |
| `MAX_INPROC_NAME_BYTES`, `MAX_IPC_ENDPOINT_BYTES` | `WEIDA_ZMQ_MAX_INPROC_NAME_BYTES`, `_MAX_IPC_ENDPOINT_BYTES` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 6. Sockets

Every socket type has the same endpoint surface (`socket_endpoints!`), one function per type.

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `<Socket>::new`, `with_options` (all eleven types) | `weida_zmq_<type>_socket_new(ctx, options_or_NULL, &out)` | present; a socket type `*_socket_reports_its_type_and_is_made_from_what_it_can_honour` of each module (`reqrep`, `dealerrouter`, `pubsub`, `xpubxsub`, `pipeline`, `pair`), `abi::a_socket_option_the_type_cannot_honour_fails_where_the_socket_is_made` |
| `bind` | `weida_zmq_<type>_socket_bind` (an op) | present; `abi::a_request_and_its_reply_cross_every_transport`, `abi::a_wildcard_port_is_read_back_from_the_bind_and_a_second_bind_is_in_use`, `smoke.c` |
| `connect` (and `PairSocket::connect`) | `weida_zmq_<type>_socket_connect` | present; `abi::a_pipeline_delivers_in_order_and_a_push_without_a_peer_cannot_send`, `abi::disconnect_reports_what_the_queue_held` (the refused endpoints) |
| `unbind`, `disconnect` | `_unbind`, `_disconnect` (writes a `weida_zmq_discarded`) | present; `abi::a_wildcard_port_is_read_back_from_the_bind_and_a_second_bind_is_in_use`, `abi::disconnect_reports_what_the_queue_held` |
| `last_endpoint`, `peer_count`, `connections`, `socket_type` | `_last_endpoint` (1 and a handle, or 0), `_peer_count`, `_connections` (a `weida_zmq_peers` list), `_socket_type` | present; `abi::a_request_and_its_reply_cross_every_transport`, `abi::peers_are_snapshots_with_what_the_connection_knows`, a socket type's `*_reports_its_type_*` test |
| `monitor` | `_monitor(s, events, &monitor)` | present; `abi::a_monitor_reports_listening_accepted_and_handshake_events` |
| `close` | `_close`, which takes no lock: a take or an op in flight ends with `-WEIDA_ZMQ_ENOTSOCK`, a device holding the socket too, and so does every send and receive after it | present; `pipeline::tests::a_close_ends_the_take_in_flight_and_refuses_every_send_and_receive_after_it`, `abi::a_close_ends_the_receive_in_flight_and_raises_its_descriptor`, `abi::a_close_ends_the_send_in_flight_and_refuses_every_send_after_it`, `abi::the_close_of_any_socket_of_a_device_ends_it`, `reqrep::tests::req_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take` (a socket type's test closes twice) |
| `closer`, `Closer` (`close`, `closed`) | — | refused as a handle of its own: a C socket handle is usable from any thread (R5), so its `_close` already is the closer; the handle keeps the Rust socket's `Closer` and `_close` is that call. `closed` is what a device waits on; a C caller learns of the close from the op it ends |
| `send` (REQ, DEALER, PUSH, PAIR, and the halves `DealerSend`, `PairSend`) | `_send` (an op; its wait yields nothing) | present; `abi::a_request_and_its_reply_cross_every_transport`, `abi::a_pipeline_delivers_in_order_and_a_push_without_a_peer_cannot_send`, `abi::a_send_that_waits_for_room_holds_the_socket_until_it_is_dropped` |
| `send` (REP, ROUTER, `RouterSend`) | `_send` (an op; its wait writes `WEIDA_ZMQ_SENT_*`) | present; `abi::a_dealer_and_a_router_address_each_other_by_routing_id`, `smoke.c` |
| `try_send` | `_try_send` (a plain function; the reporting types write the `Sent`) | present; `abi::a_pipeline_delivers_in_order_and_a_push_without_a_peer_cannot_send`, `abi::a_mandatory_router_reports_an_unroutable_message`, the module test `*_with_no_peer_cannot_send_without_waiting_*` |
| `send_timeout` (the method) | — | refused: the per-call timeout is the op wait's `timeout_ms` (R4) and dropping the op is the cancellation; the socket-wide `ZMQ_SNDTIMEO` is the option below |
| `recv` | `_recv(s, timeout_ms, &message)` (a try, R3a) | present; `abi::a_receive_that_gave_up_resumes_and_an_access_between_two_tries_cancels_it`, `smoke.c` |
| `try_recv` | `_recv` at a timeout of 0 | present; the module test `*_with_nothing_to_receive_gives_up_at_timeout_zero_*` |
| `recv_timeout` (the method) | — | refused: the per-call timeout is `_recv`'s `timeout_ms` (R4), which gives up with `-WEIDA_ZMQ_EAGAIN` and loses nothing; the socket-wide `ZMQ_RCVTIMEO` is the option below |
| `ReqSocket::awaiting_reply`, `RepSocket::owes_reply`, `PairSocket::has_peer` | `_awaiting_reply`, `_owes_reply`, `_has_peer` | present; `abi::a_request_and_its_reply_cross_every_transport`, `abi::a_receive_that_gave_up_resumes_and_an_access_between_two_tries_cancels_it` |
| `PubSocket::publish`, `XPubSocket::publish`, `XSubSocket::send`, `XPubPublish::publish`, `XSubSend::send` | `_publish`, `weida_zmq_xsub_socket_send`, `weida_zmq_xsub_send_send` (write a `weida_zmq_published`; `-WEIDA_ZMQ_ENOTSOCK` on a closed socket) | present; `abi::a_subscriber_gets_what_its_prefix_matches_and_nothing_else`, `abi::an_xpub_reads_subscriptions_and_grants_them_by_hand_and_an_xsub_sends_them_upstream`, `pubsub::tests::pub_socket_without_subscribers_publishes_to_nobody_until_it_is_closed`, `smoke.c` |
| `PubSocket::subscriber_count`, `anybody_wants` (and `XPubSocket`, `XPubPublish`) | `_subscriber_count`, `_anybody_wants` | present; `abi::a_subscriber_gets_what_its_prefix_matches_and_nothing_else` |
| `SubSocket`, `XSubSocket`, `XSubSend`: `subscribe`, `unsubscribe`, `subscriptions` | `_subscribe`, `_unsubscribe`, `_subscriptions` (a `weida_zmq_byte_list`) | present; `abi::a_subscriber_gets_what_its_prefix_matches_and_nothing_else`, the module test `*_keeps_additive_subscriptions_and_lists_them` |
| `XPubSocket`, `XPubRecv`: `subscribe`, `unsubscribe`, `refuse` | `_subscribe`, `_unsubscribe`, `_refuse` | present; `abi::an_xpub_reads_subscriptions_and_grants_them_by_hand_and_an_xsub_sends_them_upstream` |
| `XPubSocket::recv_forwarded`, `XPubRecv::recv_forwarded` | `_recv_forwarded` | present; `abi::an_xpub_forwards_a_prefix_once_however_many_subscribers_hold_it` |
| `RouterSocket::peers`, `RouterSend::peers`, `RouterRecv::peers` | `_peers` (a `weida_zmq_routing_keys` list) | present; `abi::a_dealer_and_a_router_address_each_other_by_routing_id` |
| `split` (DEALER, ROUTER, PAIR, XPUB, XSUB) | `weida_zmq_<type>_socket_split` (consumes, R6) | present; `abi::a_split_pair_receives_on_one_thread_while_sending_on_another`, the module test `*_splits_into_halves_and_consumes_itself` |
| `Device` for the nine device types | `weida_zmq_<type>_socket_as_device` | present; `abi::a_proxy_moves_requests_and_replies_and_a_steerable_one_is_ended_by_a_command` |
| the thread rule (`Send` and not `Sync`, `thread_rule` trybuild tests) | R5: every handle is usable from any thread, by the lock of `src/held.rs` | present, by decision (zmq.md, "Sockets and threads"); `held::tests::*`, `abi::a_split_pair_receives_on_one_thread_while_sending_on_another` |
| `Delivered`, `SocketCore`, `Shared`, `within`, `Enumerated`, `for_each_socket_type!`, `socket_endpoints!` | — | refused: not a user API (the shared machinery of the socket types) |

## 7. Identity (`identity`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `RoutingId::new` | `weida_zmq_socket_options_set_routing_id` (validates), `weida_zmq_routing_key_announced` | present; `options::tests::text_bytes_and_keys_land_and_a_bad_one_changes_nothing`, `identity::tests::an_announced_id_the_library_refuses_is_its_error` |
| `RoutingId::as_bytes`, `len`, `is_empty`, `Debug` | — | refused: a routing id is the bytes the caller gave |
| `RoutingKey::announced`, `generated`, `from_wire` | `weida_zmq_routing_key_announced`, `_generated`, `_from_wire` | present; `identity::tests::an_announced_id_is_its_bytes_and_a_generated_one_is_the_sockets` |
| `RoutingKey::as_bytes`, `is_generated` | `weida_zmq_routing_key_data`, `_is_generated` | present; as above, `abi::a_dealer_and_a_router_address_each_other_by_routing_id` |
| `MAX_ROUTING_ID_BYTES` | `WEIDA_ZMQ_MAX_ROUTING_ID_BYTES` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 8. Options (`options`, `optiontable`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `SocketOptions` (every public field) | `weida_zmq_socket_options_set_<field>`: durations as `_ms`, the nested `pipe` as `_set_sndhwm`, `_set_rcvhwm`, `_set_outgoing_max_bytes`, `_set_incoming_max_bytes` | present; `options::tests::every_setter_lands_on_its_field_and_the_second_value_replaces_the_first`, `options::tests::text_bytes_and_keys_land_and_a_bad_one_changes_nothing` |
| `SocketOptions::send_timeout`, `recv_timeout` (`ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`) | `weida_zmq_socket_options_set_send_timeout_ms`, `_set_recv_timeout_ms`, and `weida_zmq_socket_options_set` by name; the option ends the operation with the library's own `EAGAIN` (`-WEIDA_ZMQ_EAGAIN`, `weida_zmq_last_error_errno` non-NULL) | present; `options::tests::every_setter_lands_on_its_field_and_the_second_value_replaces_the_first`, `optionset::tests::an_integer_row_lands_on_the_field_of_its_typed_setter_in_libzmqs_unit`, `abi::a_send_timeout_is_the_librarys_eagain_and_a_dropped_message_is_not_sent`, `abi::the_errno_name_tells_the_librarys_eagain_from_a_wait_that_gave_up` |
| the option table's honoured rows set by name | `weida_zmq_socket_options_set(opts, name, int64)` for the integer and boolean rows, `weida_zmq_socket_options_set_bytes(opts, name, data, len)` for the byte rows; a refused row answers with its refusal, `ZMQ_MAX_SOCKETS`, `ZMQ_LINGER`, `ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` with where they go | present; `optionset::tests::every_honoured_row_of_the_table_has_a_generic_setter_or_says_where_it_goes`, `optionset::tests::a_refused_row_answers_with_its_refusal_and_an_unknown_name_with_the_table`, `optionset::tests::a_row_of_another_kind_says_where_it_goes`, `optionset::tests::a_value_outside_the_options_range_is_refused_and_changes_nothing`, `optionset::tests::a_byte_row_lands_validated_and_none_is_null_with_no_length` |
| `SocketOptions::pipe` `mute` (`QueueConfig::mute`) | — | refused: every socket type sets it itself (`zmq_socket(3)`'s "action in mute state"), so a caller's value would be overwritten |
| `SocketOptions::validate`, `validate_for` | `weida_zmq_socket_options_validate`, `_validate_for` (and a socket's creation runs both) | present; `options::tests::validation_is_the_librarys_own_and_names_the_option`, `abi::a_socket_option_the_type_cannot_honour_fails_where_the_socket_is_made` |
| `SocketOptions::subscription_limits`, `message_limits`, `security`, `authorizes`, `next_reconnect_ivl` | `_subscription_limits`, `_message_limits`, `_security`, `_authorizes`, `_next_reconnect_ivl_ms` | present; `options::tests::the_computed_getters_follow_the_options` |
| `Security` and `mechanism`, `as_server`, `encrypts` | `WEIDA_ZMQ_SECURITY_*`, `weida_zmq_security_mechanism`, `_as_server`, `_encrypts` | present; `options::tests::the_security_values_are_the_mechanisms` |
| `SocketOptions` `Debug`, `Clone`, `PartialEq`, `Default` | `_new` is `Default`; the rest are Rust | present for `Default`; refused for the others (the password is redacted in `Debug`, which has no counterpart) |
| `DEFAULT_RECONNECT_IVL`, `DEFAULT_HANDSHAKE_IVL`, `DEFAULT_BACKLOG`, `DEFAULT_MAX_RESOLVED_ADDRESSES`, `DEFAULT_MAX_PEERS`, `MAX_HEARTBEAT_TTL`, `MAX_TCP_KEEPALIVE_SECS`, `MAX_TCP_KEEPALIVE_CNT`, `MAX_ZAP_DOMAIN_BYTES` | `WEIDA_ZMQ_DEFAULT_*`, `_MAX_*` | present; `values::tests::the_constants_are_the_rust_librarys` |
| `SubscriptionForm` | `WEIDA_ZMQ_SUBSCRIPTION_FORM_*`, `_set_subscription_form` | present; `options::tests::every_setter_lands_on_its_field_and_the_second_value_replaces_the_first` |
| `OPTIONS`, `ZmqOption` (`name`, `scope`, `verdict`), `Scope`, `Verdict`, `Refusal`, `ZmqOption::refusal` | `weida_zmq_option_count`, `_name`, `_scope`, `_honoured`, `_binding`, `_refusal_kind`, `_refusal`; `WEIDA_ZMQ_SCOPE_*`, `_REFUSAL_*` | present; `options::tests::the_table_is_readable_by_index_and_by_name` |
| `optiontable::option` | `weida_zmq_option_find` | present; `options::tests::the_table_is_readable_by_index_and_by_name` |
| `optiontable::honoured` | `weida_zmq_option_honoured_binding` | present; `options::tests::a_refused_option_answers_with_its_reason_and_an_honoured_one_with_its_binding` |

## 9. Security (`curve`, `zap`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `CurvePublicKey::parse`, `to_z85`, `as_bytes`, `from_bytes` | `weida_zmq_curve_public_key_parse`, `_public_key_to_z85`; `from_bytes` and `as_bytes` are the 32 octets the ABI crosses with | present; `curve::tests::a_keypair_is_a_pair_and_both_forms_parse_to_the_same_octets` |
| `CurveSecretKey::parse`, `to_z85`, `public_key`, `from_bytes` | `weida_zmq_curve_secret_key_parse`, `_secret_key_to_z85`, `_secret_key_public_key` | present; as above |
| `keypair` | `weida_zmq_curve_keypair` | present; `curve::tests::a_keypair_is_a_pair_and_both_forms_parse_to_the_same_octets`, `abi::a_curve_connection_needs_the_servers_key_and_carries_messages` |
| `KEY_LEN`, `KEY_TEXT_LEN`, `COOKIE_LIFETIME` | `WEIDA_ZMQ_CURVE_KEY_LEN`, `_CURVE_KEY_TEXT_LEN`, `_COOKIE_LIFETIME_MS` | present; `values::tests::the_constants_are_the_rust_librarys` |
| `CurveClient`, `CurveServer`, `CurveTransport`, `OpenedInitiate`, `SecurityModel`, `security_model` | — | refused: the CURVE handshake's state machines and the model decision, not a user API; a socket selects CURVE through its options (`abi::a_curve_connection_needs_the_servers_key_and_carries_messages`) |
| PLAIN (`SocketOptions::plain_*`) | `_set_plain_server`, `_set_plain_username`, `_set_plain_password` | present; `abi::a_plain_login_is_checked_by_a_zap_handler_and_the_user_id_reaches_the_peer` |
| `ZapRequest::decode`, its fields, `plain_credentials` | `weida_zmq_zap_request_decode`, `_request_id`, `_domain`, `_address`, `_identity`, `_mechanism`, `_credential_count`, `_credential`, `_plain_credentials`, `_local_principal` | present; `abi::a_plain_login_is_checked_by_a_zap_handler_and_the_user_id_reaches_the_peer`, `zap::tests::a_message_that_is_not_a_zap_request_is_the_librarys_refusal` |
| `ZapRequest::encode` | — | refused: the library is the only ZAP client; a handler decodes. A handler's test sends a real connection (`abi::a_plain_login_is_checked_by_a_zap_handler_and_the_user_id_reaches_the_peer`) |
| `ZapReply::allowed`, `refused`, `encode`, `decode`, its fields | `weida_zmq_zap_reply_allowed` (with the `metadata` field as arguments), `_refused`, `_encode`, `_decode`, `_request_id`, `_status`, `_text`, `_user_id`, `_metadata` | present; `zap::tests::a_reply_encodes_to_the_frames_of_27_zap_and_decodes_back` |
| `ZapStatus`, `code`, `parse`, `is_allowed`, `Display` | `WEIDA_ZMQ_ZAP_STATUS_*`, `weida_zmq_zap_status_code`, `_parse`, `_is_allowed` | present; `zap::tests::a_status_is_refused_when_27_zap_does_not_define_it` |
| `ZapUserId`, `ZapUserId::new`, `as_str` | — | refused: a string a handler chose; it enters through `weida_zmq_zap_reply_allowed` and leaves as text (`weida_zmq_peer_user_id`) |
| `AuthenticatedUser` (`set`, `get`) | — | refused: the slot the session writes and the socket reads; `weida_zmq_peer_user_id` reads it |
| `asks_handler`, `authorize`, `credentials_of` | — | refused: the library's own dialog with the handler |
| `ZAP_ENDPOINT`, `ZAP_NAME`, `ZAP_VERSION` | `weida_zmq_zap_endpoint()`, `_zap_name()`, `_zap_version()` | present; `zap::tests::the_zap_words_are_the_rust_librarys` |

## 10. Peers and engine (`engine`, `session`, `transport`, `inproc`, `ipc`, `pipe`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Peer` (`id`, `connected`, `attempts`, `announced`, `endpoint`, `identity`, `user_id`, `credentials`, `subscriptions`) | `weida_zmq_peer_id`, `_connected`, `_attempts`, `_announced`, `_endpoint`, `_identity`, `_user_id`, `_credentials`, `_subscriptions` | present; `abi::peers_are_snapshots_with_what_the_connection_knows`, `abi::a_local_peer_is_known_by_what_the_kernel_says`, `abi::a_plain_login_is_checked_by_a_zap_handler_and_the_user_id_reaches_the_peer` |
| `Peer::pipe` | — | refused: the per-peer queue, an internal |
| `PeerId`, `PeerId::get` | `weida_zmq_peer_id` (the number) | present; `abi::peers_are_snapshots_with_what_the_connection_knows` |
| `Discarded` | `weida_zmq_discarded` | present; `abi::disconnect_reports_what_the_queue_held`, `output::tests::the_reports_carry_every_counter_of_the_rust_values` |
| `Engine`, `Connection`, `HandshakeGate`, `AnnouncedIdentity`, `Role`, `Session`, `SessionFuture` | — | refused: the connection engine and its session seam, not a user API |
| `ZmtpSession`, `Wire`, `Incoming`, `Negotiated` | — | refused: the ZMTP session over one connection, not a user API |
| `Stream` | — | refused: the transport stream the engine drives |
| `Inproc`, `InprocBinding`, `InprocDial`, `INPROC_BUFFER_BYTES`, `IpcBinding` | — | refused: the transports under `bind` and `connect`; an endpoint selects one |
| `Pipe`, `Queue`, `PipeConfig`, `QueueConfig`, `MuteAction`, `QUEUE_FRAME_OVERHEAD`, `QUEUE_MESSAGE_OVERHEAD` | — | refused: the per-peer double queue; its bounds are the options `_set_sndhwm`, `_set_rcvhwm`, `_set_outgoing_max_bytes`, `_set_incoming_max_bytes` |
| `Sent` | `WEIDA_ZMQ_SENT_*` | present; `abi::a_dealer_and_a_router_address_each_other_by_routing_id`, `output::tests::the_reports_carry_every_counter_of_the_rust_values` |
| `DEFAULT_SNDHWM`, `DEFAULT_RCVHWM`, `DEFAULT_QUEUE_BYTES` | `WEIDA_ZMQ_DEFAULT_SNDHWM`, `_DEFAULT_RCVHWM`, `_DEFAULT_QUEUE_BYTES` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 11. Publish-subscribe values (`pubsub`, `subscriptions`, `upstream`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Published` (`delivered`, `dropped`, `unmatched`) | `weida_zmq_published` | present; `abi::a_subscriber_gets_what_its_prefix_matches_and_nothing_else` |
| `Subscriptions::new`, `max_bytes`, `subscribe`, `cancel`, `matches`, `len`, `is_empty`, `refused`, `prefixes`, `counted` | `weida_zmq_subscriptions_new`, `_max_bytes`, `_subscribe`, `_cancel`, `_matches`, `_len`, `_is_empty`, `_refused`, `_prefixes`, `_counted` | present; `subscriptions::tests::two_subscriptions_need_two_cancellations_and_a_prefix_matches_a_topic`, `subscriptions::tests::the_ceilings_refuse_and_count_what_they_refuse` |
| `read_message_form`, `write_message_form` | `weida_zmq_subscription_read_message_form`, `_write_message_form` | present; `subscriptions::tests::the_message_form_is_written_and_read_back` |
| `SUBSCRIBE_PREFIX`, `CANCEL_PREFIX`, `DEFAULT_MAX_SUBSCRIPTIONS`, `DEFAULT_MAX_SUBSCRIPTION_BYTES` | `WEIDA_ZMQ_SUBSCRIBE_PREFIX`, `_CANCEL_PREFIX`, `_DEFAULT_MAX_SUBSCRIPTIONS`, `_DEFAULT_MAX_SUBSCRIPTION_BYTES` | present; `values::tests::the_constants_are_the_rust_librarys` |
| `upstream_share`, `UPSTREAM_SHARE_DIVISOR`, `UPSTREAM_SHARE_FLOOR` | `weida_zmq_upstream_share`, `WEIDA_ZMQ_UPSTREAM_SHARE_*` | present; `upstream::tests::a_share_is_an_eighth_of_the_table_between_the_floor_and_the_table` |

## 12. Monitoring (`monitor`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `Monitor::recv`, `try_recv` | `weida_zmq_monitor_recv` (a try; `try_recv` is timeout 0), `_fd` | present; `abi::a_monitor_reports_listening_accepted_and_handshake_events` |
| `Monitor::resubscribe` | `weida_zmq_monitor_resubscribe` | present; `abi::a_monitor_reports_listening_accepted_and_handshake_events` |
| `serve_pair` | `weida_zmq_monitor_serve_pair` (an op over a resubscribed copy) | present; `abi::a_monitor_rendered_onto_a_pair_is_the_two_frame_form_and_decodes` |
| `MonitorEvent` (`id`, `endpoint`, `reason`, `value`, and the variants) | `weida_zmq_monitor_event_id`, `_endpoint`, `_reason`, `_value`; the variants are the `WEIDA_ZMQ_EVENT_*` ids | present; `abi::a_monitor_reports_listening_accepted_and_handshake_events` |
| `MonitorEvent::encode`, `decode` | `weida_zmq_monitor_event_encode`, `_decode` | present; `abi::a_monitor_rendered_onto_a_pair_is_the_two_frame_form_and_decodes` |
| `MonitorEvent::handshake_failure` | — | refused: the engine's own constructor of the failure events |
| `MonitorEvents`, `MonitorEvents::ALL`, `contains`, the `EVENT_*` ids | the `uint16_t` mask, `WEIDA_ZMQ_EVENTS_ALL`, `WEIDA_ZMQ_EVENT_*` | present; `values::tests::the_event_ids_are_the_monitors_and_all_is_the_mask` (`contains` is a bit test the caller makes) |
| `MonitorSink` | — | refused: the publisher side of the stream, which the engine owns |
| `MONITOR_CAPACITY` | `WEIDA_ZMQ_MONITOR_CAPACITY` | present; `values::tests::the_constants_are_the_rust_librarys` |

## 13. Devices (`proxy`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| `proxy` | `weida_zmq_proxy` (an op over device ends; the `_close` of any of its sockets ends it with `-WEIDA_ZMQ_ENOTSOCK`) | present; `abi::a_device_end_is_one_socket_once_and_a_steerable_device_answers_statistics`, `abi::the_close_of_any_socket_of_a_device_ends_it`, `proxy::tests::a_device_needs_its_ends` |
| `proxy_steerable` | `weida_zmq_proxy_steerable` | present; `abi::a_proxy_moves_requests_and_replies_and_a_steerable_one_is_ended_by_a_command`, `abi::the_close_of_any_socket_of_a_device_ends_it` |
| `Device` (`receives`, `recv`, `send`, `closer`) | `weida_zmq_device`, `weida_zmq_<type>_socket_as_device` for the nine types that implement it | present for the library's own types; a custom `Device` is refused: a trait a C caller cannot implement, as the callback it would be is a synchronous one |
| `ProxyStatistics`, `Counter` | `weida_zmq_proxy_statistics` | present; `abi::a_proxy_moves_requests_and_replies_and_a_steerable_one_is_ended_by_a_command`, `proxy::tests::the_statistics_round_trip_through_the_rust_value_and_the_wire` |
| `ProxyStatistics::encode`, `decode` | `weida_zmq_proxy_statistics_encode`, `_decode` | present; `proxy::tests::the_statistics_round_trip_through_the_rust_value_and_the_wire` |
| `Steer`, `Steer::parse` | `WEIDA_ZMQ_STEER_*`, `weida_zmq_steer_parse` | present; `proxy::tests::a_control_message_is_one_of_the_four_commands` |
| `CONTROL_PAUSE`, `CONTROL_RESUME`, `CONTROL_TERMINATE`, `CONTROL_STATISTICS` | `weida_zmq_steer_command(WEIDA_ZMQ_STEER_*)` | present; `proxy::tests::the_commands_are_libzmqs_control_words` |

## 14. The blocking facade (`blocking`, feature `blocking`)

| `weida-zmq` | C ABI | Verdict |
| --- | --- | --- |
| every item of `blocking` | — | refused: the synchronous facade is what R3 and R4 replace; a C caller gets timeouts on every try and op |

## 15. What the C ABI cannot express

- A custom `Device` (a trait with `async` methods): the nine socket types are device ends, nothing else.
- The thread rule as a type: a Rust `socket` is `Send + !Sync` at compile time; the ABI serialises at
  run time (R5), and offers the halves for concurrency.
- A borrowed `&mut` socket passed to `serve_pair` and `proxy`: the C ops hold the socket by the
  handle's lock for the op's time instead.
